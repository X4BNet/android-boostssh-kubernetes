"""Build pinned Android Kubernetes engines using Microsoft's shared OpenSSL backend."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import ssl
import stat
import subprocess
import sys
import tarfile
import urllib.request
from zipfile import ZipFile, ZipInfo, ZIP_DEFLATED

ROOT = Path(__file__).resolve().parents[1]
LOCK = json.loads((ROOT / 'toolchain.json').read_text())
CONFIG = json.loads((ROOT / 'versions.json').read_text())
WORK = ROOT / '.work'
TAGS = 'kustomize_disable_go_plugin_support,goexperiment.systemcrypto,goexperiment.opensslcrypto'


def run(*args, cwd=ROOT, env=None, capture=False):
    if env and str(args[0]) in ('go','gomobile','gobind'):
        binary = str(args[0]) + ('.exe' if os.name == 'nt' else '')
        folder = Path(env['GOROOT'])/'bin' if str(args[0]) == 'go' else Path(env['GOBIN'])
        args = (folder/binary, *args[1:])
    print('+', ' '.join(map(str, args)), flush=True)
    return subprocess.run(list(map(str, args)), cwd=cwd, env=env, check=True,
                          stdout=subprocess.PIPE if capture else None, encoding='utf-8').stdout


def sha256(path):
    with path.open('rb') as source: return hashlib.file_digest(source, 'sha256').hexdigest()


def entry(minor):
    return next(e for e in CONFIG['engines'] if e['minor'] == minor)


def reset_work(path):
    path = path.resolve()
    if not path.is_relative_to(WORK.resolve()) or path == WORK.resolve():
        raise ValueError('Refusing to reset a path outside the build work directory')
    if path.exists():
        # Go's module cache is read-only; copied compatibility trees retain that mode.
        for item in [path, *path.rglob('*')]:
            if not item.is_symlink(): item.chmod(item.stat().st_mode | stat.S_IWUSR)
        shutil.rmtree(path)
    path.mkdir(parents=True)


def environment():
    default = ROOT / '.cache/microsoft-go/go'
    goroot = Path(os.environ.get('BOOSTSSH_MICROSOFT_GOROOT', default)).resolve()
    suffix = '.exe' if os.name == 'nt' else ''
    go = goroot / ('bin/go' + suffix)
    if not go.is_file():
        if goroot != default.resolve(): raise RuntimeError('Configured private Microsoft GOROOT does not exist')
        kind = 'Windows' if os.name == 'nt' else 'Linux'
        archive = ROOT / ('.cache/microsoft-go/toolchain.zip' if os.name == 'nt' else '.cache/microsoft-go/toolchain.tar.gz')
        archive.parent.mkdir(parents=True, exist_ok=True)
        if not archive.is_file():
            # The host test's OpenSSL has a private prefix. Retain OS trust roots
            # when Python's _ssl extension loads that same library through LD_LIBRARY_PATH.
            ca = os.environ.get('SSL_CERT_FILE') or ('/etc/ssl/certs/ca-certificates.crt' if Path('/etc/ssl/certs/ca-certificates.crt').is_file() else None)
            context = ssl.create_default_context(cafile=ca)
            with urllib.request.urlopen(LOCK['go'+kind+'Url'],context=context,timeout=180) as source,archive.open('wb') as output:
                shutil.copyfileobj(source,output)
        if sha256(archive) != LOCK['go'+kind+'Sha256']: raise RuntimeError('Microsoft Go checksum mismatch')
        if os.name == 'nt':
            with ZipFile(archive) as source: source.extractall(archive.parent)
        else:
            with tarfile.open(archive) as source: source.extractall(archive.parent, filter='data')
    run(sys.executable, ROOT / 'scripts/prepare_microsoft_go.py', goroot)
    env = os.environ.copy()
    tools = ROOT / '.cache/bin'
    tools.mkdir(parents=True, exist_ok=True)
    env.update(GOROOT=str(goroot), GOTOOLCHAIN='local', GOBIN=str(tools),
               PATH=os.pathsep.join([str(goroot/'bin'), str(tools), env['PATH']]))
    if run(go, 'env', 'GOVERSION', env=env, capture=True).strip() != 'go'+LOCK['go']:
        raise RuntimeError('Unexpected Go compiler')
    if 'microsoft_toolset_version=go'+LOCK['microsoftGo']+'-microsoft' not in run(go, 'version', '-m', go, env=env, capture=True):
        raise RuntimeError('The build requires the pinned Microsoft Go distribution')
    sdk = env.get('ANDROID_HOME') or env.get('ANDROID_SDK_ROOT')
    if sdk:
        env['ANDROID_HOME'] = sdk
        env['ANDROID_NDK_HOME'] = str(Path(sdk)/'ndk'/LOCK['ndk'])
    # A bounded compiler fan-out also works on standard hosted CI runners.
    env.setdefault('GOFLAGS', '-p=2')
    return env


def prepare(minor, env, update=False):
    target = WORK / ('engine'+entry(minor)['id'])
    reset_work(target)
    for source in (ROOT/'engine').iterdir():
        if source.name in ('go.mod','go.sum','build'): continue
        if source.is_dir(): shutil.copytree(source, target/source.name)
        else: shutil.copyfile(source, target/source.name)
    for name in ('go.mod','go.sum'): shutil.copyfile(ROOT/'versions'/minor/name, target/name)
    info = entry(minor)
    if info.get('legacyStreaming'):
        for source in target.rglob('*.go'):
            source.write_text(source.read_text().replace('k8s.io/streaming/pkg/httpstream', 'k8s.io/apimachinery/pkg/util/httpstream').replace('spdy.NewUpgraderForStreaming(upgrade)', 'upgrade'))
    if info.get('helmCompatibility'):
        module = json.loads(run('go','mod','download','-json','helm.sh/helm/v4@v'+info['helmVersion'],cwd=target,env=env,capture=True))
        patched = WORK / ('helm'+info['id'])
        reset_work(patched)
        shutil.copytree(module['Dir'], patched, dirs_exist_ok=True)
        package = patched/'pkg/action'
        package.chmod(package.stat().st_mode | stat.S_IWUSR)
        shutil.copyfile(ROOT/'compat/helm-4.3.3-client-go-0.38.go', package/'boostssh_delete_result.go')
        shutil.copyfile(ROOT/'compat/helm-4.3.3-client-go-0.38_test.go', package/'boostssh_delete_result_test.go')
        # Never edit the shared Go module cache or upstream sources.
        run('go','mod','edit','-replace=helm.sh/helm/v4=../helm'+info['id'],cwd=target,env=env)
    run('go','mod','tidy',cwd=target,env=env)
    resolved = run('go','list','-m','-f','{{.Path}} {{.Version}}','all',cwd=target,env=env,capture=True)
    expected = 'v0.'+info['clientVersion'].split('.',1)[1]
    for module in ('k8s.io/api','k8s.io/apimachinery','k8s.io/client-go','k8s.io/kubectl'):
        if f'{module} {expected}\n' not in resolved: raise RuntimeError(f'{minor}: resolved {module} is not {expected}')
    if update:
        text = (target/'go.mod').read_text()
        text = re.sub(r'\nreplace helm.sh/helm/v4 => .*\n?', '\n', text)
        (ROOT/'versions'/minor/'go.mod').write_text(text)
        shutil.copyfile(target/'go.sum',ROOT/'versions'/minor/'go.sum')
    else:
        # A clean build must not choose a new dependency graph.
        actual = re.sub(r'\nreplace helm.sh/helm/v4 => .*\n?', '\n', (target/'go.mod').read_text()).strip()
        if actual != (ROOT/'versions'/minor/'go.mod').read_text().strip() or (target/'go.sum').read_bytes() != (ROOT/'versions'/minor/'go.sum').read_bytes():
            raise RuntimeError('Dependency lock changed; run prepare --update-locks and review the diff')
    return target


def binding_sources(path):
    with ZipFile(path) as archive:
        return {name: archive.read(name) for name in archive.namelist() if name.endswith('.java')}


def binding_digest(sources):
    digest = hashlib.sha256()
    for name, content in sorted(sources.items()):
        digest.update(name.encode()+b'\0'+content+b'\0')
    return digest.hexdigest()


def bind(target, output, env, support=False):
    run('go','install','golang.org/x/mobile/cmd/gomobile@'+LOCK['gomobile'],env=env)
    run('go','install','golang.org/x/mobile/cmd/gobind@'+LOCK['gomobile'],env=env)
    output.parent.mkdir(parents=True, exist_ok=True)
    run('gomobile','bind','-target=android/arm64,android/amd64','-androidapi='+str(LOCK['androidApi']),
        '-javapkg='+('helpers' if support else 'backend'),'-tags='+TAGS,'-trimpath',
        '-ldflags=-s -w -buildid= -extldflags=-Wl,-z,max-page-size=16384',
        '-o',output,'./stateless' if support else '.',cwd=target,env=env)


def package(minor, target, aar, destination, env, support=False):
    info = entry(minor)
    sources = binding_sources(aar.with_name(aar.stem+'-sources.jar'))
    name = 'support' if support else 'kubernetes-'+info['clientVersion']
    revision = run('git','rev-parse','HEAD',capture=True).strip()
    filename = name+'-'+revision[:12]+'.zip'
    notices = WORK / ('notices-'+name)
    notices.mkdir(parents=True, exist_ok=True)
    run('node',ROOT/'scripts/kubernetes-licenses.mjs',target,notices,'NOTICE.txt',env=env)
    metadata = dict(schema=1,protocol=CONFIG['protocol'],sourceCommit=revision,androidApi=LOCK['androidApi'],
                    openssl=CONFIG['openssl'],abis=LOCK['abis'],support=support,**({} if support else info))
    if not support and info.get('helmCompatibility'):
        metadata['helmCompatibilitySha256'] = sha256(ROOT/'compat/helm-4.3.3-client-go-0.38.go')
    library = 'libkubeparser.so' if support else 'libkube'+info['id']+'.so'
    native_hashes = {}
    with ZipFile(destination/filename,'w',ZIP_DEFLATED,compresslevel=9) as archive, ZipFile(aar) as native:
        def write(name,data):
            info=ZipInfo(name,date_time=(1980,1,1,0,0,0));info.compress_type=ZIP_DEFLATED;info.external_attr=0o100644 << 16
            archive.writestr(info,data,compresslevel=9)
        for abi in LOCK['abis']:
            data = native.read(f'jni/{abi}/libgojni.so')
            write(f'jni/{abi}/{library}',data)
            native_hashes[abi] = hashlib.sha256(data).hexdigest()
        for path,data in sources.items(): write('java/'+path,data)
        write('engine.json',(json.dumps(metadata,indent=2)+'\n').encode())
        write('NOTICE.txt',(notices/'NOTICE.txt').read_bytes())
        write('modules.json',(target/'build/modules.json').read_bytes())
    manifest = dict(metadata,asset=filename,sha256=sha256(destination/filename),
                    bytes=(destination/filename).stat().st_size,bindingSha256=binding_digest(sources),nativeSha256=native_hashes)
    (destination/(name+'.json')).write_text(json.dumps(manifest,indent=2)+'\n')
    run(sys.executable,ROOT/'scripts/verify.py',destination/filename,'--go',Path(env['GOROOT'])/('bin/go.exe' if os.name=='nt' else 'bin/go'),'--ndk',env['ANDROID_NDK_HOME'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('phase', choices=['prepare','test','build'])
    parser.add_argument('--minor', required=True, choices=[e['minor'] for e in CONFIG['engines']])
    parser.add_argument('--update-locks',action='store_true')
    parser.add_argument('--support',action='store_true')
    parser.add_argument('--output',type=Path,default=ROOT/'artifacts')
    args = parser.parse_args()
    env = environment()
    target = prepare(args.minor,env,args.update_locks)
    if args.phase == 'prepare': return
    if args.phase == 'test':
        tests = [name for source in target.glob('*_test.go') for name in re.findall(r'^func (Test\w+)\(t \*testing.T\)',source.read_text(),re.M) if not name.startswith('TestLive')]
        run('go','test','-count=1','-timeout=10m','-tags='+TAGS,'-run=^('+'|'.join(tests)+ '|TestServerVersion.*)$','./...',cwd=target,env=env)
        if entry(args.minor).get('helmCompatibility'):
            run('go','test','-mod=mod','-tags='+TAGS,'-run=^TestBoostSSHDeleteWithResultDelegates$','helm.sh/helm/v4/pkg/action',cwd=target,env=env)
        return
    output = args.output.resolve();output.mkdir(parents=True,exist_ok=True)
    aar = WORK/('support.aar' if args.support else 'engine'+entry(args.minor)['id']+'.aar')
    bind(target,aar,env,args.support)
    package(args.minor,target,aar,output,env,args.support)


if __name__ == '__main__': main()
