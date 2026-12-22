"""Publish immutable build snapshots and manage the rolling latest release."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
from catalog import assemble

REPOSITORY='X4BNet/android-boostssh-kubernetes'


def gh(*args,capture=False):
    return subprocess.run(['gh',*map(str,args)],check=True,text=True,stdout=subprocess.PIPE if capture else None).stdout


def release(tag):
    p=subprocess.run(['gh','api',f'repos/{REPOSITORY}/releases/tags/{tag}'],capture_output=True,text=True)
    if p.returncode:
        if 'HTTP 404' in p.stderr: return None
        raise RuntimeError(p.stderr)
    return json.loads(p.stdout)


def publish(directory):
    if os.environ.get('GITHUB_REPOSITORY',REPOSITORY)!=REPOSITORY: raise ValueError('Unexpected publication repository')
    catalog=assemble(directory)
    revision=catalog['sourceCommit'];tag=catalog['releaseTag']
    head=gh('api',f'repos/{REPOSITORY}/branches/main','--jq','.commit.sha',capture=True).strip()
    if revision!=head: raise ValueError('Refusing to replace releases from an outdated source revision')
    assets=[directory/e['asset'] for e in [*catalog['engines'],catalog['support']]]+[directory/'catalog.json',directory/'SHA256SUMS']
    notes=directory/'release-notes.md'
    notes.write_text('Automatically managed BoostSSH Kubernetes engines.\n\nSource: '+revision+'\n\n'+
        '\n'.join('- Kubernetes '+e['clientVersion']+' / Helm '+e['helmVersion']+(' (client-go 1.38 compatibility adapter)' if e.get('helmCompatibility') else '') for e in catalog['engines'])+
        '\n\nAndroid API 26+, arm64-v8a and x86_64, 16 KiB alignment.\nRequires the base app\'s shared OpenSSL 3.5 libcrypto_boostssh.so; no OpenSSL is included in engine archives.\n')
    existing=release(tag)
    if existing and not existing['draft']:
        with tempfile.TemporaryDirectory() as temp:
            gh('release','download',tag,'--repo',REPOSITORY,'--pattern','catalog.json','--dir',temp)
            assert json.loads((Path(temp)/'catalog.json').read_text())==catalog,'Immutable release differs; create a new source commit'
    else:
        if not existing: gh('release','create',tag,'--repo',REPOSITORY,'--target',revision,'--title','Engine build '+revision[:12],'--notes-file',notes,'--draft','--latest=false')
        gh('release','upload',tag,*assets,'--repo',REPOSITORY,'--clobber')
        gh('release','edit',tag,'--repo',REPOSITORY,'--draft=false','--latest=false')
    rolling=release('latest')
    if not rolling: gh('release','create','latest','--repo',REPOSITORY,'--target',revision,'--title','BoostSSH Kubernetes engines — OpenSSL 3.5','--notes-file',notes,'--draft','--prerelease')
    # Content-addressed snapshot assets first; catalog last. Consumers pin the immutable tag.
    gh('release','upload','latest',*assets[:-2],directory/'SHA256SUMS','--repo',REPOSITORY,'--clobber')
    gh('release','upload','latest',directory/'catalog.json','--repo',REPOSITORY,'--clobber')
    gh('release','edit','latest','--repo',REPOSITORY,'--title','BoostSSH Kubernetes engines — OpenSSL 3.5','--notes-file',notes,'--draft=false','--prerelease')
    subprocess.run(['git','tag','--force','latest',revision],check=True)
    subprocess.run(['git','push','--force','origin','refs/tags/latest'],check=True)
    keep={p.name for p in assets}
    for asset in release('latest')['assets']:
        name=asset['name']
        if name not in keep and (name.startswith('kubernetes-') or name.startswith('support-')) and name.endswith('.zip'):
            gh('api','-X','DELETE',f'repos/{REPOSITORY}/releases/assets/{asset["id"]}','--silent')
    print('Published complete immutable and rolling releases:',tag)


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('directory',type=Path)
    publish(p.parse_args().directory.resolve())
