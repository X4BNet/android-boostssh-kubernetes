"""Audit release archives against the pinned backend, dependencies and Android ABI."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tempfile
from zipfile import ZipFile


def inspect(tool, *args):
    return subprocess.check_output([str(tool),*map(str,args)],text=True,encoding='utf-8')


def verify(path,go,ndk):
    readelf, = (ndk/'toolchains/llvm/prebuilt').glob('*/bin/llvm-readelf*')
    with ZipFile(path) as archive, tempfile.TemporaryDirectory() as temporary:
        info=json.loads(archive.read('engine.json'))
        assert info['protocol']==1 and info['androidApi']==26
        assert info['openssl']['series']=='3.5' and info['openssl']['library']=='libcrypto_boostssh.so'
        assert set(info['abis'])=={'arm64-v8a','x86_64'}
        libraries=[n for n in archive.namelist() if n.endswith('.so')]
        expected='libkubeparser.so' if info['support'] else 'libkube'+info['id']+'.so'
        assert set(libraries)=={f'jni/{abi}/{expected}' for abi in info['abis']}
        for abi in info['abis']:
            binary=Path(temporary)/expected
            binary.write_bytes(archive.read(f'jni/{abi}/{expected}'))
            metadata=inspect(go,'version','-m',binary)
            assert 'microsoft_toolset_version=go1.27.4-1-microsoft' in metadata
            assert 'goexperiment.systemcrypto' in metadata and 'goexperiment.opensslcrypto' in metadata
            assert b'libcrypto_boostssh.so' in binary.read_bytes()
            assert re.search(r'GOOS=android\b',metadata)
            if not info['support']:
                for module,version in [('k8s.io/client-go','v0.'+info['clientVersion'].split('.',1)[1]),('helm.sh/helm/v4','v'+info['helmVersion'])]:
                    assert re.search(re.escape(module)+r'\s+'+re.escape(version)+r'\s',metadata),(module,metadata)
                if info.get('helmCompatibility'): assert 'helmCompatibilitySha256' in info
            else: assert 'helm.sh/helm/' not in metadata
            dynamic=inspect(readelf,'-dW',binary)
            needed=re.findall(r'\(NEEDED\).*?\[([^]]+)\]',dynamic)
            assert not any(n.startswith(('libcrypto','libssl')) for n in needed),needed
            symbols=inspect(readelf,'--dyn-syms','-W',binary)
            for marker in ('OPENSSL_init_crypto','EVP_Digest','EVP_PKEY_new'):
                assert not re.search(r'\b(?:GLOBAL|WEAK)\s+\S+\s+(?!UND\b)\S+\s+'+marker+r'(?:@|\s|$)',symbols)
            for line in inspect(readelf,'-lW',binary).splitlines():
                if line.strip().startswith('LOAD'): assert int(line.split()[-1],16)>=16384
            triple={'arm64-v8a':'aarch64-linux-android','x86_64':'x86_64-linux-android'}[abi]
            toolchain=next((ndk/'toolchains/llvm/prebuilt').iterdir())
            available=set()
            for name in needed:
                stub=toolchain/'sysroot/usr/lib'/triple/'26'/name
                assert stub.is_file(),name
                for line in inspect(readelf,'--dyn-syms','-W',stub).splitlines():
                    f=line.split()
                    if len(f)>=8 and f[0].endswith(':') and f[6]!='UND': available.add(f[7].split('@')[0])
            required=set()
            for line in symbols.splitlines():
                f=line.split()
                if len(f)>=8 and f[0].endswith(':') and f[4]=='GLOBAL' and f[6]=='UND': required.add(f[7].split('@')[0])
            assert not required-available,(abi,required-available)
    print(f'{path.name}: backend, dependency versions, API 26 imports, 16 KiB alignment and external OpenSSL verified')


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('archive',type=Path)
    p.add_argument('--go',type=Path,required=True)
    p.add_argument('--ndk',type=Path,required=True)
    a=p.parse_args();verify(a.archive,a.go,a.ndk)
