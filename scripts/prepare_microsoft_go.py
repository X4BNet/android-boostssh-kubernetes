"""Apply the pinned Android library lookup overlay to a private Microsoft GOROOT.

Android backend source selection is enabled by the prototype's gomobile tags.
This overlay deliberately never searches Android's private platform libcrypto.
"""
import hashlib
import json
from pathlib import Path
import sys


def prepare(root):
    lock = json.loads((Path(__file__).resolve().parents[1] / 'toolchain.json').read_text())
    source = root / 'src/vendor/github.com/microsoft/go/cryptobackend/internal/opensslsetup/opensslsetup_openssl.go'
    original = source.read_bytes()
    text = original.decode('utf-8')
    marker = '\t// BoostSSH Android prototype: load only the APK-owned OpenSSL.\n'
    if marker in text:
        # Verify the entire original file even when the overlay is already applied.
        text = text.replace('\t"runtime"\n', '', 1).replace(
            marker + '\tif runtime.GOOS == "android" {\n\t\treturn "libcrypto_boostssh.so"\n\t}\n', '', 1)
        original = text.encode('utf-8')
    actual = hashlib.sha256(original).hexdigest()
    if actual != lock['opensslSetupSha256']:
        raise RuntimeError('Unexpected Microsoft OpenSSL setup source: ' + actual)
    text = text.replace('import (\n', 'import (\n\t"runtime"\n', 1).replace(
        'func library() string {\n',
        'func library() string {\n' + marker +
        '\tif runtime.GOOS == "android" {\n\t\treturn "libcrypto_boostssh.so"\n\t}\n', 1)
    source.write_bytes(text.encode('utf-8'))
    print('Verified Microsoft Go source overlay: Android -> libcrypto_boostssh.so')


if __name__ == '__main__':
    prepare(Path(sys.argv[1]))
