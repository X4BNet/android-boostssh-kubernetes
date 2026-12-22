import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'scripts'))
from catalog import assemble
from build import binding_digest


class ReleaseContractTest(unittest.TestCase):
    def test_matrix_has_explicit_requested_minors_and_external_openssl(self):
        config=json.loads((ROOT/'versions.json').read_text())
        self.assertEqual(['1.35','1.36','1.37','1.38'],[e['minor'] for e in config['engines']])
        self.assertEqual('3.5',config['openssl']['series'])
        self.assertEqual('libcrypto_boostssh.so',config['openssl']['library'])
        self.assertEqual(len(config['engines']),len({e['id'] for e in config['engines']}))
        for e in config['engines']:
            text=(ROOT/'versions'/e['minor']/'go.mod').read_text()
            self.assertIn('k8s.io/client-go v0.'+e['clientVersion'].split('.',1)[1],text)
            self.assertIn('helm.sh/helm/v4 v'+e['helmVersion'],text)
            self.assertNotIn('replace ',text)

    def fixtures(self,directory):
        config=json.loads((ROOT/'versions.json').read_text())
        for e in [*config['engines'],dict(support=True)]:
            name='support' if e.get('support') else 'kubernetes-'+e['clientVersion']
            asset=name+'.zip'
            with ZipFile(directory/asset,'w') as a:
                a.writestr('java/go/Seq.java','canonical runtime')
            info=dict(e,asset=asset,sha256=hashlib.sha256((directory/asset).read_bytes()).hexdigest(),
                protocol=1,openssl=config['openssl'],sourceCommit='a'*40,bindingSha256='b'*64)
            (directory/(name+'.json')).write_text(json.dumps(info))

    def test_complete_catalog_points_to_immutable_release(self):
        with tempfile.TemporaryDirectory() as temp:
            directory=Path(temp);self.fixtures(directory)
            c=assemble(directory)
            self.assertEqual('build-'+'a'*40,c['releaseTag'])
            self.assertEqual(4,len(c['engines']))
            self.assertEqual(5,len((directory/'SHA256SUMS').read_text().splitlines()))

    def test_partial_matrix_is_not_published(self):
        with tempfile.TemporaryDirectory() as temp:
            d=Path(temp);self.fixtures(d);(d/'kubernetes-1.38.0.json').unlink()
            with self.assertRaises(FileNotFoundError):assemble(d)

    def test_mixed_builds_and_bindings_are_rejected(self):
        for field in ['sourceCommit','bindingSha256']:
            with self.subTest(field=field),tempfile.TemporaryDirectory() as temp:
                d=Path(temp);self.fixtures(d)
                p=d/'kubernetes-1.38.0.json';info=json.loads(p.read_text());info[field]='different';p.write_text(json.dumps(info))
                with self.assertRaises(AssertionError):assemble(d)

    def test_corrupt_asset_is_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            d=Path(temp);self.fixtures(d);(d/'support.zip').write_bytes(b'corrupt')
            with self.assertRaises(AssertionError):assemble(d)

    def test_binding_fingerprint_covers_names_and_bytes(self):
        self.assertNotEqual(binding_digest({'go/A.java':b'one'}),binding_digest({'go/B.java':b'one'}))
        self.assertNotEqual(binding_digest({'go/A.java':b'one'}),binding_digest({'go/A.java':b'two'}))


if __name__=='__main__':unittest.main()
