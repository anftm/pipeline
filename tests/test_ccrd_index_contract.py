import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from scripts import ccrd_index_contract as contract


ROOT = Path(__file__).resolve().parents[1]


class CcrdIndexContractTests(unittest.TestCase):
    def test_original_manifests_are_unchanged(self):
        for value in [None, {'format': 1, 'databases': {'CCRD': {}, 'CW': {}}}]:
            contract.require_legacy_manifest(value)
        contract.require_legacy_metadata({'records': [{'source': 'CW'}], 'sources': [{'slug': 'CW'}]})

    def test_additive_or_version_two_manifests_cannot_be_downgraded(self):
        for manifest in [{'format': 2, 'databases': {'CCRD': {}, 'CW': {}}},
                         {'format': 1, 'databases': {'CCRD': {}, 'CW': {}, 'RMRB': {}}}]:
            with self.subTest(manifest=manifest), self.assertRaisesRegex(ValueError, 'cannot replace'):
                contract.require_legacy_manifest(manifest)

    def test_legacy_writers_refuse_without_dependencies_or_side_effects(self):
        for script, args in [('publish_ccrd_index.py', ['--keep-workdir']),
                             ('promote_ccrd_generation.py', ['ccrd-fixture']),
                             ('update_ccrd_source_txt.py', [])]:
            with self.subTest(script=script), tempfile.TemporaryDirectory() as directory:
                work = Path(directory)
                result = subprocess.run([sys.executable, '-I', '-B', '-S', str(ROOT / 'scripts' / script), *args],
                                        cwd=work, env={'HOME': directory, 'TMPDIR': directory},
                                        capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 1)
                self.assertEqual(result.stdout, '')
                self.assertIn('is disabled; use the coordinated CCRD release workflow', result.stderr)
                self.assertEqual(list(work.iterdir()), [])


if __name__ == '__main__':
    unittest.main()
