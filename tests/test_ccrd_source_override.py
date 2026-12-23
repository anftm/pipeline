from __future__ import annotations

import io
import sys
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import ccrd_source_override as override  # noqa: E402


class CCRDSourceOverrideTests(unittest.TestCase):
    def test_override_download_is_bounded_and_never_replaces_target_on_overflow(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            destination = root / 'captured.txt'
            destination.write_bytes(b'previous')
            class Response(io.BytesIO):
                pass
            with patch.object(override, 'MAX_OVERRIDE_BYTES', 4), \
                    patch.object(override.urllib.request, 'urlopen', return_value=Response(b'12345')):
                with self.assertRaisesRegex(ValueError, 'exceeds download limit'):
                    override.download_override(destination)
            self.assertEqual(destination.read_bytes(), b'previous')
            self.assertEqual(list(root.glob('ccrd-source-*.tmp')), [])
            with patch.object(override, 'MAX_OVERRIDE_BYTES', 4), \
                    patch.object(override.urllib.request, 'urlopen', return_value=Response(b'1234')):
                report = override.download_override(destination)
            self.assertEqual(destination.read_bytes(), b'1234')
            self.assertEqual(report['bytes'], 4)



if __name__ == "__main__":
    unittest.main()
