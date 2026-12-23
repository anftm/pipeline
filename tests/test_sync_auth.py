from __future__ import annotations

import base64
import copy
import importlib.util
import unittest
from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]


def load_script(name: str):
    path = ROOT / "scripts" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


class SyncAdapterTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.space = load_script("sync_to_space")
        cls.pages = load_script("sync_to_pages")
        cls.directories = load_script("update_dirs")

    def test_directory_git_auth_uses_host_scoped_basic_credentials(self):
        with patch.object(self.directories, "HF_TOKEN", "hf-secret"):
            env = self.directories.git_auth_env()
        self.assertEqual(env["GIT_CONFIG_COUNT"], "1")
        self.assertEqual(env["GIT_CONFIG_KEY_0"], "http.https://huggingface.co/.extraheader")
        scheme, encoded = env["GIT_CONFIG_VALUE_0"].split(" ", 2)[1:]
        self.assertEqual(scheme, "Basic")
        self.assertEqual(base64.b64decode(encoded).decode(), "VoiceOfML:hf-secret")

    def test_retired_ocr_flags_are_cleared_without_changing_sources(self):
        records = [{"Repo": "VoiceOfML/A", "File": "book", "Extension": "pdf", "Folder": ["docs"], "HasTxt": True},
                   {"Repo": "VoiceOfML/B", "File": "original", "Extension": "txt", "Folder": [], "HasTxt": True}]
        browser = {"VoiceOfML/A": {"docs": {"f": [{"n": "book", "e": "pdf", "t": True},
                                                   {"n": "unmatched", "e": "pdf", "t": True}]}}}
        original_records, original_browser = copy.deepcopy(records), copy.deepcopy(browser)
        for module in (self.space, self.pages):
            with self.subTest(module=module.__name__):
                actual_records, actual_browser = copy.deepcopy(records), copy.deepcopy(browser)
                module.clear_legacy_ocr_flags(actual_records, actual_browser)
                self.assertEqual([record["HasTxt"] for record in actual_records], [False, False])
                self.assertEqual([item["t"] for item in actual_browser["VoiceOfML/A"]["docs"]["f"]], [False, False])
                self.assertEqual(actual_records[0]["Folder"], ["docs"])
                self.assertEqual(actual_records[1]["File"], "original")
                packed = module.encode_search_payload(actual_records)
                self.assertEqual([row[5] for row in packed["rc"]], [0, 0])
                self.assertEqual(len(packed["rc"][0]), 6)
        self.assertEqual(records, original_records)
        self.assertEqual(browser, original_browser)

    def test_compact_payload_round_trips_storage_and_rejects_loose_shapes(self):
        records = [
            {"Repo": "VoiceOfML/A", "File": "book", "Extension": "pdf", "Folder": ["docs"], "Size": 10, "HasTxt": False},
            {"Repo": "VoiceOfML/A", "File": "scan", "Extension": "jpg", "Folder": ["docs"], "Size": 20,
             "HasTxt": False, "Storage": "docs/scan.JPG"},
        ]
        for module in (self.space, self.pages):
            with self.subTest(module=module.__name__):
                packed = module.encode_search_payload(records)
                self.assertEqual(len(packed["rc"][0]), 6)
                self.assertEqual(len(packed["rc"][1]), 7)
                decoded = module.decode_search_payload(packed)
                self.assertEqual(decoded[1]["Storage"], "docs/scan.JPG")
                for invalid in ([], {"v": 1}, {"v": 2, "rp": [], "fd": [], "rc": [[]]},
                                {**packed, "rc": [[0, "book", "pdf", 0, 10, 0, ""]]}):
                    with self.assertRaises(ValueError):
                        module.decode_search_payload(invalid)


if __name__ == "__main__":
    unittest.main()
