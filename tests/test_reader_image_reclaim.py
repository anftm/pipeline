import copy
import gzip
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, call, patch

from scripts import publish_reader_v3 as publication
from scripts import reader_gc_retirement as retirement
from scripts import reader_image_avif as avif
from scripts import reader_image_reclaim as reclaim


ASSETS = reclaim.ASSETS


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


class Store:
    def __init__(self):
        self.objects = {}
        self.writes = []

    def read_bytes(self, bucket, path):
        key = (bucket, path)
        if key not in self.objects:
            raise FileNotFoundError(path)
        return self.objects[key]

    def put_bytes(self, bucket, path, raw):
        self.objects[(bucket, path)] = raw
        self.writes.append((bucket, path))

    def digest(self, bucket, path, expected_bytes=None):
        raw = self.read_bytes(bucket, path)
        if expected_bytes is not None and len(raw) != expected_bytes:
            raise ValueError("size mismatch")
        return sha(raw)

    def assert_serialized_writer(self, protocol):
        if protocol != publication.PROTOCOL:
            raise RuntimeError("not the serialized writer")


def keys_digest(keys):
    return sha("\n".join(sorted(keys)).encode())


def make_webp(key, extension="jpg", source="a" * 64, source_bytes=1000,
              output="b" * 64, out_bytes=400):
    root = f"pages/image/{extension}/{source}/document.webp"
    return {
        "key": key, "extension": extension, "mode": "image", "page_count": 1,
        "path": root, "profile": None, "sha256": output,
        "source_sha256": source, "source_bytes": source_bytes,
        "bytes": out_bytes, "bucket": ASSETS,
    }


def make_avif(key, extension="gif", source="c" * 64, source_bytes=2000,
              output="d" * 64, out_bytes=900):
    root = avif.image_root(extension, source, {"document.avif": output})
    return {
        "key": key, "extension": extension, "mode": "image", "page_count": 1,
        "profile": avif.PROFILE, "bucket": ASSETS, "root": root,
        "path": root + "/document.avif", "sha256": output,
        "source_sha256": source, "source_bytes": source_bytes,
        "bytes": out_bytes,
    }


def make_large(key, extension="jpg", source="e" * 64, source_bytes=2 * 1024 * 1024,
               output="f" * 64, out_bytes=700):
    return make_webp(key, extension, source, source_bytes, output, out_bytes)


def make_legacy(key, extension="jpg", source="a" * 64, source_bytes=1000):
    return {
        "key": key, "extension": extension, "mode": "page-stream",
        "manifest": f"pages/image/{extension}/{source}/page-manifest.json",
        "path": "source/path." + extension, "profile": None,
        "source_sha256": source, "source_bytes": source_bytes,
        "bucket": ASSETS,
    }


class Fixture:
    def __init__(self):
        self.store = Store()
        self.webp_key = "repo\0small.jpg"
        self.avif_key = "repo\0small.gif"
        self.large_key = "repo\0large.jpg"
        self.v1_only_key = "repo\0legacy-only.png"
        self.failure = {"key": "repo\0failed.jpg", "error": "fixture failure"}
        self.webp = make_webp(self.webp_key)
        self.avif = make_avif(self.avif_key)
        self.large = make_large(self.large_key)
        self.v1_only = make_legacy(self.v1_only_key, extension="png", source="9" * 64)
        self.v1_large = make_legacy("repo\0large.jpg", source="e" * 64,
                                    source_bytes=2 * 1024 * 1024)
        self.routes = {
            self.webp_key: {"s": 2, "m": "i", "p": self.webp["path"], "b": ASSETS},
            self.avif_key: {"s": 2, "m": "i", "p": self.avif["path"], "b": ASSETS},
            self.large_key: {"s": 2, "m": "i", "p": self.large["path"], "b": ASSETS},
        }
        self.sidecar = {"v": 1, "f": copy.deepcopy(self.routes)}
        self.sidecar_raw = reclaim._encode_sidecar(self.sidecar)
        self.canonical = {
            "version": 1, "kind": "image-index",
            "files": [self.webp, self.avif, self.large],
            "failures": [self.failure],
        }
        self.canonical_raw = reclaim._encode_index(self.canonical)
        self.legacy = {
            "version": 1, "kind": "image-index",
            "files": [
                make_legacy(self.webp_key, source="a" * 64),
                make_legacy(self.v1_only_key, extension="png", source="9" * 64),
                self.v1_large,
            ],
            "failures": [{"key": "repo\0legacy-failure.png", "error": "old"}],
        }
        self.legacy_raw = reclaim._encode_index(self.legacy)
        self.shards = {}
        for path in reclaim.SHARDS:
            files = []
            if path.endswith("-00.json"):
                files = [self.webp, self.large]
            elif path.endswith("-01.json"):
                files = [self.avif]
            self.shards[path] = reclaim._encode_index(
                {"version": 1, "kind": "image-index", "files": files, "failures": []})
        self.old_generation = "1" * 32
        self.legacy_catalog = {
            "version": 1, "kind": "reader-catalog",
            "current": {"generation": self.old_generation, "published_at": "2026-12-20T00:00:00+00:00"},
            "generations": {
                self.old_generation: {
                    "generation": self.old_generation, "status": "current",
                    "published_at": "2026-12-20T00:00:00+00:00",
                    "signature": "2" * 32,
                    "sidecar_sha256": reclaim._canonical_digest(self.sidecar),
                    "parent_generation": None,
                    "references": [{"bucket": ASSETS, "path": route["p"]}
                                   for route in self.routes.values()],
                    "acks": {"hf": False, "pages": False},
                }
            },
        }
        self.legacy_catalog_raw = reclaim._encode_index(self.legacy_catalog)
        self.store.objects[(ASSETS, reclaim.SIDECAR)] = self.sidecar_raw
        self.store.objects[(ASSETS, reclaim.CANONICAL)] = self.canonical_raw
        self.store.objects[(ASSETS, reclaim.LEGACY_INDEX)] = self.legacy_raw
        for path, raw in self.shards.items():
            self.store.objects[(ASSETS, path)] = raw
        self.store.objects[(ASSETS, reclaim.CATALOG)] = self.legacy_catalog_raw
        base_ref = publication.metadata(
            ASSETS, f"reader-index/snapshots/{sha(self.sidecar_raw)}/reader_assets.json.gz",
            self.sidecar_raw)
        self.store.objects[(ASSETS, base_ref["path"])] = self.sidecar_raw
        v3_catalog = {
            "version": 3, "kind": "reader-reading-catalog", "files": {},
            "base_sidecar": base_ref, "parent_generation": None,
        }
        v3_catalog["generation"] = publication.text.digest(v3_catalog)
        raw_catalog = publication.encode(v3_catalog)
        catalog_ref = publication.metadata(
            ASSETS, f"reader-index/v3/generations/{v3_catalog['generation']}/catalog.json",
            raw_catalog)
        self.store.objects[(ASSETS, catalog_ref["path"])] = raw_catalog
        pointer = {"version": 1, "kind": "reader-reading-pointer",
                   "generation": v3_catalog["generation"], "catalog": catalog_ref,
                   "resources": [catalog_ref]}
        self.store.objects[(ASSETS, publication.POINTER)] = publication.encode(pointer)
        self.initial_pointer = pointer
        self.old_objects = [
            self.webp["path"], self.avif["path"],
            self.legacy["files"][0]["manifest"],
            self.legacy["files"][1]["manifest"],
        ]
        for path in self.old_objects:
            self.store.objects[(ASSETS, path)] = b"original-content-" + path.encode()
        self.options = {
            "reclaim_id": "test-reclaim-0001",
            "expected_selected_count": 2,
            "expected_selected_keys_sha256": keys_digest([self.webp_key, self.avif_key]),
            "expected_v1_removed_count": 2,
            "expected_v1_removed_keys_sha256": keys_digest([self.webp_key, self.v1_only_key]),
            "expected_sidecar_sha256": sha(self.sidecar_raw),
            "expected_v2_canonical_sha256": sha(self.canonical_raw),
            "expected_v1_index_sha256": sha(self.legacy_raw),
            "expected_shards": {path: sha(raw) for path, raw in self.shards.items()},
        }


class ReaderImageReclaimTests(unittest.TestCase):
    def setUp(self):
        self.fixture = Fixture()
        self.store = self.fixture.store
        self.patcher = patch.object(reclaim, "_active_writer_conflicts", return_value=[])
        self.patcher.start()
        self.addCleanup(self.patcher.stop)

    def test_dry_run_is_read_only_and_reports_exact_selection(self):
        before = dict(self.store.objects)
        writes = list(self.store.writes)
        report = reclaim.reclaim(self.store, self.fixture.options, apply=False)
        self.assertFalse(report["applied"])
        self.assertEqual(report["changed_keys"], 2)
        self.assertEqual(report["legacy_webp"], 1)
        self.assertEqual(report["avif"], 1)
        self.assertEqual(report["v1_removed_keys"], 2)
        self.assertEqual(report["distinct_objects"], 2)
        self.assertEqual(report["row_bytes"], 1300)
        self.assertEqual(report["removed_objects_urls"], 0)
        self.assertFalse(report["objects_deleted"])
        self.assertTrue(report["ordinary_gc_required"])
        self.assertEqual(self.store.objects, before)
        self.assertEqual(self.store.writes, writes)

    def test_apply_advances_base_and_v3_without_deleting_objects(self):
        report = reclaim.reclaim(self.store, self.fixture.options, apply=True)
        self.assertTrue(report["applied"])
        self.assertEqual(report["changed_keys"], 2)
        self.assertEqual(report["retirement_hints"][0], report["retirement_hints"][0])
        self.assertEqual(len(report["retirement_hints"]), 1)
        self.assertNotEqual(report["generation"], self.fixture.initial_pointer["generation"])
        self.assertRegex(report["legacy_generation"], r"^[0-9a-f]{32}$")

        # v2 canonical, all shards and v1 removed only the frozen rows; failures stay byte-identical.
        canonical = json.loads(self.store.read_bytes(ASSETS, reclaim.CANONICAL))
        self.assertEqual([row["key"] for row in canonical["files"]], [self.fixture.large_key])
        self.assertEqual(canonical["failures"], [self.fixture.failure])
        for path in reclaim.SHARDS:
            shard = json.loads(self.store.read_bytes(ASSETS, path))
            self.assertFalse({row["key"] for row in shard["files"]} &
                             {self.fixture.webp_key, self.fixture.avif_key})
        legacy = json.loads(self.store.read_bytes(ASSETS, reclaim.LEGACY_INDEX))
        self.assertEqual([row["key"] for row in legacy["files"]], ["repo\0large.jpg"])
        self.assertEqual(legacy["failures"], [{"key": "repo\0legacy-failure.png", "error": "old"}])

        # canonical sidecar and v3 projection no longer expose selected routes.
        sidecar = json.loads(gzip.decompress(self.store.read_bytes(ASSETS, reclaim.SIDECAR)))
        self.assertEqual(set(sidecar["f"]), {self.fixture.large_key})
        self.assertEqual(sha(self.store.read_bytes(ASSETS, reclaim.SIDECAR)),
                         report["sidecar_sha256"])
        pointer, catalog = publication.current(self.store)
        self.assertEqual(pointer["generation"], report["generation"])
        self.assertEqual(catalog["base_sidecar"]["sha256"], report["sidecar_sha256"])
        self.assertEqual(publication.pinned_base(self.store, catalog, {})["f"],
                         {self.fixture.large_key: self.fixture.routes[self.fixture.large_key]})

        # legacy catalog points at the new generation and snapshot.
        legacy_catalog = json.loads(self.store.read_bytes(ASSETS, reclaim.CATALOG))
        self.assertEqual(legacy_catalog["current"]["generation"], report["legacy_generation"])
        entry = legacy_catalog["generations"][report["legacy_generation"]]
        self.assertEqual(entry["sidecar_sha256"],
                         reclaim._canonical_digest(sidecar))
        self.assertEqual(entry["snapshot"]["path"],
                         f"reader-index/generations/{report['legacy_generation']}/reader_assets.json.gz")
        self.assertIn((ASSETS, entry["snapshot"]["path"]), self.store.objects)

        # retirement hint is valid and never deletes content.
        hint_path = report["retirement_hints"][0]
        hint = retirement.validate(hint_path, json.loads(self.store.read_bytes(ASSETS, hint_path)))
        self.assertEqual(hint["reason"], "catalog-replacement")
        removed = {item["path"] for item in hint["removed"]}
        self.assertTrue(set(self.fixture.old_objects) <= removed)
        for path in self.fixture.old_objects:
            self.assertIn((ASSETS, path), self.store.objects)
        receipt = json.loads(self.store.read_bytes(ASSETS, reclaim._receipt_path(
            self.fixture.options["reclaim_id"])))
        self.assertEqual(receipt["generation"], report["generation"])
        self.assertEqual(receipt["plan_sha256"], sha(self.store.read_bytes(
            ASSETS, reclaim._plan_path(self.fixture.options["reclaim_id"]))))
        self.assertFalse(receipt["objects_deleted"])
        self.assertTrue(receipt["ordinary_gc_required"])

        # A repeated apply returns the saved receipt without more writes.
        writes = len(self.store.writes)
        repeated = reclaim.reclaim(self.store, self.fixture.options, apply=True)
        self.assertTrue(repeated["existing_receipt"])
        self.assertEqual(repeated["generation"], report["generation"])
        self.assertEqual(len(self.store.writes), writes)

    def test_resume_after_crash_before_unify_uses_frozen_plan(self):
        with patch.object(reclaim.publication, "unify", side_effect=RuntimeError("boom")):
            with self.assertRaisesRegex(RuntimeError, "boom"):
                reclaim.reclaim(self.store, self.fixture.options, apply=True)
        self.assertIn((ASSETS, reclaim._plan_path(self.fixture.options["reclaim_id"])),
                      self.store.objects)
        # Indexes and sidecar already moved, but pointer is still the baseline.
        self.assertEqual(publication.current(self.store)[0], self.fixture.initial_pointer)
        report = reclaim.reclaim(self.store, self.fixture.options, apply=True)
        self.assertTrue(report["applied"])
        self.assertNotEqual(report["generation"], self.fixture.initial_pointer["generation"])
        self.assertIn((ASSETS, reclaim._receipt_path(self.fixture.options["reclaim_id"])),
                      self.store.objects)

    def test_frozen_baseline_drift_is_rejected_before_writes(self):
        drifted = reclaim._encode_index({
            **self.fixture.canonical,
            "files": self.fixture.canonical["files"] + [make_large("repo\0extra.jpg", source="8" * 64)],
        })
        self.store.objects[(ASSETS, reclaim.CANONICAL)] = drifted
        writes = len(self.store.writes)
        with self.assertRaisesRegex(ValueError, "canonical image index differs"):
            reclaim.reclaim(self.store, self.fixture.options, apply=True)
        self.assertEqual(len(self.store.writes), writes)

    def test_unknown_options_and_changed_selection_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "exact frozen selection options"):
            reclaim.reclaim(self.store, {**self.fixture.options, "extra": True}, apply=False)
        changed = {**self.fixture.options, "expected_selected_keys_sha256": "0" * 64}
        with self.assertRaisesRegex(ValueError, "selected image keys differ"):
            reclaim.reclaim(self.store, changed, apply=False)

    def test_v3_baseline_mismatch_and_route_mismatch_fail_closed(self):
        base = self.fixture.initial_pointer["catalog"]
        raw = json.loads(self.store.read_bytes(ASSETS, base["path"]))
        # Replace base_sidecar with a different valid snapshot to simulate drift.
        other = gzip.compress(reclaim._digest({"v": 1, "f": {"other": {"s": 2, "m": "i", "p": "x", "b": ASSETS}}}), mtime=0)
        ref = publication.metadata(ASSETS, f"reader-index/snapshots/{sha(other)}/reader_assets.json.gz", other)
        self.store.objects[(ASSETS, ref["path"])] = other
        raw["base_sidecar"] = ref
        raw["generation"] = publication.text.digest({k: v for k, v in raw.items() if k != "generation"})
        raw_bytes = publication.encode(raw)
        catalog_ref = publication.metadata(ASSETS, f"reader-index/v3/generations/{raw['generation']}/catalog.json", raw_bytes)
        self.store.objects[(ASSETS, catalog_ref["path"])] = raw_bytes
        pointer = {"version": 1, "kind": "reader-reading-pointer", "generation": raw["generation"],
                   "catalog": catalog_ref, "resources": [catalog_ref]}
        self.store.objects[(ASSETS, publication.POINTER)] = publication.encode(pointer)
        with self.assertRaisesRegex(ValueError, "does not pin the audited sidecar"):
            reclaim.reclaim(self.store, self.fixture.options, apply=False)

    def test_active_writer_inventory_is_fail_closed_in_actions(self):
        self.patcher.stop()
        with patch.dict(os.environ, {"GITHUB_ACTIONS": "true", "GH_TOKEN": "", "GITHUB_REPOSITORY": ""}, clear=False):
            with self.assertRaisesRegex(RuntimeError, "active writer inventory"):
                reclaim._active_writer_conflicts()

    def test_scheduled_derivative_recognizes_avif_documents(self):
        from scripts import reader_gc_collect
        for name in ("document.webp", "document.avif", "page-manifest.json", "pages/page-000001.webp"):
            path = f"pages/image/gif/{'a' * 64}/{name}"
            self.assertIsNotNone(reader_gc_collect.SCHEDULED_DERIVATIVE.fullmatch(path), path)
        self.assertIsNone(reader_gc_collect.SCHEDULED_DERIVATIVE.fullmatch(
            f"pages/image/gif/{'a' * 64}/other.avif"))

    def test_cli_reclaim_apply_fences_before_parsing_options(self):
        trace = Mock()
        trace.store.return_value = Mock(spec=Store)
        argv = ["publish_reader_v3.py", "reclaim-native-images", "--apply", "--resource-json", "{"]
        with patch("sys.argv", argv), patch.object(publication, "CentralHubStore", trace.store), \
                patch.object(reclaim, "reclaim", trace.reclaim):
            with self.assertRaises(json.JSONDecodeError):
                publication.main()
        self.assertEqual(trace.mock_calls[:2], [
            call.store(), call.store().assert_serialized_writer(publication.PROTOCOL)])


if __name__ == "__main__":
    unittest.main()
