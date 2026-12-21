import copy
import gzip
import hashlib
import json
import unittest
from types import SimpleNamespace

from scripts import publish_reader_v3 as publication
from scripts import reader_legacy_image_cleanup as cleanup

ASSETS = publication.ASSETS
ACKED = {"hf": True, "pages": True}


class MemoryStore:
    def __init__(self):
        self.objects = {}
        self.writes = []
        self.writer = True

    def read_bytes(self, bucket, path):
        try:
            return self.objects[bucket, path]
        except KeyError:
            raise FileNotFoundError(path) from None

    def put(self, path, value):
        raw = value if isinstance(value, bytes) else publication.encode(value)
        self.objects[ASSETS, path] = raw
        self.writes.append(path)
        return raw

    put_bytes = put

    def list_files(self, bucket, prefixes):
        return {path for current, path in self.objects
                if current == bucket and path.startswith(prefixes)}

    def assert_serialized_writer(self, protocol):
        if not self.writer:
            raise ValueError("writer window missing")


class FakeCheckpoints:
    def __init__(self, store):
        self.store = store
        self.writes = []
        self.conflict_path = None
        self.error_message = "Reader stream checkpoint write unconfirmed or conflicted; inspect before recovery"

    def read(self, bucket, path):
        try:
            raw = self.store.read_bytes(bucket, path)
        except FileNotFoundError:
            return SimpleNamespace(value=None, etag=None, raw_sha256=None, raw=None)
        value = json.loads(raw)
        digest = hashlib.sha256(raw).hexdigest()
        return SimpleNamespace(value=value, etag='"' + digest + '"', raw_sha256=digest, raw=raw)

    def write_once(self, bucket, path, value, etag, *, operation_id, before_put=None):
        if value.get('checkpoint_operation') != operation_id:
            raise ValueError('checkpoint operation mismatch')
        if before_put is not None:
            before_put()
        if path == self.conflict_path:
            raise RuntimeError(self.error_message)
        raw = (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + '\n').encode()
        try:
            current = self.store.read_bytes(bucket, path)
        except FileNotFoundError:
            current = None
        current_token = None if current is None else '"' + hashlib.sha256(current).hexdigest() + '"'
        if etag != current_token:
            raise RuntimeError('Reader stream checkpoint write unconfirmed or conflicted; inspect before recovery')
        self.store.objects[bucket, path] = raw
        self.store.writes.append(path)
        self.writes.append(path)
        return 'written'


def _encode(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + '\n').encode()


class LegacyImageCleanupTests(unittest.TestCase):
    def setUp(self):
        self.store = MemoryStore()
        sidecar_raw = gzip.compress(publication.encode({"v": 1, "f": {}}), mtime=0)
        sidecar_sha = hashlib.sha256(sidecar_raw).hexdigest()
        sidecar_path = f"reader-index/snapshots/{sidecar_sha}/reader_assets.json.gz"
        self.store.put(sidecar_path, sidecar_raw)
        catalog_body = {
            "version": 3, "kind": "reader-reading-catalog",
            "files": {}, "base_sidecar": publication.metadata(ASSETS, sidecar_path, sidecar_raw),
        }
        generation = publication.text.digest(catalog_body)
        catalog = {**catalog_body, "generation": generation}
        publication.validate_catalog(catalog)
        catalog_path = f"reader-index/v3/generations/{generation}/catalog.json"
        catalog_raw = self.store.put(catalog_path, catalog)
        catalog_ref = publication.metadata(ASSETS, catalog_path, catalog_raw)
        self.generation = generation
        self.store.put(publication.POINTER, {
            "version": 1, "kind": "reader-reading-pointer",
            "generation": generation, "catalog": catalog_ref, "resources": [catalog_ref],
        })
        self.store.put(f"reader-index/v3/promotions/{generation}.json", {
            "version": 1, "kind": "reader-reading-promotion",
            "generation": generation, "resources": [catalog_ref],
            "acks": ACKED, "receipts": {}, "retention_days": 1,
            "created_at": "2026-12-20T00:00:00+00:00",
        })

        self.removed = ["old-a", "old-b"]
        self.removed_sha = hashlib.sha256("\n".join(self.removed).encode()).hexdigest()
        plan = {
            "version": 1, "kind": "reader-image-native-reclaim-plan",
            "reclaim_id": "fixture-reclaim",
            "selection": {
                "v1_removed_count": len(self.removed),
                "v1_removed_keys_sha256": self.removed_sha,
                "v1_removed_keys": self.removed,
            },
        }
        plan_raw = gzip.compress(publication.encode(plan), mtime=0)
        self.plan_raw = self.store.put(cleanup.PLAN, plan_raw)
        self.plan_sha = hashlib.sha256(self.plan_raw).hexdigest()

        canonical = {
            "version": 1, "kind": "image-page-stream-index",
            "files": [{"key": "keep-a", "path": "a"}, {"key": "keep-b", "path": "b"}],
        }
        self.canonical_raw = self.store.put(cleanup.CANONICAL, _encode(canonical))
        self.canonical_sha = hashlib.sha256(self.canonical_raw).hexdigest()

        self.shard_paths = list(cleanup.SHARDS)
        self.shard_baselines = {}
        self.shard_raws = {}
        for path in self.shard_paths:
            payload = {
                "version": 1, "kind": "image-page-stream-index",
                "files": [
                    {"key": "keep-a", "manifest": "manifest-a"},
                    {"key": "old-a", "manifest": "old-manifest-a"},
                    {"key": "keep-b", "manifest": "manifest-b"},
                    {"key": "old-b", "manifest": "old-manifest-b"},
                ],
            }
            raw = _encode(payload)
            self.store.put(path, raw)
            self.shard_raws[path] = raw
            self.shard_baselines[path] = hashlib.sha256(raw).hexdigest()
        self.options = {
            "expected_generation": self.generation,
            "expected_plan_sha256": self.plan_sha,
            "expected_v1_index_sha256": self.canonical_sha,
            "expected_removed_keys_sha256": self.removed_sha,
            "expected_removed_entries": 16,
            "expected_kept_entries": 16,
            "expected_shards": dict(self.shard_baselines),
        }

    def test_shards_are_checkpoint_cas_allowlisted(self):
        for path in cleanup.SHARDS:
            with self.subTest(path=path):
                self.assertIsNotNone(cleanup.checkpoints.ROOT.fullmatch(path))

    def test_dry_run_plans_exact_removals_without_writes(self):
        checkpoints = FakeCheckpoints(self.store)
        before = copy.deepcopy(self.store.objects)
        report = cleanup.cleanup_image_v1_shards(
            self.store, self.options, conditional_store=checkpoints, s3=self.store)
        self.assertFalse(report["applied"])
        self.assertEqual(report["outcome"], "planned")
        self.assertEqual(report["v1_removed_keys"], 2)
        self.assertEqual(report["removed_entries"], 16)
        self.assertEqual(report["kept_entries"], 16)
        self.assertEqual(report["files_changed"], 8)
        self.assertFalse(report["objects_deleted"])
        self.assertFalse(report["deletion_authorized"])
        self.assertTrue(report["ordinary_gc_required"])
        self.assertFalse(report["graph_complete"])
        self.assertFalse(report["fully_unreferenced"])
        self.assertTrue(all("write_outcome" not in item for item in report["writes"]))
        self.assertEqual(self.store.objects, before)
        self.assertEqual(checkpoints.writes, [])

    def test_apply_rewrites_only_stale_shard_rows(self):
        checkpoints = FakeCheckpoints(self.store)
        report = cleanup.cleanup_image_v1_shards(
            self.store, self.options, apply=True, conditional_store=checkpoints, s3=self.store)
        self.assertTrue(report["applied"])
        self.assertEqual(report["outcome"], "applied")
        self.assertEqual(len(checkpoints.writes), 8)
        self.assertTrue(all(item["write_outcome"] == "written" for item in report["writes"]))
        for item in report["writes"]:
            raw = self.store.read_bytes(ASSETS, item["path"])
            self.assertEqual(hashlib.sha256(raw).hexdigest(), item["new_sha256"])
            value = json.loads(raw)
            self.assertEqual([row["key"] for row in value["files"]], ["keep-a", "keep-b"])
            self.assertEqual(value["files"], [
                {"key": "keep-a", "manifest": "manifest-a"},
                {"key": "keep-b", "manifest": "manifest-b"},
            ])
            self.assertIn("checkpoint_operation", value)
            self.assertNotIn("old-a", [row["key"] for row in value["files"]])
        self.assertEqual(self.store.read_bytes(ASSETS, cleanup.CANONICAL), self.canonical_raw)
        self.assertEqual(self.store.read_bytes(ASSETS, cleanup.PLAN), self.plan_raw)

    def test_conflict_stops_without_writing_remaining_shards(self):
        checkpoints = FakeCheckpoints(self.store)
        checkpoints.conflict_path = self.shard_paths[3]
        report = cleanup.cleanup_image_v1_shards(
            self.store, self.options, apply=True, conditional_store=checkpoints, s3=self.store)
        self.assertFalse(report["applied"])
        self.assertEqual(report["outcome"], "conflict")
        self.assertEqual(report["failure"]["path"], self.shard_paths[3])
        self.assertEqual(len(checkpoints.writes), 3)
        self.assertEqual(report["writes"][-1]["write_outcome"], "conflict")
        self.assertEqual(self.store.read_bytes(ASSETS, self.shard_paths[3]),
                         self.shard_raws[self.shard_paths[3]])
        self.assertEqual(self.store.read_bytes(ASSETS, self.shard_paths[7]),
                         self.shard_raws[self.shard_paths[7]])

    def test_unknown_write_outcome_is_reported_as_unknown(self):
        checkpoints = FakeCheckpoints(self.store)
        checkpoints.conflict_path = self.shard_paths[0]
        checkpoints.error_message = "Reader stream checkpoint write unconfirmed; inspect before recovery"
        report = cleanup.cleanup_image_v1_shards(
            self.store, self.options, apply=True, conditional_store=checkpoints, s3=self.store)
        self.assertFalse(report["applied"])
        self.assertEqual(report["outcome"], "unknown")
        self.assertEqual(report["failure"]["path"], self.shard_paths[0])

    def test_frozen_baseline_mismatches_fail_closed(self):
        mutations = {
            "plan": lambda options: options.update(expected_plan_sha256="0" * 64),
            "canonical": lambda options: options.update(expected_v1_index_sha256="1" * 64),
            "shard": lambda options: options["expected_shards"].update(
                {cleanup.SHARDS[0]: "2" * 64}),
            "removed_entries": lambda options: options.update(expected_removed_entries=15),
            "kept_entries": lambda options: options.update(expected_kept_entries=15),
        }
        for name, mutate in mutations.items():
            with self.subTest(name=name):
                options = copy.deepcopy(self.options)
                mutate(options)
                checkpoints = FakeCheckpoints(self.store)
                with self.assertRaises(ValueError):
                    cleanup.cleanup_image_v1_shards(
                        self.store, options, conditional_store=checkpoints, s3=self.store)
                self.assertEqual(checkpoints.writes, [])

    def test_canonical_removed_key_overlap_fails(self):
        canonical = {
            "version": 1, "kind": "image-page-stream-index",
            "files": [{"key": "keep-a"}, {"key": "keep-b"}, {"key": "old-a"}],
        }
        raw = self.store.put(cleanup.CANONICAL, _encode(canonical))
        options = copy.deepcopy(self.options)
        options["expected_v1_index_sha256"] = hashlib.sha256(raw).hexdigest()
        with self.assertRaises(ValueError):
            cleanup.cleanup_image_v1_shards(
                self.store, options, conditional_store=FakeCheckpoints(self.store), s3=self.store)

    def test_writer_guard_failure_blocks_apply(self):
        self.store.writer = False
        checkpoints = FakeCheckpoints(self.store)
        with self.assertRaises(ValueError):
            cleanup.cleanup_image_v1_shards(
                self.store, self.options, apply=True,
                conditional_store=checkpoints, s3=self.store)
        self.assertEqual(checkpoints.writes, [])


if __name__ == "__main__":
    unittest.main()
