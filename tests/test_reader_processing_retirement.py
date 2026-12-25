import copy
from datetime import datetime, timedelta, timezone
import gzip
import hashlib
import json
import unittest
from types import SimpleNamespace

from scripts import publish_reader_v3 as publication
from scripts import reader_gc_graph as graph
from scripts import reader_processing_retirement as processing
from scripts import reader_v3_retirement as retirement

ASSETS = publication.ASSETS
NOW = datetime(2026, 12, 20, 18, 0, tzinfo=timezone.utc)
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
            raise RuntimeError('Reader stream checkpoint write unconfirmed or conflicted; inspect before recovery')
        raw = (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + '\n').encode()
        try:
            current = self.store.read_bytes(bucket, path)
        except FileNotFoundError:
            current = None
        current_token = None if current is None else '"' + hashlib.sha256(current).hexdigest() + '"'
        if etag != current_token:
            raise RuntimeError('Reader stream checkpoint write unconfirmed or conflicted; inspect before recovery')
        self.store.objects[bucket, path] = raw
        self.writes.append(path)
        if self.store.read_bytes(bucket, path) != raw:
            raise RuntimeError('Reader stream checkpoint readback differs')
        return 'written'


class ConditionalStore:
    def __init__(self, primary, mode="success"):
        self.primary = primary
        self.mode = mode
        self.put_attempted = False

    def read_for_update(self, bucket, path):
        assert (bucket, path) == (ASSETS, retirement.STATE)
        if self.put_attempted and self.mode == "unreadable":
            raise OSError("readback unavailable")
        try:
            raw = self.primary.read_bytes(bucket, path)
        except FileNotFoundError:
            return None, None
        return raw, "token:" + hashlib.sha256(raw).hexdigest()

    def put_if_match(self, bucket, path, raw, token):
        assert (bucket, path) == (ASSETS, retirement.STATE)
        self.put_attempted = True
        if self.mode == "conflict":
            self.primary.objects[bucket, path] = b'{"foreign":true}'
            raise RuntimeError("CAS conflict")
        if self.mode == "unknown":
            raise OSError("response lost")
        actual, current = self.read_for_update(bucket, path)
        if current != token:
            raise RuntimeError("CAS conflict")
        self.primary.objects[bucket, path] = raw
        self.primary.writes.append((bucket, path))
        if self.mode == "lost-response":
            raise OSError("committed but response lost")


class ProcessingRetirementTests(unittest.TestCase):
    def setUp(self):
        self.store = MemoryStore()
        self.current_gen, self.current_ref = self.catalog("current", {"current.pdf": {"p": "x"}})
        self.pointer = {
            "version": 1, "kind": "reader-reading-pointer",
            "generation": self.current_gen, "catalog": self.current_ref,
            "resources": [self.current_ref],
        }
        self.store.put(publication.POINTER, self.pointer)
        receipts = {
            surface: {
                "version": 1, "surface": surface, "active": True,
                "generation": self.current_gen,
                "catalog_sha256": self.current_ref["sha256"], "files": 0,
                "projection_verified": True,
                "checked_url": "https://fixture/" + surface,
                "checked_at": "2026-12-19T00:00:00+00:00",
            } for surface in ("hf", "pages")
        }
        self.store.put(f"reader-index/v3/promotions/{self.current_gen}.json", {
            "version": 1, "kind": "reader-reading-promotion",
            "generation": self.current_gen, "resources": [self.current_ref],
            "acks": ACKED, "receipts": receipts, "retention_days": 30,
            "created_at": "2026-12-19T00:00:00+00:00",
        })
        legacy = {
            "version": 1, "kind": "reader-catalog",
            "current": {"generation": "1" * 32},
            "generations": {"1" * 32: {"generation": "1" * 32, "status": "current"}},
            "retired_generations": {
                "2" * 32: {"generation": "2" * 32, "replacement_generation": "1" * 32,
                           "replacement_acks": ACKED},
            },
        }
        self.catalog_raw = self.store.put(processing.CATALOG, legacy)
        self.catalog_sha = hashlib.sha256(self.catalog_raw).hexdigest()
        self.index = "chapters/ebook/epub/index.json"
        self.shard = "chapters/ebook/epub/index-00.json"
        self.released = "reader-index/processing/stream-upload-" + "a" * 32 + ".json"
        self.unresolved = "reader-index/processing/stream-upload-" + "b" * 32 + ".json"
        self.active = "reader-index/processing/stream-upload-" + "c" * 32 + ".json"
        self.orphan = "reader-index/processing/stream-upload-" + "f" * 32 + ".json"
        self.record(self.released, "released", "1" * 32)
        self.record(self.unresolved, "released", "9" * 32)
        self.record(self.active, "processing")
        self.record(self.orphan, "processing")
        self.payload = {
            "version": 1, "kind": "ebook-chapter-stream-index",
            "files": [
                {"key": "a", "processing_roots": [self.released, self.active]},
                {"key": "b", "processing_roots": [self.unresolved]},
            ],
            "failures": [],
        }
        self.store.put(self.index, self.payload)
        self.store.put(self.shard, self.payload)
        self.canary = b"keep"
        self.store.objects[ASSETS, "media/audio/mp3/" + "a" * 64 + "/audio.mp3"] = self.canary
        self.detach_options = {
            "expected_generation": self.current_gen,
            "expected_catalog_sha256": self.catalog_sha,
            "max_writes": 8,
        }
        self.state = {
            "version": 1, "kind": "reader-v3-retirement",
            "resources": [], "retired_paths": [],
            "rollback_replacements": {},
            "replacement_generation": self.current_gen,
            "replacement_acks": ACKED,
            "unknown_metadata": {"preserve": [1, 2]},
        }
        self.state_raw = self.store.put(retirement.STATE, self.state)
        self.ccrd = "reader-index/processing/ccrd-body-rebuild-" + "d" * 16 + "-20261025.json"
        self.pdf = "reader-index/processing/pdf-derived-" + "e" * 64 + ".json"
        self.record(self.ccrd, "withdrawn", resources=[])
        self.record(self.pdf, "processing", resources=[
            {"bucket": processing.lifecycle.READER_ASSETS_BUCKET,
             "root": "objects/aa/" + "a" * 64 + "/" + "b" * 16}])
        self.targets = sorted([self.orphan, self.ccrd, self.pdf])
        self.retire_options = {
            "expected_generation": self.current_gen,
            "expected_retirement_sha256": hashlib.sha256(self.state_raw).hexdigest(),
            "retire_records": self.targets,
        }

    def catalog(self, label, files):
        sidecar_raw = gzip.compress(publication.encode({"v": 1, "f": files}), mtime=0)
        sidecar_sha = hashlib.sha256(sidecar_raw).hexdigest()
        sidecar_path = f"reader-index/snapshots/{sidecar_sha}/reader_assets.json.gz"
        self.store.put(sidecar_path, sidecar_raw)
        sidecar_ref = publication.metadata(ASSETS, sidecar_path, sidecar_raw)
        body = {
            "version": 3, "kind": "reader-reading-catalog",
            "files": {}, "base_sidecar": sidecar_ref,
        }
        generation = publication.text.digest(body)
        value = {**body, "generation": generation}
        publication.validate_catalog(value)
        path = f"reader-index/v3/generations/{generation}/catalog.json"
        raw = self.store.put(path, value)
        return generation, publication.metadata(ASSETS, path, raw)

    def record(self, path, status, generation=None, *, resources=None,
               created_at="2026-11-01T00:00:00+00:00"):
        if resources is None:
            resources = [{"bucket": ASSETS, "root": "media/audio/mp3/" + "a" * 64}]
        value = {
            "version": 1, "kind": "reader-processing-roots", "status": status,
            "operation": "reader-stream-upload", "resources": resources,
            "created_at": created_at, "updated_at": created_at, "heartbeat_at": created_at,
            "release_policy": "explicit-publisher-handoff",
        }
        if generation is not None:
            value["generation"] = generation
            value["released_at"] = created_at
        self.store.put(path, value)
        return value

    def test_all_processing_index_paths_are_cas_allowlisted(self):
        for path in processing.processing_index_paths():
            with self.subTest(path=path):
                self.assertIsNotNone(processing.checkpoints.ROOT.fullmatch(path))

    def test_detach_dry_run_only_plans_released_resolved_references(self):
        checkpoints = FakeCheckpoints(self.store)
        before = copy.deepcopy(self.store.objects)
        report = processing.detach_processing_roots(
            self.store, self.detach_options, conditional_store=checkpoints, s3=self.store)
        self.assertFalse(report["applied"])
        self.assertEqual(report["outcome"], "planned")
        self.assertEqual(report["released_resolved_records"], 1)
        self.assertEqual(report["released_unresolved_records"], 1)
        self.assertEqual(report["active_records"], 1)
        self.assertEqual(report["references_removed"], 2)
        self.assertEqual(report["files_changed"], 2)
        self.assertEqual(report["writes"], [
            {"path": self.shard, "removed_references": 1, "rows_changed": 1},
            {"path": self.index, "removed_references": 1, "rows_changed": 1},
        ])
        self.assertFalse(report["objects_deleted"])
        self.assertTrue(report["ordinary_gc_required"])
        self.assertEqual(self.store.objects, before)
        self.assertEqual(checkpoints.writes, [])

    def test_detach_apply_rewrites_shards_then_canonical_with_cas(self):
        checkpoints = FakeCheckpoints(self.store)
        report = processing.detach_processing_roots(
            self.store, self.detach_options, apply=True, conditional_store=checkpoints, s3=self.store)
        self.assertTrue(report["applied"])
        self.assertEqual(report["outcome"], "applied")
        self.assertEqual(checkpoints.writes, [self.shard, self.index])
        for path in (self.shard, self.index):
            value = json.loads(self.store.read_bytes(ASSETS, path))
            rows = {row["key"]: row for row in value["files"]}
            self.assertEqual(rows["a"]["processing_roots"], [self.active])
            self.assertEqual(rows["b"]["processing_roots"], [self.unresolved])
            self.assertRegex(value["checkpoint_operation"], r"^[0-9a-f]{32}$")
        self.assertEqual(self.store.objects[ASSETS, "media/audio/mp3/" + "a" * 64 + "/audio.mp3"], self.canary)

    def test_detach_requires_exact_baseline_and_bounds(self):
        checkpoints = FakeCheckpoints(self.store)
        for field, value in (("expected_catalog_sha256", "0" * 64),
                             ("expected_generation", "0" * 64),
                             ("max_writes", 1)):
            options = dict(self.detach_options)
            options[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                processing.detach_processing_roots(
                    self.store, options, apply=True, conditional_store=checkpoints, s3=self.store)
        self.assertEqual(checkpoints.writes, [])
        self.store.writer = False
        with self.assertRaisesRegex(ValueError, "writer window missing"):
            processing.detach_processing_roots(
                self.store, self.detach_options, apply=True,
                conditional_store=checkpoints, s3=self.store)

    def test_detach_conflict_reports_partial_without_blind_retry(self):
        checkpoints = FakeCheckpoints(self.store)
        checkpoints.conflict_path = self.index
        report = processing.detach_processing_roots(
            self.store, self.detach_options, apply=True, conditional_store=checkpoints, s3=self.store)
        self.assertFalse(report["applied"])
        self.assertEqual(report["outcome"], "conflict")
        self.assertEqual(len(report["writes"]), 2)
        self.assertEqual(report["writes"][0]["path"], self.shard)
        self.assertEqual(report["writes"][1]["write_outcome"], "conflict")
        self.assertEqual(checkpoints.writes, [self.shard])

    def test_retire_dry_run_and_apply_only_update_journal(self):
        before = copy.deepcopy(self.store.objects)
        report = processing.retire_processing_roots(
            self.store, self.retire_options, s3=self.store,
            checkpoint_store=FakeCheckpoints(self.store), now=NOW)
        self.assertFalse(report["applied"])
        self.assertEqual(report["outcome"], "planned")
        self.assertEqual(report["retired_records"], self.targets)
        self.assertFalse(report["objects_deleted"])
        self.assertTrue(report["ordinary_gc_required"])
        self.assertEqual(self.store.objects, before)
        conditional = ConditionalStore(self.store)
        report = processing.retire_processing_roots(
            self.store, self.retire_options, apply=True, s3=self.store,
            conditional_store=conditional, checkpoint_store=FakeCheckpoints(self.store), now=NOW)
        self.assertTrue(report["applied"])
        self.assertEqual(report["outcome"], "applied")
        after = json.loads(self.store.read_bytes(ASSETS, retirement.STATE))
        self.assertEqual(after["retired_paths"], self.targets)
        self.assertEqual(after["resources"], [])
        self.assertEqual(after["rollback_replacements"], {})
        self.assertEqual(after["unknown_metadata"], {"preserve": [1, 2]})
        self.assertEqual(after["replacement_generation"], self.current_gen)
        self.assertEqual(after["replacement_acks"], ACKED)
        for key, raw in before.items():
            if key not in {(ASSETS, retirement.STATE)}:
                self.assertEqual(self.store.objects[key], raw)

    def test_retire_rejects_live_reference_young_and_wrong_status(self):
        index_raw = json.loads(self.store.read_bytes(ASSETS, self.index))
        index_raw["files"][0]["processing_roots"].append(self.pdf)
        self.store.put(self.index, index_raw)
        with self.assertRaisesRegex(ValueError, "live index"):
            processing.retire_processing_roots(
                self.store, self.retire_options, s3=self.store,
                checkpoint_store=FakeCheckpoints(self.store), now=NOW)
        self.store.put(self.index, self.payload)
        self.record(self.pdf, "processing", resources=[
            {"bucket": processing.lifecycle.READER_ASSETS_BUCKET,
             "root": "objects/aa/" + "a" * 64 + "/" + "b" * 16}],
            created_at=(NOW - timedelta(hours=12)).isoformat())
        with self.assertRaisesRegex(ValueError, "retention has not elapsed"):
            processing.retire_processing_roots(
                self.store, self.retire_options, s3=self.store,
                checkpoint_store=FakeCheckpoints(self.store), now=NOW)
        self.record(self.released, "released", "1" * 32)
        options = dict(self.retire_options)
        options["retire_records"] = sorted([self.ccrd, self.released])
        with self.assertRaisesRegex(ValueError, "not an orphan candidate"):
            processing.retire_processing_roots(
                self.store, options, s3=self.store,
                checkpoint_store=FakeCheckpoints(self.store), now=NOW)

    def test_retire_cas_outcomes_and_options_validation(self):
        conditional = ConditionalStore(self.store, mode="conflict")
        report = processing.retire_processing_roots(
            self.store, self.retire_options, apply=True, s3=self.store,
            conditional_store=conditional, checkpoint_store=FakeCheckpoints(self.store), now=NOW)
        self.assertFalse(report["applied"])
        self.assertEqual(report["outcome"], "conflict")
        self.assertEqual(report["cas_error"], "RuntimeError")
        for options in (
                {**self.retire_options, "extra": 1},
                {**self.retire_options, "expected_retirement_sha256": "0" * 64},
                {**self.retire_options, "retire_records": list(reversed(self.targets))},
                {**self.retire_options, "retire_records": ["reader-index/processing/Bad.json"]},
        ):
            with self.subTest(options=options), self.assertRaises(ValueError):
                processing.retire_processing_roots(
                    self.store, options, s3=self.store,
                    conditional_store=ConditionalStore(self.store),
                    checkpoint_store=FakeCheckpoints(self.store), now=NOW)

    def test_gc_graph_accepts_new_processing_paths_and_blocks_retired_live_ref(self):
        for path in (self.released, self.ccrd, self.pdf):
            self.assertRegex(path, retirement.RETIRED_PATH)
        processing.retire_processing_roots(
            self.store, self.retire_options, s3=self.store,
            conditional_store=ConditionalStore(self.store),
            checkpoint_store=FakeCheckpoints(self.store), now=NOW)
        store = MemoryStore()
        store.put(self.pdf, {
            "version": 1, "kind": "reader-processing-roots", "status": "processing",
            "resources": [{"bucket": processing.lifecycle.READER_ASSETS_BUCKET,
                           "root": "objects/aa/" + "a" * 64 + "/" + "b" * 16}],
        })
        store.put("chapters/ebook/epub/index.json", {
            "files": [{"key": "a", "processing_roots": [self.pdf]}]})
        store.put(retirement.STATE, {
            "version": 1, "kind": "reader-v3-retirement", "resources": [],
            "retired_paths": [self.pdf], "replacement_acks": ACKED})
        report = graph.ReferenceGraph(store).build()
        self.assertTrue(report["blockers"])
        self.assertTrue(any("retired processing root remains referenced" in item
                            for item in report["blockers"]))


if __name__ == "__main__":
    unittest.main()
