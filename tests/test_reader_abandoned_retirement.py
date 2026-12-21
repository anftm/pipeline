import copy
from datetime import datetime, timezone
import gzip
import hashlib
import json
import unittest

from scripts import publish_reader_v3 as publication
from scripts import reader_gc_graph as graph
from scripts import reader_v3_retirement as retirement
from tests.test_reader_rollback_retirement import ConditionalStore

ASSETS = publication.ASSETS
ACKED = {"hf": True, "pages": True}
NOW = datetime(2026, 12, 20, 18, 0, tzinfo=timezone.utc)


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

    def list_files(self, bucket, prefixes):
        return {path for current, path in self.objects
                if current == bucket and path.startswith(prefixes)}

    def assert_serialized_writer(self, protocol):
        if not self.writer:
            raise ValueError("writer window missing")


class AbandonedRetirementTests(unittest.TestCase):
    def setUp(self):
        self.store = MemoryStore()
        self.current_gen, self.current_ref = self.catalog("current", {"current.pdf": {"p": "x"}})
        self.old_gen, self.old_ref = self.catalog("old", {"old.pdf": {"p": "x"}})
        self.replacement_gen, self.replacement_ref = self.catalog("replacement", {"keep.pdf": {"p": "x"}})
        self.original_gen = "a" * 64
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
        self.current_promotion = self.promotion(
            self.current_gen, self.current_ref, ACKED, receipts=receipts)
        self.store.put(self.current_promotion["promotion_path"], self.current_promotion["record"])
        self.old_promotion_path = f"reader-index/v3/promotions/{self.old_gen}.json"
        self.old_promotion = self.promotion(self.old_gen, self.old_ref, {"hf": False, "pages": False})
        self.store.put(self.old_promotion_path, self.old_promotion["record"])
        self.state = {
            "version": 1, "kind": "reader-v3-retirement",
            "resources": [self.replacement_ref],
            "retired_paths": [
                f"reader-index/v3/promotions/{self.original_gen}.json",
                f"reader-index/v3/generations/{self.original_gen}/catalog.json",
            ],
            "rollback_replacements": {self.original_gen: self.replacement_ref},
            "replacement_generation": self.current_gen,
            "replacement_acks": ACKED,
            "retired_inputs": {"keep": {"bytes": 42}},
            "unknown_metadata": {"preserve": [1, 2]},
        }
        self.state_raw = self.store.put(retirement.STATE, self.state)
        self.options = {
            "expected_generation": self.current_gen,
            "expected_retirement_sha256": hashlib.sha256(self.state_raw).hexdigest(),
            "retire_generations": [self.old_gen],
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

    def promotion(self, generation, ref, acks, *, created_at="2026-11-01T00:00:00+00:00",
                  retention_days=30, receipts=None):
        path = f"reader-index/v3/promotions/{generation}.json"
        record = {
            "version": 1, "kind": "reader-reading-promotion", "generation": generation,
            "resources": [ref], "acks": copy.deepcopy(acks),
            "retention_days": retention_days, "created_at": created_at,
        }
        if receipts is not None:
            record["receipts"] = receipts
        self.store.put(path, record)
        return {"promotion_path": path, "record": record}

    def test_dry_run_reports_exact_release_without_writes(self):
        before = copy.deepcopy(self.store.objects)
        report = retirement.retire_abandoned_generations(self.store, self.options, now=NOW)
        self.assertFalse(report["applied"])
        self.assertEqual(report["outcome"], "planned")
        self.assertEqual(report["retired_generations"], [self.old_gen])
        self.assertEqual(report["selected_roots"], [self.old_ref])
        self.assertEqual(report["added_retired_paths"], sorted([
            self.old_ref["path"], f"reader-index/v3/promotions/{self.old_gen}.json"]))
        self.assertEqual(report["resources_remaining"], 1)
        self.assertEqual(report["aliases_remaining"], 1)
        self.assertEqual(report["replacement_generation"], self.current_gen)
        self.assertEqual(self.store.objects, before)
        self.assertEqual(self.store.writes, [])

    def test_apply_only_updates_journal_and_preserves_other_metadata_and_objects(self):
        before = copy.deepcopy(self.store.objects)
        conditional = ConditionalStore(self.store)
        report = retirement.retire_abandoned_generations(
            self.store, self.options, apply=True, conditional_store=conditional, now=NOW)
        self.assertTrue(report["applied"])
        self.assertEqual(report["outcome"], "applied")
        self.assertFalse(report["objects_deleted"])
        self.assertFalse(report["deletion_authorized"])
        self.assertTrue(report["ordinary_gc_required"])
        after = json.loads(self.store.read_bytes(ASSETS, retirement.STATE))
        self.assertEqual(after["retired_paths"], sorted(self.state["retired_paths"] + [
            f"reader-index/v3/promotions/{self.old_gen}.json",
            f"reader-index/v3/generations/{self.old_gen}/catalog.json"]))
        for key in ("resources", "rollback_replacements", "retired_inputs", "unknown_metadata"):
            self.assertEqual(after[key], self.state[key])
        self.assertEqual(after["replacement_generation"], self.current_gen)
        self.assertEqual(after["replacement_acks"], ACKED)
        for path in after["retired_paths"]:
            self.assertRegex(path, retirement.RETIRED_PATH)
        for key, raw in before.items():
            if key != (ASSETS, retirement.STATE):
                self.assertEqual(self.store.objects[key], raw)
        self.assertEqual(self.store.writes, [(ASSETS, retirement.STATE)])

    def test_lost_response_and_cas_failures_are_not_retried_or_overclaimed(self):
        conditional = ConditionalStore(self.store, mode="lost-response")
        report = retirement.retire_abandoned_generations(
            self.store, self.options, apply=True, conditional_store=conditional, now=NOW)
        self.assertTrue(report["applied"])
        self.assertEqual(report["outcome"], "applied")
        self.assertEqual(report["cas_error"], "OSError")
        self.assertEqual(conditional.cas_attempts, 1)
        for mode, expected in (("unknown", "unknown"), ("conflict", "conflict"), ("unreadable", "unknown")):
            with self.subTest(mode=mode):
                self.setUp()
                conditional = ConditionalStore(self.store, mode=mode)
                report = retirement.retire_abandoned_generations(
                    self.store, self.options, apply=True, conditional_store=conditional, now=NOW)
                self.assertFalse(report["applied"])
                self.assertEqual(report["outcome"], expected)
                self.assertEqual(conditional.cas_attempts, 1)

    def test_validation_blocks_current_acknowledged_retention_and_malformed_records(self):
        bad = copy.deepcopy(self.options); bad["expected_retirement_sha256"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "baseline"):
            retirement.retire_abandoned_generations(self.store, bad, now=NOW)
        for gens in ([], [self.old_gen, self.old_gen], [self.old_gen, self.current_gen]):
            options = {**self.options, "retire_generations": gens}
            with self.subTest(generations=gens), self.assertRaises(ValueError):
                retirement.retire_abandoned_generations(self.store, options, now=NOW)
        current = {**self.options, "retire_generations": [self.current_gen]}
        with self.assertRaisesRegex(ValueError, "current generation"):
            retirement.retire_abandoned_generations(self.store, current, now=NOW)

        original = self.store.read_bytes(ASSETS, self.old_promotion_path)
        cases = [
            ({"acks": ACKED}, "dual acknowledgments"),
            ({"created_at": "2026-12-20T12:00:00+00:00"}, "retention"),
            ({"created_at": "2026-12-20T19:00:00+00:00"}, "timestamp"),
            ({"created_at": "2026-11-01T00:00:00"}, "timestamp"),
            ({"retention_days": -1}, "retention"),
            ({"version": 2}, "promotion"),
            ({"resources": []}, "catalog pin"),
        ]
        for change, message in cases:
            with self.subTest(change=change):
                record = copy.deepcopy(self.old_promotion["record"])
                record.update(change)
                self.store.put(self.old_promotion_path, record)
                with self.assertRaisesRegex(ValueError, message):
                    retirement.retire_abandoned_generations(self.store, self.options, now=NOW)
        self.store.put(self.old_promotion_path, original)

        self.store.writer = False
        with self.assertRaisesRegex(ValueError, "writer window"):
            retirement.retire_abandoned_generations(
                self.store, self.options, apply=True,
                conditional_store=ConditionalStore(self.store), now=NOW)

    def test_pins_aliases_and_other_retained_roots_block_release(self):
        state = copy.deepcopy(self.state)
        state["resources"].append(self.old_ref)
        raw = self.store.put(retirement.STATE, state)
        options = {**self.options, "expected_retirement_sha256": hashlib.sha256(raw).hexdigest()}
        with self.assertRaisesRegex(ValueError, "pinned by retirement state"):
            retirement.retire_abandoned_generations(self.store, options, now=NOW)

        state = copy.deepcopy(self.state)
        state["rollback_replacements"][self.old_gen] = self.replacement_ref
        raw = self.store.put(retirement.STATE, state)
        options = {**self.options, "expected_retirement_sha256": hashlib.sha256(raw).hexdigest()}
        with self.assertRaisesRegex(ValueError, "rollback alias"):
            retirement.retire_abandoned_generations(self.store, options, now=NOW)

        self.store.put(retirement.STATE, self.state)
        candidate = f"reader-index/v3/candidates/{'b' * 64}.json"
        self.store.put(candidate, {"resources": [self.old_ref]})
        with self.assertRaisesRegex(ValueError, "retained root"):
            retirement.retire_abandoned_generations(self.store, self.options, now=NOW)
        self.store.objects.pop((ASSETS, candidate))

        history = (f"reader-index/v3/history-replacements/derived-pdf/"
                   f"{self.original_gen}/{'e' * 64}/catalog.json")
        self.store.put(history, {"rollback_target": self.old_gen})
        with self.assertRaisesRegex(ValueError, "retained root"):
            retirement.retire_abandoned_generations(self.store, self.options, now=NOW)

    def test_retired_generation_releases_its_sidecar_and_content_in_graph(self):
        from tests.test_reader_gc_graph import MemoryStore as GraphStore
        store = GraphStore()
        old_media = "pages/image/png/" + "d" * 64 + "/document.webp"
        sidecar_raw = gzip.compress(publication.encode({"v": 1, "f": {
            "old.pdf": {"p": old_media, "b": ASSETS}}}), mtime=0)
        sidecar_sha = hashlib.sha256(sidecar_raw).hexdigest()
        sidecar_path = f"reader-index/snapshots/{sidecar_sha}/reader_assets.json.gz"
        store.objects[ASSETS][sidecar_path] = sidecar_raw
        sidecar_ref = publication.metadata(ASSETS, sidecar_path, sidecar_raw)
        body = {"version": 3, "kind": "reader-reading-catalog", "files": {},
                "base_sidecar": sidecar_ref}
        generation = publication.text.digest(body)
        catalog = {**body, "generation": generation}
        publication.validate_catalog(catalog)
        catalog_path = f"reader-index/v3/generations/{generation}/catalog.json"
        store.put(ASSETS, catalog_path, publication.encode(catalog))
        catalog_ref = publication.metadata(ASSETS, catalog_path, publication.encode(catalog))
        promotion_path = f"reader-index/v3/promotions/{generation}.json"
        store.put(ASSETS, promotion_path, publication.encode({
            "version": 1, "kind": "reader-reading-promotion", "generation": generation,
            "resources": [catalog_ref], "acks": {"hf": False, "pages": False},
            "retention_days": 30, "created_at": "2026-11-01T00:00:00+00:00"}))
        store.put(ASSETS, old_media, b"webp")
        state = {
            "version": 1, "kind": "reader-v3-retirement",
            "resources": [], "retired_paths": [], "rollback_replacements": {},
            "replacement_generation": generation, "replacement_acks": ACKED,
        }
        store.put(ASSETS, retirement.STATE, state)
        before = graph.ReferenceGraph(store).build()
        self.assertTrue(before["graph_complete"], before["blockers"])
        self.assertNotIn(catalog_path, before["buckets"][ASSETS]["candidates"])
        self.assertNotIn(sidecar_path, before["buckets"][ASSETS]["candidates"])
        self.assertNotIn(old_media, before["buckets"][ASSETS]["candidates"])
        state["retired_paths"] = sorted([catalog_path, promotion_path])
        store.put(ASSETS, retirement.STATE, state)
        after = graph.ReferenceGraph(store).build()
        self.assertTrue(after["graph_complete"], after["blockers"])
        for path in (catalog_path, promotion_path, sidecar_path, old_media):
            self.assertIn(path, after["buckets"][ASSETS]["candidates"])


if __name__ == "__main__":
    unittest.main()
