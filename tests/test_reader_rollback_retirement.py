import copy
from datetime import datetime, timezone
import gzip
import hashlib
import json
import unittest

from scripts import publish_reader_v3 as publication
from scripts import reader_gc_graph as graph
from scripts import reader_v3_retirement as retirement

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
        return sorted(path for (b, path) in self.objects
                      if b == bucket and any(path.startswith(prefix) for prefix in prefixes))

    def assert_serialized_writer(self, protocol):
        if not self.writer:
            raise ValueError("writer window missing")


class ConditionalStore:
    def __init__(self, primary, mode="success"):
        self.primary = primary
        self.mode = mode
        self.put_attempted = False
        self.cas_attempts = 0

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
        self.cas_attempts += 1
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


class RollbackRetirementTests(unittest.TestCase):
    def setUp(self):
        self.store = MemoryStore()
        self.current_gen, self.current_ref = self.catalog("current", "c" * 64)
        self.old_gen, self.old_ref = self.catalog("old", "b" * 64)
        self.original_gen = "a" * 64
        self.replacement_gen, self.replacement_ref, self.replacement_path = self.history_catalog()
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
        self.old_promotion = f"reader-index/v3/promotions/{self.old_gen}.json"
        self.store.put(self.old_promotion, {
            "version": 1, "kind": "reader-reading-promotion",
            "generation": self.old_gen, "resources": [self.old_ref],
            "acks": ACKED, "retention_days": 30,
            "created_at": "2026-11-01T00:00:00+00:00",
        })
        self.state = {
            "version": 1, "kind": "reader-v3-retirement",
            "resources": [self.old_ref, self.replacement_ref],
            "retired_paths": [
                f"reader-index/v3/promotions/{self.original_gen}.json",
                f"reader-index/v3/generations/{self.original_gen}/catalog.json",
            ],
            "rollback_replacements": {self.original_gen: self.replacement_ref},
            "replacement_generation": self.old_gen,
            "replacement_acks": ACKED,
            "retired_inputs": {"keep": {"bytes": 42}},
            "unknown_metadata": {"preserve": [1, 2]},
        }
        self.state_raw = self.store.put(retirement.STATE, self.state)
        self.options = {
            "expected_generation": self.current_gen,
            "expected_retirement_sha256": hashlib.sha256(self.state_raw).hexdigest(),
            "retire_roots": sorted([self.old_ref["path"], self.replacement_path]),
        }

    def catalog(self, label, sidecar_seed):
        sidecar_raw = gzip.compress(publication.encode({"v": 1, "f": {f"{label}.pdf": {"p": "x"}}}), mtime=0)
        sidecar_sha = hashlib.sha256(sidecar_raw).hexdigest()
        sidecar_path = f"reader-index/snapshots/{sidecar_sha}/reader_assets.json.gz"
        self.store.put(sidecar_path, sidecar_raw)
        sidecar_ref = publication.metadata(ASSETS, sidecar_path, sidecar_raw)
        body = {
            "version": 3, "kind": "reader-reading-catalog", "files": {},
            "base_sidecar": sidecar_ref,
        }
        generation = publication.text.digest(body)
        value = {**body, "generation": generation}
        publication.validate_catalog(value)
        path = f"reader-index/v3/generations/{generation}/catalog.json"
        raw = self.store.put(path, value)
        return generation, publication.metadata(ASSETS, path, raw)

    def history_catalog(self):
        sidecar_raw = gzip.compress(publication.encode({"v": 1, "f": {}}), mtime=0)
        sidecar_sha = hashlib.sha256(sidecar_raw).hexdigest()
        sidecar_path = f"reader-index/snapshots/{sidecar_sha}/reader_assets.json.gz"
        self.store.put(sidecar_path, sidecar_raw)
        sidecar_ref = publication.metadata(ASSETS, sidecar_path, sidecar_raw)
        body = {
            "version": 3, "kind": "reader-reading-catalog", "files": {},
            "base_sidecar": sidecar_ref, "rollback_target": self.original_gen,
        }
        generation = publication.text.digest(body)
        value = {**body, "generation": generation}
        publication.validate_catalog(value)
        path = (f"reader-index/v3/history-replacements/derived-pdf/"
                f"{self.original_gen}/{generation}/catalog.json")
        raw = self.store.put(path, value)
        return generation, publication.metadata(ASSETS, path, raw), path

    def test_dry_run_reports_exact_removal_without_writes(self):
        before = copy.deepcopy(self.store.objects)
        report = retirement.retire_rollback_roots(self.store, self.options, now=NOW)
        self.assertFalse(report["applied"])
        self.assertEqual(report["outcome"], "planned")
        self.assertEqual(report["resources_remaining"], 0)
        self.assertEqual(report["aliases_remaining"], 0)
        self.assertEqual(report["removed_alias_generations"], [self.original_gen])
        self.assertIn(self.old_ref["path"], report["added_retired_paths"])
        self.assertIn(self.old_promotion, report["added_retired_paths"])
        self.assertIn(self.replacement_path, report["added_retired_paths"])
        self.assertEqual(self.store.objects, before)
        self.assertEqual(self.store.writes, [])

    def test_apply_removes_only_frozen_pins_and_preserves_other_metadata(self):
        before = copy.deepcopy(self.store.objects)
        conditional = ConditionalStore(self.store)
        report = retirement.retire_rollback_roots(
            self.store, self.options, apply=True, conditional_store=conditional, now=NOW)
        self.assertTrue(report["applied"])
        self.assertEqual(report["outcome"], "applied")
        self.assertFalse(report["objects_deleted"])
        self.assertFalse(report["deletion_authorized"])
        self.assertTrue(report["ordinary_gc_required"])
        after = json.loads(self.store.read_bytes(ASSETS, retirement.STATE))
        self.assertEqual(after["resources"], [])
        self.assertEqual(after["rollback_replacements"], {})
        self.assertEqual(after["replacement_generation"], self.current_gen)
        self.assertEqual(after["replacement_acks"], ACKED)
        self.assertEqual(after["retired_inputs"], self.state["retired_inputs"])
        self.assertEqual(after["unknown_metadata"], self.state["unknown_metadata"])
        self.assertIn(self.old_ref["path"], after["retired_paths"])
        self.assertIn(self.old_promotion, after["retired_paths"])
        self.assertIn(self.replacement_path, after["retired_paths"])
        for path in after["retired_paths"]:
            self.assertRegex(path, retirement.RETIRED_PATH)
        for key, raw in before.items():
            if key != (ASSETS, retirement.STATE):
                self.assertEqual(self.store.objects[key], raw)
        self.assertEqual(self.store.writes, [(ASSETS, retirement.STATE)])

    def test_lost_response_is_read_back_as_applied_without_retry(self):
        conditional = ConditionalStore(self.store, mode="lost-response")
        report = retirement.retire_rollback_roots(
            self.store, self.options, apply=True, conditional_store=conditional, now=NOW)
        self.assertTrue(report["applied"])
        self.assertEqual(report["outcome"], "applied")
        self.assertEqual(report["cas_error"], "OSError")
        self.assertEqual(conditional.cas_attempts, 1)

    def test_unknown_and_conflict_outcomes_are_not_claimed_applied(self):
        for mode, expected in (("unknown", "unknown"), ("conflict", "conflict"), ("unreadable", "unknown")):
            with self.subTest(mode=mode):
                self.setUp()
                conditional = ConditionalStore(self.store, mode=mode)
                report = retirement.retire_rollback_roots(
                    self.store, self.options, apply=True, conditional_store=conditional, now=NOW)
                self.assertFalse(report["applied"])
                self.assertEqual(report["outcome"], expected)
                self.assertEqual(conditional.cas_attempts, 1)

    def test_validation_rejects_baseline_generation_ack_identity_and_current_roots(self):
        cases = []
        wrong = copy.deepcopy(self.options); wrong["expected_retirement_sha256"] = "0" * 64
        cases.append((wrong, "baseline"))
        wrong = copy.deepcopy(self.options); wrong["retire_roots"] = [self.replacement_path, self.old_ref["path"]]
        cases.append((wrong, "sorted"))
        wrong = copy.deepcopy(self.options); wrong["retire_roots"] = [self.old_ref["path"], self.old_ref["path"]]
        cases.append((wrong, "sorted"))
        wrong = copy.deepcopy(self.options); wrong["expected_generation"] = "0" * 64
        cases.append((wrong, "current Reader generation"))
        for options, message in cases:
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                retirement.retire_rollback_roots(self.store, options, now=NOW)

        promotion_path = f"reader-index/v3/promotions/{self.current_gen}.json"
        original = self.store.read_bytes(ASSETS, promotion_path)
        promotion = json.loads(original); promotion["acks"]["pages"] = False
        self.store.put(promotion_path, promotion)
        with self.assertRaisesRegex(ValueError, "dual ACK promotion"):
            retirement.retire_rollback_roots(self.store, self.options, now=NOW)
        self.store.put(promotion_path, original)

        wrong = copy.deepcopy(self.options)
        wrong["retire_roots"] = sorted([self.current_ref["path"], self.replacement_path])
        with self.assertRaisesRegex(ValueError, "current generation"):
            retirement.retire_rollback_roots(self.store, wrong, now=NOW)

        raw = bytearray(self.store.read_bytes(ASSETS, self.old_ref["path"]))
        raw[-1] = ord(" ") if raw[-1] != ord(" ") else ord("\n")
        self.store.objects[ASSETS, self.old_ref["path"]] = bytes(raw)
        with self.assertRaises(ValueError):
            retirement.retire_rollback_roots(self.store, self.options, now=NOW)

    def test_retention_alias_conflict_and_writer_window_are_enforced(self):
        promotion_path = self.old_promotion
        original = self.store.read_bytes(ASSETS, promotion_path)
        promotion = json.loads(original)
        promotion["created_at"] = "2026-12-20T12:00:00+00:00"
        self.store.put(promotion_path, promotion)
        with self.assertRaisesRegex(ValueError, "retention"):
            retirement.retire_rollback_roots(self.store, self.options, now=NOW)
        self.store.put(promotion_path, original)

        state = copy.deepcopy(self.state)
        state["rollback_replacements"][self.original_gen] = {
            **self.replacement_ref, "sha256": "f" * 64}
        raw = self.store.put(retirement.STATE, state)
        options = {**self.options, "expected_retirement_sha256": hashlib.sha256(raw).hexdigest()}
        with self.assertRaisesRegex(ValueError, "alias conflicts"):
            retirement.retire_rollback_roots(self.store, options, now=NOW)

        self.store.put(retirement.STATE, self.state)
        self.store.writer = False
        with self.assertRaisesRegex(ValueError, "writer window"):
            retirement.retire_rollback_roots(
                self.store, self.options, apply=True, conditional_store=ConditionalStore(self.store), now=NOW)

    def test_graph_accepts_retired_history_root_and_releases_its_base_sidecar(self):
        from tests.test_reader_gc_graph import MemoryStore as GraphStore
        store = GraphStore()
        old_media = "pages/image/png/" + "b" * 64 + "/document.webp"
        sidecar_raw = gzip.compress(publication.encode({"v": 1, "f": {
            "old.pdf": {"p": old_media, "b": ASSETS}}}), mtime=0)
        sidecar_sha = hashlib.sha256(sidecar_raw).hexdigest()
        sidecar_path = f"reader-index/snapshots/{sidecar_sha}/reader_assets.json.gz"
        store.objects[ASSETS][sidecar_path] = sidecar_raw
        sidecar_ref = publication.metadata(ASSETS, sidecar_path, sidecar_raw)
        body = {"version": 3, "kind": "reader-reading-catalog", "files": {},
                "base_sidecar": sidecar_ref, "rollback_target": "a" * 64}
        generation = publication.text.digest(body)
        catalog = {**body, "generation": generation}
        publication.validate_catalog(catalog)
        history_path = (f"reader-index/v3/history-replacements/derived-pdf/"
                        f"{'a' * 64}/{generation}/catalog.json")
        catalog_raw = publication.encode(catalog)
        store.put(ASSETS, history_path, catalog_raw)
        ref = publication.metadata(ASSETS, history_path, catalog_raw)
        store.put(ASSETS, old_media, b"webp")
        state = {
            "version": 1, "kind": "reader-v3-retirement",
            "resources": [ref], "retired_paths": [], "rollback_replacements": {},
            "replacement_generation": generation, "replacement_acks": ACKED,
        }
        store.put(ASSETS, retirement.STATE, state)
        before = graph.ReferenceGraph(store).build()
        self.assertTrue(before["graph_complete"], before["blockers"])
        self.assertNotIn(history_path, before["buckets"][ASSETS]["candidates"])
        self.assertNotIn(sidecar_path, before["buckets"][ASSETS]["candidates"])
        self.assertNotIn(old_media, before["buckets"][ASSETS]["candidates"])
        state["resources"] = []
        state["retired_paths"] = [history_path]
        store.put(ASSETS, retirement.STATE, state)
        after = graph.ReferenceGraph(store).build()
        self.assertTrue(after["graph_complete"], after["blockers"])
        self.assertIn(history_path, after["buckets"][ASSETS]["candidates"])
        self.assertIn(sidecar_path, after["buckets"][ASSETS]["candidates"])
        self.assertIn(old_media, after["buckets"][ASSETS]["candidates"])

    def _image_archive(self, key=None, *, legacy_state="legacy-observed", permit_seal=None,
                       with_archive=True, with_legacy=True, with_permit=True, claims=False,
                       retained_ref=False):
        from scripts import reader_image_history as image_history
        from scripts import reader_image_history_publish as image_publish
        from scripts import reader_image_history_publish_journal as legacy_journal
        key = key or "e" * 64
        path = f"reader-index/gc/image-history-catalog-parents/v2/{key}.json.gz"
        if with_archive:
            self.store.put(path, b"archive-transaction-input")
        seal = "1" * 64
        if with_legacy:
            tags = {"legacy-observed": ('"' + "2" * 64 + '"', '"' + "3" * 64 + '"'),
                    "sidecar-permitted": ('"' + "2" * 64 + '"', None),
                    "catalog-permitted": (None, None)}[legacy_state]
            record = image_publish.Record(seal, legacy_state, *tags)
            raw = legacy_journal._encode(key, record)
            self.store.put(f"reader-index/gc/image-history-legacy/v1/{key}.json", raw)
        if with_permit:
            permit_key = "f" * 64
            pointer = {"version": 1, "kind": "reader-reading-pointer",
                       "generation": self.current_gen, "resources": [self.current_ref]}
            permit = {"version": 1, "kind": "reader-image-v3-permit",
                      "parent_sha256": permit_key, "pointer": pointer,
                      "canonical_sha256": "4" * 64,
                      "legacy_seal": permit_seal or seal}
            self.store.put(f"reader-index/gc/image-history-v3/v1/{permit_key}.json",
                           image_history._encode(permit))
        if claims:
            self.store.put("reader-index/gc/image-history-claims/v1/claim.json", b"{}")
        if retained_ref:
            self.store.put("reader-index/retained-test.json", {"resources": [{"path": path}]})
        options = {
            "expected_generation": self.current_gen,
            "expected_retirement_sha256": hashlib.sha256(
                self.store.read_bytes(ASSETS, retirement.STATE)).hexdigest(),
            "archive_paths": [path],
        }
        return path, options

    def test_image_archive_retirement_preview_writes_nothing(self):
        path, options = self._image_archive()
        before = copy.deepcopy(self.store.objects)
        report = retirement.retire_image_history_archives(self.store, options, now=NOW)
        self.assertFalse(report["applied"])
        self.assertEqual(report["outcome"], "planned")
        self.assertEqual(report["selected_archive_paths"], [path])
        self.assertFalse(report["objects_deleted"])
        self.assertFalse(report["deletion_authorized"])
        self.assertTrue(report["ordinary_gc_required"])
        self.assertEqual(self.store.objects, before)
        self.assertEqual(self.store.writes, [])

    def test_image_archive_retirement_apply_and_gc_candidate(self):
        path, options = self._image_archive()
        before = copy.deepcopy(self.store.objects)
        report = retirement.retire_image_history_archives(
            self.store, options, apply=True, conditional_store=ConditionalStore(self.store), now=NOW)
        self.assertTrue(report["applied"])
        self.assertEqual(report["outcome"], "applied")
        self.assertFalse(report["objects_deleted"])
        after = json.loads(self.store.read_bytes(ASSETS, retirement.STATE))
        self.assertIn(path, after["retired_paths"])
        self.assertEqual(after["unknown_metadata"], self.state["unknown_metadata"])
        self.assertEqual(after["retired_inputs"], self.state["retired_inputs"])
        for key, raw in before.items():
            if key != (ASSETS, retirement.STATE):
                self.assertEqual(self.store.objects[key], raw)
        self.assertEqual(self.store.writes, [(ASSETS, retirement.STATE)])
        graph_view = graph.ReferenceGraph(self.store)
        graph_view.merge_retirement(after)
        self.assertIn((ASSETS, path), graph_view.retired_roots)
        self.assertNotIn("invalid retired root path", graph_view.blockers)

    def test_image_archive_retirement_requires_final_journal_and_permit(self):
        _, options = self._image_archive(legacy_state="sidecar-permitted")
        with self.assertRaisesRegex(ValueError, "not final"):
            retirement.retire_image_history_archives(self.store, options, now=NOW)
        self.setUp()
        _, options = self._image_archive(permit_seal="9" * 64)
        with self.assertRaisesRegex(ValueError, "unique final v3 permit"):
            retirement.retire_image_history_archives(self.store, options, now=NOW)
        self.setUp()
        _, options = self._image_archive(with_legacy=False)
        with self.assertRaisesRegex(ValueError, "legacy journal"):
            retirement.retire_image_history_archives(self.store, options, now=NOW)

    def test_image_archive_retirement_rejects_missing_archive_claims_and_roots(self):
        path, options = self._image_archive(with_archive=False)
        with self.assertRaisesRegex(ValueError, "missing"):
            retirement.retire_image_history_archives(self.store, options, now=NOW)
        self.setUp()
        path, options = self._image_archive(claims=True)
        with self.assertRaisesRegex(ValueError, "claims remain"):
            retirement.retire_image_history_archives(self.store, options, now=NOW)
        self.setUp()
        path, options = self._image_archive(retained_ref=True)
        with self.assertRaisesRegex(ValueError, "remains referenced"):
            retirement.retire_image_history_archives(self.store, options, now=NOW)

    def test_image_archive_retirement_rejects_baseline_and_generation_drift(self):
        path, options = self._image_archive()
        wrong = copy.deepcopy(options)
        wrong["expected_retirement_sha256"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "baseline"):
            retirement.retire_image_history_archives(self.store, wrong, now=NOW)
        wrong = copy.deepcopy(options)
        wrong["expected_generation"] = "a" * 64
        with self.assertRaisesRegex(ValueError, "generation changed"):
            retirement.retire_image_history_archives(self.store, wrong, now=NOW)
        wrong = copy.deepcopy(options)
        wrong["archive_paths"] = ["reader-index/gc/image-history-catalog-parents/v2/short.json.gz"]
        with self.assertRaisesRegex(ValueError, "archive_paths"):
            retirement.retire_image_history_archives(self.store, wrong, now=NOW)


if __name__ == "__main__":
    unittest.main()
