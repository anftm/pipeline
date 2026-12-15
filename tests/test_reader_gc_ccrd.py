"""CCRD OCR retirement tier: exact closures, retention frontier, blockers."""
from contextlib import nullcontext, redirect_stderr, redirect_stdout
import hashlib
import io
import json
import unittest
from unittest.mock import patch

from scripts import ccrd_lifecycle as lifecycle, reader_gc_ccrd as gc


BUCKET = lifecycle.BUCKET
ASSETS = lifecycle.BUCKETS[0]


class Store:
    def __init__(self):
        self.objects = {}
        self.deleted = []

    def put(self, path, value):
        raw = value if isinstance(value, bytes) else json.dumps(
            value, ensure_ascii=False, sort_keys=True).encode() + b"\n"
        self.objects[path] = raw
        return raw

    def ref(self, path, role="runtime"):
        raw = self.objects[path]
        return {"bucket": BUCKET, "path": path, "sha256": hashlib.sha256(raw).hexdigest(),
                "bytes": len(raw), "role": role}

    def read_bytes(self, bucket, path):
        if bucket != BUCKET or path not in self.objects:
            raise FileNotFoundError(path)
        return self.objects[path]

    def list_files(self, bucket, prefixes):
        if bucket != BUCKET:
            raise FileNotFoundError(bucket)
        return {path for path in self.objects if path.startswith(tuple(prefixes))}

    def stat(self, bucket, path):
        if bucket != BUCKET or path not in self.objects:
            raise FileNotFoundError(path)
        return len(self.objects[path])

    def put_json(self, bucket, path, value):
        if bucket != BUCKET:
            raise ValueError(bucket)
        self.put(path, value)

    def delete(self, bucket, paths):
        if bucket != BUCKET:
            raise ValueError(bucket)
        for path in paths:
            self.objects.pop(path, None)
        self.deleted.extend(paths)


class Live:
    def __init__(self, generation, sources=None):
        self.generation = generation
        self.sources = sources or ["CCRD", "CW"]

    def get(self, url, **kwargs):
        return Response(self.generation, self.sources)


class Response:
    def __init__(self, generation, sources):
        self.generation = generation
        self.sources = sources

    def raise_for_status(self):
        return None

    def json(self):
        return {"ready": True, "ocr_release": self.generation,
                "loaded_sources": self.sources}


def build_store(*, generations=4, open_upload=False, branch=False):
    store = Store()
    releases = []
    for index in range(generations):
        suffix = f"{index + 1:064x}"
        book = f"{index + 11:064x}"
        export_gen = f"{index + 21:064x}"
        text_path = f"text/objects/{suffix[:2]}/{suffix}.txt"
        store.put(text_path, f"text {index}".encode())
        text_ref = store.ref(text_path)
        reader_ref = {"bucket": ASSETS, "path": f"objects/{suffix[:2]}/reader/page.png",
                      "sha256": "a" * 64, "bytes": 10, "role": "runtime"}
        export = {"version": 1, "kind": "ccrd-ocr-text-export", "complete": True,
                  "book_id": book, "generation": export_gen, "page_count": 1, "pages": [{}],
                  "text": text_ref, "retained_reader_resources": [reader_ref]}
        export_path = f"text/exports/{book}/{export_gen}/manifest.json"
        store.put(export_path, export)
        export_ref = store.ref(export_path, "provenance")
        identity = {"version": 1, "kind": "ccrd-ocr-search-release",
                    "base_metadata_sha256": "b" * 64, "builder_sha256": "c" * 64,
                    "tokenizer_version": lifecycle.TOKENIZER, "exports": [export_ref]}
        generation = lifecycle.digest(lifecycle.canonical(identity))
        database_path = f"indexes/ocr/{generation}/OCR.sqlite3"
        store.put(database_path, f"db {index}".encode())
        manifest = {**identity, "generation": generation, "documents": 1,
                    "database": store.ref(database_path)}
        release_path = f"releases/ocr-{generation}/manifest.json"
        store.put(release_path, manifest)
        release_ref = store.ref(release_path)
        releases.append({"generation": generation, "release": release_ref, "manifest": manifest,
                         "export": export_ref, "text": text_ref, "database": store.ref(database_path),
                         "paths": [release_path, export_path, text_path, database_path]})
    for index, item in enumerate(releases):
        parent = releases[index - 1]["generation"] if index else None
        resource_set = [item["release"], item["database"], item["export"], item["text"]]
        store.put(f"control/intents/{item['generation']}.json", {
            "version": 1, "kind": "ccrd-ocr-intent", "generation": item["generation"],
            "status": "committed", "expected_parent": parent, "resources": resource_set})
        if item["generation"] != releases[-1]["generation"]:
            store.put(f"control/retained/{item['generation']}.json", {
                "version": 1, "kind": "ccrd-ocr-retention", "resources": [item["release"]]})
    current = releases[-1]
    store.put(gc.CURRENT, {"version": 1, "kind": "ccrd-ocr-current",
                           "generation": current["generation"],
                           "release": current["release"], "resources": [current["release"]],
                           "parent": releases[-2]["generation"] if len(releases) > 1 else None})
    store.put(gc.IDS, {"version": 1, "kind": "ccrd-ocr-id-registry",
                       "ids": {"a" * 64: {"doc_id": "OCR:1", "readable_rel_path": "x.txt"}},
                       "resources": [current["release"]]})
    store.put(gc.AUTOMATION, {"version": 1, "kind": "ccrd-ocr-automation",
                              "resources": [], "failures": {}})
    store.put("text/objects/orphan.txt", b"orphan")
    if open_upload:
        pending = f"{'f' * 64}"
        database_path = f"indexes/ocr/{pending}/OCR.sqlite3"
        store.put(database_path, b"pending db")
        release_path = f"releases/ocr-{pending}/manifest.json"
        store.put(release_path, {"version": 1, "kind": "ccrd-ocr-search-release",
                                 "generation": pending})
        store.put(f"control/intents/{pending}.json", {
            "version": 1, "kind": "ccrd-ocr-intent", "generation": pending,
            "status": "uploading", "expected_parent": current["generation"],
            "resources": [store.ref(release_path), store.ref(database_path)]})
    if branch:
        other = f"{'e' * 64}"
        store.put(f"control/intents/{other}.json", {
            "version": 1, "kind": "ccrd-ocr-intent", "generation": other,
            "status": "committed", "expected_parent": releases[-2]["generation"],
            "resources": []})
    store.put("generations/legacy-a/CCRD.sqlite3", b"old")
    store.put("generations/legacy-b/CCRD.sqlite3", b"older")
    store.put("current.json", {"format": 1, "tokenizer_version": lifecycle.TOKENIZER,
                               "databases": {"CCRD": {"path": "generations/legacy-a/CCRD.sqlite3",
                                                      "documents": 1, "fts_rows": 1,
                                                      "sha256": "a" * 64, "bytes": 3},
                                             "CW": {"path": "generations/legacy-a/CW.sqlite3",
                                                    "documents": 1, "fts_rows": 1,
                                                    "sha256": "a" * 64, "bytes": 3}}})
    return store, releases


def add_reset_tombstone(store, *, intent=True, retention=True, reset_id='document-rebuild-20261025'):
    generation = 'd' * 64
    intent_path = f'control/intents/{generation}.json'
    retention_path = f'control/retained/{generation}.json'
    records = []
    if intent:
        store.put(intent_path, {'version': 1, 'kind': 'ccrd-ocr-intent', 'generation': generation,
            'expected_parent': 'c' * 64, 'status': 'retired', 'resources': [],
            'retirement_reason': 'explicit-document-reset', 'reset_id': reset_id})
        records.append({'path': intent_path, 'generation': generation, 'sha256': 'a' * 64,
                        'bytes': 123, 'status': 'committed'})
    if retention:
        store.put(retention_path, {'version': 1, 'kind': 'ccrd-ocr-retention', 'status': 'retired',
            'resources': [], 'retirement_reason': 'explicit-document-reset', 'reset_id': reset_id})
        records.append({'path': retention_path, 'generation': None, 'sha256': 'b' * 64,
                        'bytes': 124, 'status': None})
    path = f'reports/ccrd-ocr-reset/{reset_id}/withdrawal.json'
    store.put(path, {'version': 1, 'kind': 'ccrd-ocr-reset', 'reset_id': reset_id,
                     'status': 'withdrawn', 'applied': True, 'retired_control': records,
                     'consumer': {'ready': True, 'ocr_release': None, 'loaded_sources': ['CCRD', 'CW', 'RMRB', 'PLA']},
                     'previous_pointer': {'kind': 'ccrd-ocr-current', 'generation': generation}})
    return generation, path


class CcrdGcTests(unittest.TestCase):
    def setUp(self):
        # These tests exercise CCRD behavior with isolated synthetic objects.
        self.chm_guard = patch.object(gc.reader_gc_chm_window, 'require_clear')
        self.chm_guard.start()
        self.addCleanup(self.chm_guard.stop)

    def test_withdrawn_empty_library_is_a_successful_scheduled_noop(self):
        store = Store()
        store.put(gc.IDS, {'version': 1, 'kind': 'ccrd-ocr-id-registry', 'ids': {}, 'resources': []})
        report = gc.plan(store, client=Live(None))
        gc.apply(store, report, client=Live(None))
        self.assertTrue(report['complete'])
        self.assertEqual(report['deleted']['objects'], 0)
        self.assertIn(gc.IDS, store.objects)

    def test_pending_rollout_stops_before_any_inventory_or_ocr_pointer_read(self):
        store, _ = build_store()
        rollout = 'control/newspaper-rollout.json'
        store.put(rollout, {'status': 'activated'})
        before = dict(store.objects)
        with patch.object(store, 'list_files') as list_files, \
                patch.object(store, 'read_bytes', wraps=store.read_bytes) as read:
            with self.assertRaisesRegex(gc.Blocker, 'pending newspaper rollout'):
                gc.plan(store, verify_live=False)
        read.assert_called_once_with(BUCKET, rollout)
        list_files.assert_not_called()
        self.assertEqual(store.objects, before)

    def test_exact_pointer_rechecks_before_inventory_and_after_live_acceptance(self):
        for change_early in (True, False):
            with self.subTest(change_early=change_early):
                store, releases = build_store()
                generation = releases[-1]['generation']
                original = store.objects[gc.CURRENT]
                pointer = json.loads(original)
                reads = []
                read_bytes = store.read_bytes

                def read(bucket, path):
                    raw = read_bytes(bucket, path)
                    if path == gc.CURRENT:
                        reads.append(raw)
                        if change_early and len(reads) == 1:
                            store.put(path, {**pointer, 'same_generation_edit': True})
                    return raw

                def live_get(*args, **kwargs):
                    self.assertEqual(reads, [original, original])
                    store.put(gc.CURRENT, {**pointer, 'same_generation_edit': True})
                    return Response(generation, ['CCRD', 'CW'])

                live = Live(generation)
                message = 'while it was being read' if change_early else 'during live-consumer acceptance'
                with patch.object(store, 'list_files', wraps=store.list_files) as list_files, \
                        patch.object(store, 'read_bytes', side_effect=read), \
                        patch.object(live, 'get', side_effect=live_get) as get:
                    with self.assertRaisesRegex(gc.Blocker, message):
                        gc.plan(store, client=live)
                if change_early:
                    list_files.assert_not_called()
                    get.assert_not_called()
                else:
                    get.assert_called_once_with(gc.LIVE_STATUS, headers={'Cache-Control': 'no-cache'}, timeout=60)
                self.assertEqual(reads[-1], store.objects[gc.CURRENT])
                self.assertEqual(len(reads), 2 if change_early else 3)
                self.assertEqual(store.deleted, [])

    def test_partial_delete_is_not_counted_until_readback_and_retries_complete(self):
        store, releases = build_store()
        live = Live(releases[-1]['generation'])
        report = gc.plan(store, client=live)
        original = store.delete
        def partial(bucket, paths):
            original(bucket, paths[:1])
            raise OSError('lost delete response')
        saved = []
        with patch.object(store, 'delete', side_effect=partial), self.assertRaises(OSError):
            gc.apply(store, report, client=live, checkpoint=lambda value: saved.append(json.loads(json.dumps(value))))
        self.assertEqual(report['deleted']['objects'], 0)
        self.assertEqual(saved[-1]['batches'][0]['status'], 'submitted')
        retry = gc.plan(store, client=live)
        gc.apply(store, retry, client=live)
        self.assertTrue(retry['complete'])
        for release in releases[-2:]:
            self.assertTrue(set(release['paths']) <= set(store.objects))

    def test_same_named_control_with_new_pin_blocks_deletion(self):
        store, releases = build_store()
        report = gc.plan(store, client=Live(releases[-1]['generation']))
        auto = json.loads(store.objects[gc.AUTOMATION])
        auto['resources'].append(releases[0]['text'])
        store.put(gc.AUTOMATION, auto)
        with self.assertRaisesRegex(gc.Blocker, 'content changed'):
            gc.apply(store, report, client=Live(releases[-1]['generation']))
        self.assertEqual(store.deleted, [])

    def test_plan_keeps_current_and_parent_and_reclaims_only_expired_closures(self):
        store, releases = build_store()
        report = gc.plan(store, keep_generations=2, client=Live(releases[-1]["generation"]))
        self.assertFalse(report["deletion_enabled"])
        self.assertEqual(report["kept"], [releases[-1]["generation"], releases[-2]["generation"]])
        self.assertEqual(report["expiring"], [releases[1]["generation"], releases[0]["generation"]])
        self.assertEqual(report["deferred"], [])
        candidates = set(report["candidates"])
        for item in releases[:2]:
            self.assertTrue(set(item["paths"]) <= candidates, item["generation"])
        for item in releases[2:]:
            self.assertFalse(set(item["paths"]) & candidates, item["generation"])
        self.assertIn("text/objects/orphan.txt", candidates)
        self.assertNotIn("generations/legacy-a/CCRD.sqlite3", candidates)
        self.assertEqual(report["legacy_generations"]["retired_generations"], ["legacy-b"])
        self.assertEqual(report["legacy_generations"]["retired_bytes"], len(b"older"))
        self.assertEqual(report["objects"]["candidates"], len(candidates))

    def test_apply_removes_control_then_data_and_preserves_kept_closure(self):
        store, releases = build_store()
        report = gc.plan(store, keep_generations=2, client=Live(releases[-1]["generation"]))
        gc.apply(store, report, client=Live(releases[-1]["generation"]))
        for item in releases[2:]:
            for path in item["paths"]:
                self.assertIn(path, store.objects)
        for item in releases[:2]:
            for path in item["paths"]:
                self.assertNotIn(path, store.objects)
            retired = json.loads(store.objects[f"control/intents/{item['generation']}.json"])
            self.assertEqual((retired["status"], retired["resources"]), ("retired", []))
            root = json.loads(store.objects[f"control/retained/{item['generation']}.json"])
            self.assertEqual((root["status"], root["resources"]), ("retired", []))
        self.assertNotIn("text/objects/orphan.txt", store.objects)
        self.assertIn(gc.CURRENT, store.objects)
        self.assertIn(gc.IDS, store.objects)
        self.assertTrue(report["applied"])
        self.assertEqual(report["deleted"]["control"], 0)
        self.assertEqual(report["deleted"]["intents_retired"], 2)
        self.assertEqual(report["deleted"]["retention_retired"], 2)

    def test_limit_expires_oldest_first_and_defers_the_rest(self):
        store, releases = build_store()
        report = gc.plan(store, keep_generations=2, limit=1,
                         client=Live(releases[-1]["generation"]))
        self.assertEqual(report["expiring"], [releases[0]["generation"]])
        self.assertEqual(report["deferred"], [releases[1]["generation"]])
        self.assertNotIn(releases[1]["paths"][0], report["candidates"])
        gc.apply(store, report, client=Live(releases[-1]["generation"]))
        self.assertIn(releases[1]["paths"][0], store.objects)
        self.assertNotIn(releases[0]["paths"][0], store.objects)

    def test_registry_automation_consumer_and_pending_intent_pin_shared_expiring_members(self):
        store, releases = build_store(generations=5, open_upload=True)
        oldest = releases[0]
        pending = f"control/intents/{'f' * 64}.json"
        consumer = {'version': 1, 'kind': 'ccrd-ocr-consumer', 'resources': [oldest['database']]}
        store.put(gc.CONSUMER, consumer)
        for path, ref in ((gc.IDS, oldest['text']), (gc.AUTOMATION, oldest['export']),
                          (pending, oldest['release'])):
            payload = json.loads(store.objects[path])
            payload['resources'].append(ref)
            store.put(path, payload)
        before = dict(store.objects)
        report = gc.plan(store, limit=1, verify_live=False)
        self.assertEqual(report['expiring'], [oldest['generation']])
        self.assertEqual(report['kept'], [item['generation'] for item in releases[:2:-1]])
        self.assertEqual(report['deferred'], [item['generation'] for item in releases[2:0:-1]])
        self.assertEqual(report['candidate_sizes'], {'text/objects/orphan.txt': len(b'orphan')})
        self.assertTrue(set(oldest['paths']) <= report['protected_sizes'].keys())
        self.assertEqual(report['control_hashes'][gc.CONSUMER], gc.digest(store.objects[gc.CONSUMER]))
        self.assertEqual(store.objects, before)

    def test_verify_contents_rejects_same_size_corruption_in_deferred_closure(self):
        store, releases = build_store()
        path = releases[1]['text']['path']
        store.put(path, b'x' * releases[1]['text']['bytes'])
        report = gc.plan(store, limit=1, verify_live=False)
        self.assertNotIn(path, report['candidates'])
        with self.assertRaisesRegex(gc.Blocker, 'TXT checksum differs from its reference'):
            gc.plan(store, limit=1, verify_live=False, verify_contents=True)
        self.assertEqual(store.deleted, [])

    def test_open_upload_protects_its_members_without_blocking_old_history(self):
        store, releases = build_store(open_upload=True)
        pending = f"{'f' * 64}"
        report = gc.plan(store, keep_generations=2, client=Live(releases[-1]["generation"]))
        self.assertIn(pending, report["generations"]["open_intents"])
        self.assertNotIn(f"indexes/ocr/{pending}/OCR.sqlite3", report["candidates"])
        self.assertIn(releases[0]["paths"][0], report["candidates"])

    def test_committed_branch_or_live_mismatch_blocks_before_any_write(self):
        store, releases = build_store(branch=True)
        with self.assertRaisesRegex(gc.Blocker, "outside the current parent chain"):
            gc.plan(store, keep_generations=2, client=Live(releases[-1]["generation"]))
        store, releases = build_store()
        with self.assertRaisesRegex(gc.Blocker, "exact current OCR generation"):
            gc.plan(store, keep_generations=2, client=Live("0" * 64))
        self.assertNotIn(gc.CURRENT, store.deleted)

    def test_verified_reset_tombstones_are_audit_only_not_deletion_authority(self):
        store, releases = build_store(generations=1)
        # A post-reset library has no historical OCR data, unlike the general
        # fixture's deliberately collectable orphan.
        del store.objects['text/objects/orphan.txt']
        generation, receipt = add_reset_tombstone(store)
        old_pointer = store.objects[gc.CURRENT]
        before = dict(store.objects)
        report = gc.plan(store, client=Live(releases[-1]['generation']))
        self.assertEqual(report['generations']['reset_tombstones'], [generation])
        self.assertEqual(report['kept'], [releases[-1]['generation']])
        self.assertEqual(report['expiring'], [])
        self.assertEqual(report['candidates'], [], 'unexplained objects remain protected')
        self.assertEqual(store.objects, before, 'planning never writes')
        gc.apply(store, report, client=Live(releases[-1]['generation']))
        self.assertTrue(report['complete'])
        self.assertEqual(report['deleted']['objects'], 0)
        self.assertEqual(store.objects[gc.CURRENT], old_pointer)
        self.assertIn(receipt, store.objects)
        self.assertIn(f'control/intents/{generation}.json', store.objects)
        self.assertIn(f'control/retained/{generation}.json', store.objects)

    def test_empty_apply_does_not_accept_nonempty_plan_even_if_hold_flag_is_tampered(self):
        store, releases = build_store(generations=1)
        del store.objects['text/objects/orphan.txt']
        add_reset_tombstone(store)
        report = gc.plan(store, client=Live(releases[-1]['generation']))
        report['candidates'] = [releases[-1]['paths'][0]]
        with self.assertRaisesRegex(gc.Blocker, 'reset history'):
            gc.apply(store, report, client=Live(releases[-1]['generation']))
        self.assertEqual(store.deleted, [])

    def test_reset_empty_apply_has_no_control_or_delete_writes(self):
        store, releases = build_store(generations=1)
        del store.objects['text/objects/orphan.txt']
        add_reset_tombstone(store)
        report = gc.plan(store, client=Live(releases[-1]['generation']))
        with patch.object(store, 'put_json', side_effect=AssertionError('no control writes')), \
                patch.object(store, 'delete', side_effect=AssertionError('no data deletes')):
            gc.apply(store, report, client=Live(releases[-1]['generation']))
        self.assertEqual(report['deleted']['objects'], 0)
        self.assertEqual(report['batches'], [])
        self.assertTrue(report['live_after']['checked'])

    def test_absent_reset_hold_metadata_is_never_a_deletion_grant(self):
        store, releases = build_store(generations=4)
        add_reset_tombstone(store)
        report = gc.plan(store, client=Live(releases[-1]['generation']))
        report.pop('reset_history_safety_hold')
        with self.assertRaisesRegex(gc.Blocker, 'reset history'):
            gc.apply(store, report, client=Live(releases[-1]['generation']))
        self.assertEqual(store.deleted, [])

    def test_removing_reset_tombstone_list_cannot_bypass_the_apply_guard(self):
        store, releases = build_store(generations=1)
        del store.objects['text/objects/orphan.txt']
        add_reset_tombstone(store)
        report = gc.plan(store, client=Live(releases[-1]['generation']))
        report['generations']['reset_tombstones'] = []
        report['reset_history_safety_hold'] = {'active': False, 'automatic_deletion_blocked': False}
        report['candidates'] = [releases[-1]['paths'][0]]
        with self.assertRaisesRegex(gc.Blocker, 'reset history'):
            gc.apply(store, report, client=Live(releases[-1]['generation']))
        self.assertEqual(store.deleted, [])

    def test_reset_tombstone_requires_completed_matching_receipt(self):
        for mutation in ['missing', 'not-applied', 'wrong-reset', 'missing-audit', 'invalid-hash',
                         'duplicate-audit', 'wrong-intent-generation', 'wrong-retention-generation', 'bad-size']:
            with self.subTest(mutation=mutation):
                store, releases = build_store(generations=1)
                generation, path = add_reset_tombstone(store)
                receipt = json.loads(store.objects[path])
                if mutation == 'missing':del store.objects[path]
                elif mutation == 'not-applied':receipt['applied'] = False;store.put(path, receipt)
                elif mutation == 'wrong-reset':receipt['reset_id'] = 'different-reset';store.put(path, receipt)
                elif mutation == 'missing-audit':receipt['retired_control'] = receipt['retired_control'][:1];store.put(path, receipt)
                elif mutation == 'invalid-hash':receipt['retired_control'][0]['sha256'] = 'not-a-sha';store.put(path, receipt)
                elif mutation == 'duplicate-audit':receipt['retired_control'].append(receipt['retired_control'][0]);store.put(path, receipt)
                elif mutation == 'wrong-intent-generation':receipt['retired_control'][0]['generation'] = 'c' * 64;store.put(path, receipt)
                elif mutation == 'wrong-retention-generation':receipt['retired_control'][1]['generation'] = 'c' * 64;store.put(path, receipt)
                else:receipt['retired_control'][0]['bytes'] = True;store.put(path, receipt)
                with self.assertRaises(gc.Blocker):gc.plan(store, client=Live(releases[-1]['generation']))
                self.assertEqual(store.deleted, [])

    def test_failed_reset_withdrawal_consumer_or_malformed_parent_blocks(self):
        for mutation in ['consumer-not-ready', 'consumer-wrong-release', 'pointer-absent',
                         'pointer-invalid-kind', 'pointer-wrong-generation']:
            with self.subTest(mutation=mutation):
                store, releases = build_store(generations=1)
                generation, path = add_reset_tombstone(store)
                receipt = json.loads(store.objects[path])
                receipt['consumer'] = {'ready': True, 'ocr_release': None,
                    'loaded_sources': ['CCRD', 'CW', 'RMRB', 'PLA']}
                receipt['previous_pointer'] = {'kind': 'ccrd-ocr-current', 'generation': generation}
                if mutation == 'consumer-not-ready':receipt['consumer']['ready'] = False
                elif mutation == 'consumer-wrong-release':receipt['consumer']['ocr_release'] = generation
                elif mutation == 'pointer-absent':receipt.pop('previous_pointer')
                elif mutation == 'pointer-invalid-kind':receipt['previous_pointer']['kind'] = 'other'
                else:receipt['previous_pointer']['generation'] = 'invalid'
                store.put(path, receipt)
                with self.assertRaises(gc.Blocker):gc.plan(store, client=Live(releases[-1]['generation']))
                self.assertEqual(store.deleted, [])

    def test_chain_outside_retired_controls_with_resources_or_live_retention_block(self):
        store, releases = build_store(generations=1)
        generation, _ = add_reset_tombstone(store)
        path = f'control/intents/{generation}.json'
        intent = json.loads(store.objects[path]);intent['resources'] = [releases[-1]['text']];store.put(path, intent)
        with self.assertRaises(gc.Blocker):gc.plan(store, client=Live(releases[-1]['generation']))
        store, releases = build_store(generations=1)
        generation, _ = add_reset_tombstone(store)
        path = f'control/retained/{generation}.json'
        store.put(path, {'version': 1, 'kind': 'ccrd-ocr-retention', 'status': 'committed',
                         'resources': [releases[-1]['release']]})
        with self.assertRaises(gc.Blocker):gc.plan(store, client=Live(releases[-1]['generation']))

    def test_reset_unmatched_or_nonempty_chain_outside_controls_are_blocked(self):
        for mutation in ['retention-only', 'retention-resource', 'missing-reason', 'mismatched-reset', 'missing-resources']:
            with self.subTest(mutation=mutation):
                store, releases = build_store(generations=1)
                generation, _ = add_reset_tombstone(store)
                intent_path = f'control/intents/{generation}.json'
                retention_path = f'control/retained/{generation}.json'
                if mutation == 'retention-only':del store.objects[intent_path]
                else:
                    value = json.loads(store.objects[retention_path])
                    if mutation == 'retention-resource':value['resources'] = [releases[-1]['release']]
                    elif mutation == 'missing-reason':value.pop('retirement_reason')
                    elif mutation == 'missing-resources':value.pop('resources')
                    else:value['reset_id'] = 'different-reset'
                    store.put(retention_path, value)
                before = dict(store.objects)
                with self.assertRaises(gc.Blocker):gc.plan(store, client=Live(releases[-1]['generation']))
                self.assertEqual(store.objects, before)
                self.assertEqual(store.deleted, [])
    def test_reset_receipt_or_control_change_blocks_before_apply(self):
        for changed in ['receipt', 'intent']:
            with self.subTest(changed=changed):
                store, releases = build_store(generations=1)
                del store.objects['text/objects/orphan.txt']
                generation, receipt = add_reset_tombstone(store)
                report = gc.plan(store, client=Live(releases[-1]['generation']))
                path = receipt if changed == 'receipt' else f'control/intents/{generation}.json'
                value = json.loads(store.objects[path]);value['changed'] = True;store.put(path, value)
                with self.assertRaisesRegex(gc.Blocker, 'content changed'):
                    gc.apply(store, report, client=Live(releases[-1]['generation']))
                self.assertEqual(store.deleted, [])

    def test_reset_history_does_not_retire_existing_or_newer_unexplained_data(self):
        store, releases = build_store(generations=4)
        generation, receipt = add_reset_tombstone(store)
        unproven = f'releases/ocr-{generation}/manifest.json'
        store.put(unproven, b'uncertain post-reset residue')
        before = dict(store.objects)
        report = gc.plan(store, client=Live(releases[-1]['generation']))
        self.assertEqual(report['candidates'], [])
        self.assertEqual(report['expiring'], [])
        self.assertEqual(report['retire_intents'], [])
        self.assertEqual(report['retire_retention'], [])
        self.assertEqual(set(report['deferred']), {r['generation'] for r in releases[:2]})
        self.assertTrue(report['reset_history_safety_hold']['active'])
        self.assertTrue(report['reset_history_safety_hold']['automatic_deletion_blocked'])
        self.assertEqual(store.objects, before)
        with self.assertRaisesRegex(gc.Blocker, 'reset history'):
            gc.apply(store, report, client=Live(releases[-1]['generation']))
        self.assertEqual(store.objects, before)
        self.assertEqual(store.deleted, [])

    def test_control_tombstone_can_never_name_live_chain(self):
        store, releases = build_store(generations=4)
        current = releases[-1]['generation']
        path = f'control/intents/{current}.json'
        value = json.loads(store.objects[path]);value.update(status='retired', resources=[])
        store.put(path, value)
        with self.assertRaisesRegex(gc.Blocker, 'current generation is not committed'):
            gc.plan(store, client=Live(current))
        self.assertEqual(store.deleted, [])

    def test_current_generation_can_never_be_its_own_retired_rollback(self):
        store, releases = build_store(generations=1)
        generation = releases[-1]['generation']
        store.put(f'control/retained/{generation}.json', {
            'version': 1, 'kind': 'ccrd-ocr-retention', 'status': 'retired', 'resources': []})
        with self.assertRaisesRegex(gc.Blocker, 'current generation has a retention record'):
            gc.plan(store, client=Live(generation))
        self.assertEqual(store.deleted, [])

    def test_verified_reset_tombstone_keeps_all_781_stable_ids_and_release(self):
        store, releases = build_store(generations=1)
        del store.objects['text/objects/orphan.txt']
        add_reset_tombstone(store)
        registry = {'version': 1, 'kind': 'ccrd-ocr-id-registry',
            'ids': {f'{index:064x}': {'doc_id': f'OCR:{index}', 'readable_rel_path': f'{index}.txt'}
                    for index in range(1, 782)}, 'resources': [releases[-1]['release']]}
        original_ids = store.put(gc.IDS, registry)
        original_current = store.objects[gc.CURRENT]
        report = gc.plan(store, client=Live(releases[-1]['generation']))
        self.assertEqual(report['candidates'], [])
        gc.apply(store, report, client=Live(releases[-1]['generation']))
        self.assertEqual(store.objects[gc.IDS], original_ids)
        self.assertEqual(store.objects[gc.CURRENT], original_current)
        self.assertEqual(len(json.loads(store.objects[gc.IDS])['ids']), 781)
        self.assertTrue(set(releases[-1]['paths']) <= set(store.objects))
        self.assertEqual(report['deleted']['objects'], 0)

    def test_empty_reset_noop_still_requires_exact_live_consumer_generation(self):
        store, releases = build_store(generations=1)
        del store.objects['text/objects/orphan.txt']
        add_reset_tombstone(store)
        before = dict(store.objects)
        with self.assertRaisesRegex(gc.Blocker, 'exact current OCR generation'):
            gc.plan(store, client=Live('0' * 64))
        report = gc.plan(store, client=Live(releases[-1]['generation']))
        with self.assertRaisesRegex(gc.Blocker, 'exact current OCR generation'):
            gc.apply(store, report, client=Live('0' * 64))
        self.assertEqual(store.objects, before)
        self.assertEqual(store.deleted, [])

    def test_noop_refuses_control_appearing_during_live_acceptance(self):
        store, releases = build_store(generations=1)
        del store.objects['text/objects/orphan.txt']
        add_reset_tombstone(store)
        generation = releases[-1]['generation']
        report = gc.plan(store, client=Live(generation))
        class PublishDuringAcceptance(Live):
            def get(self, url, **kwargs):
                store.put('control/intents/' + 'e' * 64 + '.json', {
                    'version': 1, 'kind': 'ccrd-ocr-intent', 'generation': 'e' * 64,
                    'status': 'committed', 'expected_parent': generation, 'resources': []})
                return super().get(url, **kwargs)
        with self.assertRaisesRegex(gc.Blocker, 'control history changed'):
            gc.apply(store, report, client=PublishDuringAcceptance(generation))
        self.assertEqual(store.deleted, [])

    def test_unverified_reset_tombstone_cannot_hide_an_upload_or_committed_branch(self):
        store, releases = build_store(generations=1, open_upload=True)
        del store.objects['text/objects/orphan.txt']
        add_reset_tombstone(store)
        report = gc.plan(store, client=Live(releases[-1]['generation']))
        pending = 'f' * 64
        self.assertIn(pending, report['generations']['open_intents'])
        self.assertNotIn(f'indexes/ocr/{pending}/OCR.sqlite3', report['candidates'])
        self.assertFalse(report['reset_history_safety_hold']['automatic_deletion_blocked'])
        gc.apply(store, report, client=Live(releases[-1]['generation']))
        self.assertIn(f'indexes/ocr/{pending}/OCR.sqlite3', store.objects)
        self.assertEqual(report['deleted']['objects'], 0)

    def test_apply_retires_and_reads_back_both_roots_before_data_then_rechecks_cas(self):
        store, releases = build_store()
        report = gc.plan(store, limit=1, verify_live=False)
        roots = [*report['retire_intents'], *report['retire_retention']]
        events = []
        read_bytes, put_json, delete = store.read_bytes, store.put_json, store.delete

        def read(bucket, path):
            events.append(('read', path))
            return read_bytes(bucket, path)

        def rewrite(bucket, path, value):
            events.append(('rewrite', path))
            put_json(bucket, path, value)

        def remove(bucket, paths):
            events.append(('delete', tuple(paths)))
            delete(bucket, paths)
            automation = json.loads(store.objects[gc.AUTOMATION])
            store.put(gc.AUTOMATION, {**automation, 'new_snapshot': True})

        with patch.object(store, 'read_bytes', side_effect=read), \
                patch.object(store, 'put_json', side_effect=rewrite), \
                patch.object(store, 'delete', side_effect=remove):
            with self.assertRaisesRegex(gc.Blocker, 'OCR control content changed before deletion: ' + gc.AUTOMATION):
                gc.apply(store, report, batch_size=1)

        first = report['candidates'][0]
        after_rewrites = events[events.index(('rewrite', roots[1])) + 1:events.index(('delete', (first,)))]
        self.assertEqual([path for op, path in events if op == 'rewrite'], roots)
        for path in roots:
            self.assertIn(('read', path), after_rewrites)
            self.assertEqual(json.loads(store.objects[path])['resources'], [])
        self.assertEqual(store.deleted, [first])
        self.assertEqual(report['batches'], [{'paths': [first], 'status': 'accepted'}])
        self.assertEqual(report['accepted']['objects'], 1)
        self.assertEqual(report['deleted']['objects'], 0)
        self.assertFalse(report['complete'])
        for release in releases[1:]:
            self.assertTrue(set(release['paths']) <= store.objects.keys())

    def test_control_history_changed_between_plan_and_apply_blocks(self):
        store, releases = build_store()
        report = gc.plan(store, keep_generations=2, client=Live(releases[-1]["generation"]))
        store.put("control/intents/" + "d" * 64 + ".json",
                  {"version": 1, "kind": "ccrd-ocr-intent", "generation": "d" * 64,
                   "status": "uploading", "expected_parent": None, "resources": []})
        with self.assertRaisesRegex(gc.Blocker, "control history changed"):
            gc.apply(store, report, client=Live(releases[-1]["generation"]))
        self.assertIn(releases[0]["paths"][0], store.objects)

    def test_live_acceptance_uses_ocr_release_not_a_literal_ocr_source(self):
        store, releases = build_store()
        report = gc.plan(store, keep_generations=2,
                         client=Live(releases[-1]["generation"], ["CCRD", "CW"]))
        self.assertTrue(report["live"]["checked"])
        self.assertTrue(report["live"]["ready"])

    def test_apply_rechecks_live_before_any_write(self):
        store, releases = build_store()
        report = gc.plan(store, keep_generations=2, verify_live=False)
        before = dict(store.objects)
        with self.assertRaisesRegex(gc.Blocker, "exact current OCR generation"):
            gc.apply(store, report, client=Live("0" * 64))
        self.assertEqual(store.objects, before)

    def test_missing_kept_member_blocks_instead_of_shrinking_the_live_release(self):
        store, releases = build_store()
        store.objects.pop(releases[-1]["paths"][2])
        with self.assertRaisesRegex(gc.Blocker, "missing"):
            gc.plan(store, keep_generations=2, client=Live(releases[-1]["generation"]))

    def test_retry_finishes_partial_cleanup_without_expiring_newer_history(self):
        store, releases = build_store()
        report = gc.plan(store, keep_generations=2, limit=1,
                         client=Live(releases[-1]["generation"]))
        self.assertEqual(report["expiring"], [releases[0]["generation"]])
        gc.apply(store, report, client=Live(releases[-1]["generation"]))
        # Simulate an interruption after control retirement but before the
        # expired data objects were removed.
        store.put(releases[0]["paths"][0], releases[0]["manifest"])
        store.put(releases[0]["paths"][3], b"db 0")
        retry = gc.plan(store, keep_generations=2, limit=1,
                        client=Live(releases[-1]["generation"]))
        self.assertEqual(retry["expiring"], [releases[0]["generation"]])
        self.assertEqual(retry["deferred"], [releases[1]["generation"]])
        self.assertIn(releases[0]["generation"], retry["generations"]["already_retired"])
        gc.apply(store, retry, client=Live(releases[-1]["generation"]))
        self.assertNotIn(releases[0]["paths"][0], store.objects)
        self.assertIn(releases[1]["paths"][0], store.objects)

    def test_retention_frontier_must_include_the_rollback_parent(self):
        store, releases = build_store()
        with self.assertRaises(ValueError):
            gc.plan(store, keep_generations=1, client=Live(releases[-1]["generation"]))


class CcrdCliTests(unittest.TestCase):
    def test_actions_refuse_skip_live_before_workflow_or_storage(self):
        stderr = io.StringIO()
        with patch.dict(gc.os.environ, {'GITHUB_ACTIONS': 'true'}, clear=True), \
                patch.object(gc, 'assert_workflow_context') as workflow, \
                patch.object(gc, 'HubBucketStore') as factory, redirect_stderr(stderr):
            with self.assertRaises(SystemExit) as error:
                gc.main(['--apply', '--skip-live'])
        self.assertEqual(error.exception.code, 2)
        self.assertIn('--skip-live is not allowed in Actions', stderr.getvalue())
        workflow.assert_not_called()
        factory.assert_not_called()

    def test_blocked_cli_reports_same_status_payload_with_distinct_exit_codes(self):
        for apply in (False, True):
            with self.subTest(apply=apply):
                store, releases = build_store(branch=True)
                live = Live(releases[-1]['generation'])
                stdout = io.StringIO()
                argv = ['--apply'] if apply else []
                with patch.object(gc, 'HubBucketStore', return_value=store), \
                        patch.object(gc.httpx, 'Client', return_value=nullcontext(live)), \
                        patch.object(gc, 'assert_workflow_context') as workflow, \
                        patch.object(gc.reader_gc_chm_window, 'require_clear') as guard, \
                        patch.object(gc, 'write_output') as output, redirect_stdout(stdout):
                    self.assertEqual(gc.main(argv), 2 if apply else 0)
                self.assertEqual(workflow.call_count, int(apply))
                self.assertEqual(guard.call_count, int(apply))
                output.assert_called_once()
                report = output.call_args.args[1]
                self.assertEqual(report['kind'], 'ccrd-ocr-gc-plan')
                self.assertEqual(json.loads(stdout.getvalue()), {'scope': 'ocr', 'blockers': report['blockers']})
                self.assertIn('committed generation is outside', report['blockers'][0])
                self.assertFalse(report['deletion_enabled'])
                self.assertFalse(report['applied'])
                self.assertEqual(store.deleted, [])


if __name__ == "__main__":
    unittest.main()


class LegacyLive:
    def __init__(self, generations, counts):
        self.generations = generations
        self.counts = counts

    def get(self, url, **kwargs):
        if url.endswith('/api/sources'):
            return LegacySources(self.counts)
        return LegacyStatus(self.generations)


class LegacyStatus:
    def __init__(self, generations):
        self.generations = generations

    def raise_for_status(self):
        return None

    def json(self):
        return {"ready": True, "ocr_release": "0" * 64,
                "loaded_sources": ["CCRD", "CW"],
                "bucket": {"state": "ready", "source": "bucket-pointer",
                           "sources": ["CCRD", "CW"]}}


class LegacySources:
    def __init__(self, counts):
        self.counts = counts

    def raise_for_status(self):
        return None

    def json(self):
        return [{"slug": name, "count": self.counts[name]} for name in ("CCRD", "CW")]


def build_legacy(*, cross_ref=False, orphan=False):
    store = Store()
    directories = ["gen-current", "gen-prev", "gen-old"]
    entries = {}
    for index, directory in enumerate(directories):
        cw_docs = 100 - index
        db_paths = {
            "CCRD": f"generations/{directory}/CCRD.sqlite3",
            "CW": f"generations/{directory}/CW.sqlite3",
        }
        store.put(db_paths["CCRD"], f"ccrd {directory}".encode())
        store.put(db_paths["CW"], f"cw {directory}".encode())
        databases = {}
        for name, path in db_paths.items():
            databases[name] = {"path": path, "bytes": len(store.objects[path]),
                               "sha256": hashlib.sha256(store.objects[path]).hexdigest(),
                               "documents": 3 if name == "CCRD" else cw_docs,
                               "fts_rows": 3 if name == "CCRD" else cw_docs}
        manifest = {"format": 1, "tokenizer_version": lifecycle.TOKENIZER,
                    "created_at": f"2026-10-{20 - index:02d}T00:00:00+00:00",
                    "databases": databases}
        if cross_ref and directory == "gen-prev":
            manifest["databases"]["CCRD"]["path"] = "generations/gen-old/CCRD.sqlite3"
            body = b"ccrd gen-old"
            manifest["databases"]["CCRD"]["bytes"] = len(body)
            manifest["databases"]["CCRD"]["sha256"] = hashlib.sha256(body).hexdigest()
        store.put(f"generations/{directory}/manifest.json", manifest)
        entries[directory] = manifest
    active = entries["gen-current"]["databases"]
    store.put("current.json", {"format": 1, "tokenizer_version": lifecycle.TOKENIZER,
                               "databases": active})
    if orphan:
        store.put("generations/gen-orphan/CCRD.sqlite3", b"orphan ccrd")
        store.put("generations/gen-orphan/CW.sqlite3", b"orphan cw")
    counts = {"CCRD": active["CCRD"]["documents"], "CW": active["CW"]["documents"]}
    return store, directories, counts


class LegacyGcTests(unittest.TestCase):
    def setUp(self):
        self.chm_guard = patch.object(gc.reader_gc_chm_window, 'require_clear')
        self.chm_guard.start()
        self.addCleanup(self.chm_guard.stop)

    def four_source(self):
        from tests.test_ccrd_lifecycle import CcrdLifecycleTests
        fixture = CcrdLifecycleTests()
        fixture.setUp()
        pointer = fixture.four_source_pointer()
        store, directories, counts = build_legacy()
        old_prefix = 'generations/' + pointer['generation']
        generation = 'ccrd-four-' + 'f' * 64
        new_prefix = 'generations/' + generation
        for path, raw in fixture.store.objects[BUCKET].items():
            if path != 'current.json':
                store.put(path.replace(old_prefix, new_prefix), raw)
        pointer = json.loads(json.dumps(pointer).replace(old_prefix, new_prefix))
        pointer['generation'] = generation
        pointer['previous_index_manifest_sha256'] = gc.digest(store.objects['generations/gen-current/manifest.json'])
        previous = json.loads(store.objects['current.json'])
        for name in ['CCRD', 'CW']:
            pointer['databases'][name] = previous['databases'][name]
        # The four-source contract permits only canonical ccrd-* database paths.
        for name in ['CCRD', 'CW']:
            original = pointer['databases'][name]['path']
            canonical = original.replace('gen-current', 'ccrd-current')
            store.put(canonical, store.objects[original])
            pointer['databases'][name]['path'] = canonical
        store.put('current.json', pointer)
        store.put(new_prefix + '/manifest.json', pointer)
        counts = {name: item['documents'] for name, item in pointer['databases'].items()}
        class FourLive(LegacyLive):
            def get(self, url, **kwargs):
                if url.endswith('/api/sources'):
                    response = LegacySources(counts)
                    response.json = lambda: [{'slug': name, 'count': count} for name, count in counts.items()]
                    return response
                response = LegacyStatus([])
                response.json = lambda: {'ready': True, 'loaded_sources': list(counts), 'bucket': {
                    'state': 'ready', 'source': 'space-activation', 'sources': list(counts),
                    'generation': generation, 'base_metadata_sha256': pointer['base_metadata_sha256']}}
                return response
        return store, pointer, FourLive([], counts)

    def test_four_source_index_keeps_exact_parent_shared_databases_and_archives(self):
        store, pointer, live = self.four_source()
        store.put('indexes/newspapers/PLA/obsolete.sqlite3', b'old newspaper')
        report = gc.legacy_plan(store, keep_generations=2, client=live)
        self.assertEqual(report['kept'], ['gen-current'])
        protected = {ref['path'] for ref in lifecycle.references(pointer, 'current.json')}
        self.assertFalse(protected & set(report['candidates']))
        self.assertIn('indexes/newspapers/PLA/obsolete.sqlite3', report['candidates'])
        gc.legacy_apply(store, report, client=live)
        self.assertTrue(report['complete'])
        self.assertTrue(protected <= store.objects.keys())
        self.assertNotIn('generations/gen-old/manifest.json', store.objects)

    def test_new_rollout_pin_between_batches_stops_index_deletion(self):
        store, pointer, live = self.four_source()
        report = gc.legacy_plan(store, client=live)
        delete = store.delete
        def race(bucket, paths):
            delete(bucket, paths)
            store.put('control/retention-new.json', {'version': 1, 'kind': 'ccrd-ocr-retention',
                      'resources': [store.ref('generations/gen-old/CCRD.sqlite3')]})
        with patch.object(store, 'delete', side_effect=race), self.assertRaisesRegex(gc.Blocker, 'control references changed'):
            gc.legacy_apply(store, report, client=live)
        self.assertIn('generations/gen-old/CCRD.sqlite3', store.objects)
        self.assertEqual(report['deleted']['objects'], 0)

    def test_existing_control_pin_keeps_the_entire_index_generation(self):
        store, pointer, live = self.four_source()
        manifest = 'generations/gen-old/manifest.json'
        store.put('control/retention-other.json', {'version': 1, 'kind': 'ccrd-ocr-retention',
                  'resources': [store.ref(manifest)]})
        report = gc.legacy_plan(store, client=live)
        self.assertFalse(any(path.startswith('generations/gen-old/') for path in report['candidates']))

    def test_pending_rollout_holds_pinned_manifest_and_its_shared_index_members(self):
        store, pointer, live = self.four_source()
        active_prefix = f"generations/{pointer['generation']}/"
        old_gen = 'ccrd-four-' + 'e' * 64
        old_prefix = f'generations/{old_gen}/'
        older = json.loads(json.dumps(pointer).replace(active_prefix, old_prefix))
        older['generation'] = old_gen
        for path, raw in list(store.objects.items()):
            if path.startswith(active_prefix):
                store.put(path.replace(active_prefix, old_prefix, 1), raw)
        shared = 'generations/ccrd-shared/CCRD.sqlite3'
        database = older['databases']['CCRD']
        store.put(shared, store.objects[database['path']])
        database['path'] = shared
        manifest = old_prefix + 'manifest.json'
        store.put(manifest, older)
        index_ref = store.ref(manifest)
        ocr_gen = 'b' * 64
        ocr_path = f'releases/ocr-{ocr_gen}/manifest.json'
        store.put(ocr_path, b'previous OCR release')
        ocr_ref = store.ref(ocr_path)
        store.put('control/newspaper-rollout.json', {
            'version': 1, 'kind': 'ccrd-newspaper-rollout', 'generation': old_gen, 'status': 'staging',
            'base_metadata_sha256': older['base_metadata_sha256'], 'previous_space_revision': 'a' * 40,
            'previous_ocr_pointer': {'kind': 'ccrd-ocr-current', 'version': 1, 'generation': ocr_gen,
                                     'release': ocr_ref, 'resources': [ocr_ref]},
            'index_activation': {**index_ref, 'kind': 'ccrd-index-activation', 'version': 1},
            'ocr_activation': {**ocr_ref, 'kind': 'ccrd-ocr-activation', 'version': 1},
            'resources': [index_ref, ocr_ref],
        })
        report = gc.legacy_plan(store, keep_generations=1, client=live)
        members = {manifest, *(ref['path'] for ref in lifecycle.references(older, manifest))}
        self.assertIn(old_gen, report['expiring'])
        self.assertIn(shared, members)
        self.assertTrue(members <= report['protected_sizes'].keys())
        self.assertFalse(members & set(report['candidates']))
        self.assertIn('generations/gen-old/manifest.json', report['candidates'])
        gc.legacy_apply(store, report, client=live, batch_size=1)
        self.assertTrue(members <= store.objects.keys())
        self.assertTrue(report['complete'])

    def test_interrupted_manifest_batch_resumes_and_only_counts_verified_deletions(self):
        store, directories, counts = build_legacy(orphan=True)
        live = LegacyLive(directories, counts)
        report = gc.legacy_plan(store, client=live)
        remove = store.delete
        def partial(bucket, paths):
            remove(bucket, paths[:1])
            raise OSError('response lost')
        with patch.object(store, 'delete', side_effect=partial), self.assertRaises(OSError):
            gc.legacy_apply(store, report, client=live)
        self.assertFalse(report['complete'])
        self.assertEqual(report['deleted']['objects'], 0)
        retry = gc.legacy_plan(store, client=live)
        gc.legacy_apply(store, retry, client=live)
        self.assertTrue(retry['complete'])
        self.assertTrue(all(batch['status'] == 'verified-deleted' for batch in retry['batches']))
        self.assertFalse(any(path.startswith(('generations/gen-old/', 'generations/gen-orphan/'))
                             for path in store.objects))
        self.assertIn('generations/gen-prev/manifest.json', store.objects)

    def test_changed_same_name_manifest_with_new_reference_blocks_deletion(self):
        store, directories, counts = build_legacy()
        live = LegacyLive(directories, counts)
        report = gc.legacy_plan(store, client=live)
        path = 'generations/gen-prev/manifest.json'
        value = json.loads(store.objects[path])
        value['databases']['CCRD']['path'] = 'generations/gen-evil/CCRD.sqlite3'
        store.put(path, value)
        with self.assertRaisesRegex(gc.Blocker, 'manifest changed'):
            gc.legacy_apply(store, report, client=live)
        self.assertEqual(store.deleted, [])

    def test_silent_partial_delete_is_not_reported_as_verified(self):
        store, directories, counts = build_legacy()
        live = LegacyLive(directories, counts)
        report = gc.legacy_plan(store, client=live)
        remove = store.delete
        def partial(bucket, paths):
            remove(bucket, paths[:1])
        with patch.object(store, 'delete', side_effect=partial), self.assertRaisesRegex(RuntimeError, 'readback'):
            gc.legacy_apply(store, report, client=live)
        self.assertFalse(report['complete'])
        self.assertEqual(report['deleted']['objects'], 0)

    def test_plan_keeps_current_and_previous_and_reclaims_older(self):
        store, directories, counts = build_legacy()
        report = gc.legacy_plan(store, keep_generations=2,
                                client=LegacyLive(directories, counts))
        self.assertEqual(report["current_dirs"], ["gen-current"])
        self.assertEqual(report["kept"], ["gen-prev"])
        self.assertEqual(report["expiring"], ["gen-old"])
        self.assertTrue(any(path.startswith("generations/gen-old/") for path in report["candidates"]))
        self.assertFalse(any(path.startswith("generations/gen-current/") for path in report["candidates"]))
        self.assertFalse(any(path.startswith("generations/gen-prev/") for path in report["candidates"]))
        self.assertFalse(report["deletion_enabled"])

    def test_apply_deletes_older_generation_and_keeps_pointer(self):
        store, directories, counts = build_legacy()
        report = gc.legacy_plan(store, keep_generations=2,
                                client=LegacyLive(directories, counts))
        gc.legacy_apply(store, report, client=LegacyLive(directories, counts))
        self.assertIn("generations/gen-current/CCRD.sqlite3", store.objects)
        self.assertIn("generations/gen-prev/CCRD.sqlite3", store.objects)
        self.assertNotIn("generations/gen-old/CCRD.sqlite3", store.objects)
        self.assertNotIn("generations/gen-old/manifest.json", store.objects)
        self.assertIn("current.json", store.objects)
        self.assertTrue(report["applied"])

    def test_cross_directory_manifest_reference_is_protected(self):
        store, directories, counts = build_legacy(cross_ref=True)
        report = gc.legacy_plan(store, keep_generations=2,
                                client=LegacyLive(directories, counts))
        self.assertNotIn("generations/gen-old/CCRD.sqlite3", report["candidates"])
        self.assertIn("generations/gen-old/CW.sqlite3", report["candidates"])
        gc.legacy_apply(store, report, client=LegacyLive(directories, counts))
        self.assertIn("generations/gen-old/CCRD.sqlite3", store.objects)

    def test_limit_only_expires_oldest_and_defers_the_rest(self):
        store, directories, counts = build_legacy()
        report = gc.legacy_plan(store, keep_generations=2, limit=1,
                                client=LegacyLive(directories, counts))
        self.assertEqual(report["expiring"], ["gen-old"])
        gc.legacy_apply(store, report, client=LegacyLive(directories, counts))
        self.assertNotIn("generations/gen-old/manifest.json", store.objects)
        self.assertIn("generations/gen-prev/manifest.json", store.objects)

    def test_live_count_mismatch_blocks_before_deletion(self):
        store, directories, counts = build_legacy()
        wrong = {"CCRD": counts["CCRD"], "CW": counts["CW"] + 1}
        with self.assertRaisesRegex(gc.Blocker, "source counts"):
            gc.legacy_plan(store, keep_generations=2,
                           client=LegacyLive(directories, wrong))
        self.assertIn("generations/gen-old/CCRD.sqlite3", store.objects)

    def test_missing_active_database_blocks(self):
        store, directories, counts = build_legacy()
        store.objects.pop("generations/gen-current/CCRD.sqlite3")
        with self.assertRaisesRegex(gc.Blocker, "legacy pointer"):
            gc.legacy_plan(store, keep_generations=2,
                           client=LegacyLive(directories, counts))
