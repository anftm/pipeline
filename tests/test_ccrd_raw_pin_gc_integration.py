"""Offline conservative GC integration for raw staging pins; no bucket I/O."""
import hashlib
import json
import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock, patch

from scripts import ccrd_lifecycle as lifecycle
from scripts import ccrd_raw_staging_pin as pin
from scripts import reader_gc_ccrd as gc
from scripts import reader_gc_graph as graph
from scripts import reader_gc_stream
from tests import test_ccrd_raw_staging_pin as fixture
from tests.test_reader_gc_ccrd import LegacyLive, Store, build_legacy
from tests.test_reader_gc_graph import MemoryStore


class RawPinGcIntegrationTests(fixture.PinTests):
    def test_gc_root_keeps_complete_raw_and_index_union(self):
        path, raw = self.make()
        store = Store()
        store.put(path, raw)
        hashes, index_refs = gc.index_control_pins(store)
        self.assertEqual(hashes[path], hashlib.sha256(raw).hexdigest())
        expected = self.references(raw, path)
        self.assertEqual(set(index_refs), {ref['path'] for ref in expected
                                          if ref['path'].startswith(gc.INDEX_PREFIXES)})
        self.assertIn(self.child_raw['index_activation']['path'], index_refs)

        memory = MemoryStore()
        memory.put(pin.BUCKET, path, raw)
        memory.read_graph_json = Mock(side_effect=AssertionError('pin needs complete unprojected JSON'))
        reader = graph.ReferenceGraph(memory)
        for bucket in graph.BUCKETS:
            reader.set_inventory(bucket, set(memory.objects[bucket]))
        loaded = reader.load((pin.BUCKET, path))
        self.assertEqual(loaded, json.loads(raw))
        self.assertTrue(reader.validate(loaded, pin.BUCKET, path))
        reader.walk(loaded, pin.BUCKET, path)
        self.assertEqual(reader.expected_resources, {(ref['bucket'], ref['path']): ref for ref in expected})
        for ref in expected:
            self.assertIn((ref['bucket'], ref['path']), reader.references)
        memory.read_graph_json.assert_not_called()
        # Some descriptions project unchanged; the graph must nevertheless
        # read exact bytes and reject noncanonical serializations.
        projected, _ = reader_gc_stream.graph_json([raw])
        self.assertEqual(lifecycle.references(projected, path), expected)

    def test_noncanonical_or_tampered_raw_never_authorizes_gc(self):
        path, raw = self.make()
        for changed, key in ((raw + b' ', path),
                             (raw, pin.PIN_PREFIX + '0' * 64 + '.json'),
                             (raw + b' ' * pin.MAX_PIN, path)):
            with self.subTest(length=len(changed), path=key):
                store = Store(); store.put(key, changed)
                with self.assertRaises(gc.Blocker):
                    gc.index_control_pins(store)
                memory = MemoryStore(); memory.put(pin.BUCKET, key, changed)
                reader = graph.ReferenceGraph(memory)
                loaded = reader.load((pin.BUCKET, key))
                self.assertTrue(loaded is None or not reader.validate(loaded, pin.BUCKET, key))

    def test_drifted_pin_member_blocks_full_graph(self):
        path, raw = self.make()
        memory = MemoryStore(); memory.put(pin.BUCKET, path, raw)
        expected = self.references(raw, path)
        for ref in expected:
            memory.put(pin.BUCKET, ref['path'], b'X' * ref['bytes'])
        report = graph.ReferenceGraph(memory).build()
        self.assertFalse(report['graph_complete'])
        self.assertEqual(report['buckets'][graph.READER_ASSETS_BUCKET]['candidates'], [])
        self.assertTrue(any('verification' in item for item in report['blockers']))

    def test_malformed_pin_filename_blocks_full_graph(self):
        store = MemoryStore()
        store.put(pin.BUCKET, pin.PIN_PREFIX + 'a' * 64 + '.json.tmp', b'{}')
        report = graph.ReferenceGraph(store).build()
        self.assertFalse(report['graph_complete'])
        self.assertEqual(report['buckets'][graph.READER_ASSETS_BUCKET]['candidates'], [])
        self.assertTrue(any('raw-staging-pins/' in item for item in report['blockers']))

    def test_structurally_invalid_canonical_root_blocks_even_with_matching_key(self):
        path, raw = self.make()
        value = json.loads(raw)
        value['candidate_raw_activation']['archive']['sha256'] = '0' * 64
        changed = lifecycle.canonical(value)
        key = pin.PIN_PREFIX + hashlib.sha256(changed).hexdigest() + '.json'
        store = Store(); store.put(key, changed)
        with self.assertRaises(gc.Blocker):
            gc.index_control_pins(store)
        memory = MemoryStore(); memory.put(pin.BUCKET, key, changed)
        reader = graph.ReferenceGraph(memory)
        loaded = reader.load((pin.BUCKET, key))
        self.assertFalse(reader.validate(loaded, pin.BUCKET, key))

    def test_actual_legacy_plan_blocks_missing_pinned_members(self):
        path, raw = self.make()
        store, directories, counts = build_legacy()
        store.put(path, raw)  # root first; candidate objects have not yet arrived
        with self.assertRaisesRegex(gc.Blocker, 'raw staging pin member verification'):
            gc.legacy_plan(store, client=LegacyLive(directories, counts))
        self.assertEqual(store.deleted, [])

    def test_valid_pin_also_blocks_legacy_collection_until_verified(self):
        path, raw = self.make()
        store, directories, counts = build_legacy()
        store.put(path, raw)
        with self.assertRaisesRegex(gc.Blocker, 'raw staging pin member verification'):
            gc.legacy_plan(store, client=LegacyLive(directories, counts))
        self.assertEqual(store.deleted, [])

    def test_v1_pin_is_blocked_even_in_bootstrap_verification_mode(self):
        path, raw = self.make()
        store, _, _ = build_legacy()
        store.put(path, raw)
        with self.assertRaisesRegex(gc.Blocker, 'only supports v2 bootstrap pins'):
            gc.legacy_plan(store, verify_live=False, verify_bootstrap_pins=True)
        self.assertEqual(store.deleted, [])

        memory = MemoryStore()
        memory.put(pin.BUCKET, path, raw)
        report = graph.ReferenceGraph(memory, verify_bootstrap_pins=True).build()
        self.assertFalse(report['graph_complete'])
        self.assertEqual(report['verified_bootstrap_pins'], [])
        self.assertIn('raw staging pin member verification only supports v2 bootstrap pins', report['blockers'])
        self.assertTrue(all(not entry['candidates'] for entry in report['buckets'].values()))

    def test_pin_created_after_plan_blocks_before_any_legacy_deletion(self):
        path, raw = self.make()
        store, directories, counts = build_legacy()
        live = LegacyLive(directories, counts)
        report = gc.legacy_plan(store, client=live)
        store.put(path, raw)
        with patch.object(gc.reader_gc_chm_window, 'require_clear'):
            with self.assertRaisesRegex(gc.Blocker, 'raw staging pin member verification'):
                gc.legacy_apply(store, report, client=live)
        self.assertEqual(store.deleted, [])
        self.assertFalse(report['complete'])

    def test_legacy_apply_rejects_existing_pin_even_if_old_report_contains_its_hash(self):
        path, raw = self.make()
        store, directories, counts = build_legacy()
        live = LegacyLive(directories, counts)
        report = gc.legacy_plan(store, keep_generations=2, client=live)
        self.assertTrue(report['candidates'])
        store.put(path, raw)
        report['control_hashes'] = gc.index_control_pins(store)[0]
        with patch.object(gc.reader_gc_chm_window, 'require_clear'):
            with self.assertRaisesRegex(gc.Blocker, 'raw staging pin member verification'):
                gc.legacy_apply(store, report, client=live)
        self.assertEqual(store.deleted, [])

    def test_unsynchronized_pin_creation_after_barrier_can_race_gc(self):
        path, raw = self.make()
        store, directories, counts = build_legacy()
        orphan = next(ref for ref in self.references(raw, path)
                      if ref['path'].endswith('/CW.sqlite3'))['path']
        store.put(orphan, b'x')
        live = LegacyLive(directories, counts)
        report = gc.legacy_plan(store, keep_generations=3, client=live)
        self.assertIn(orphan, report['candidates'])
        calls = []
        def checkpoint(_report):
            if not calls:
                calls.append(True)
                store.put(path, raw)  # another writer after the barrier, before delete
        with patch.object(gc.reader_gc_chm_window, 'require_clear'):
            with self.assertRaisesRegex(gc.Blocker, 'raw staging pin member verification'):
                gc.legacy_apply(store, report, client=live, checkpoint=checkpoint)
        self.assertIn(orphan, store.deleted)
        self.assertFalse(report['complete'])

    def test_direct_script_mode_validates_complete_pin(self):
        path, raw = self.make()
        scripts = Path(__file__).resolve().parents[1] / 'scripts'
        code = ('import json, sys; import ccrd_lifecycle as l, ccrd_raw_release as r; '
                'v=json.load(sys.stdin); base=v["candidate_raw_activation"]["base_metadata"]; '
                'r.BASE_METADATA=(base["bytes"],base["sha256"]); '
                'assert l.references(v,sys.argv[1])')
        check = subprocess.run([sys.executable, '-B', '-c', code, path], input=raw,
                               cwd=scripts, capture_output=True, timeout=20)
        self.assertEqual(check.returncode, 0, check.stderr.decode())
