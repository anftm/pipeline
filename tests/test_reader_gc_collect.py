import gzip
import hashlib
import json
import os
import subprocess
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml
from unittest.mock import Mock, patch

from scripts import publish_reader_v3 as publication
from scripts import reader_gc_collect as collector, reader_gc_graph as graph, reader_lifecycle
from scripts.reader_gc_fence import GitHubProducerFence, producer_repositories, assert_collector_context
from scripts.reader_gc_stream import graph_json
from tests.test_reader_gc_graph import MemoryStore, ASSETS, PDF, INPUT, SIDECAR


class Store(MemoryStore):
    def __init__(self):
        super().__init__()
        self.object_sizes = {}

    def read_bytes(self, bucket, path):
        try:
            return super().read_bytes(bucket, path)
        except KeyError:
            raise FileNotFoundError(path)

    def put_bytes(self, bucket, path, payload):
        self.objects[bucket][path] = payload

    def list_files(self, bucket, prefixes):
        for path, raw in self.objects[bucket].items():
            self.object_sizes[(bucket, path)] = len(raw)
        return super().list_files(bucket, prefixes)


class VersionedStore(Store):
    """Expose current ETags separately from the graph's read-time identities."""

    def __init__(self):
        super().__init__()
        self.read_etags = {}

    def read_bytes(self, bucket, path):
        raw = super().read_bytes(bucket, path)
        self.read_etags[bucket, path] = '"' + hashlib.sha256(raw).hexdigest() + '"'
        return raw

    def list_exact_versions(self, bucket, paths):
        return {path: '"' + hashlib.sha256(self.objects[bucket][path]).hexdigest() + '"'
                for path in paths if path in self.objects[bucket]}


class StreamingStore(Store):
    """Adds the streaming/digest interface used by the publishing receipt path."""

    def read_graph_json(self, bucket, path, parser=None):
        from scripts.reader_gc_stream import graph_json
        raw = self.objects[bucket][path]
        return (parser or graph_json)([raw], raw.startswith(b'\x1f\x8b'))

    def digest(self, bucket, path):
        return hashlib.sha256(self.objects[bucket][path]).hexdigest()


class ReaderGcCollectTests(unittest.TestCase):
    def setUp(self):
        # These tests exercise the collector on an isolated in-memory fixture;
        # production callers have an additional mandatory CHM guard.
        self.chm_guard = patch.object(collector.reader_gc_chm_window, 'require_clear')
        self.chm_guard.start()
        self.addCleanup(self.chm_guard.stop)

    def test_collection_pin_report_requires_every_observed_pin_to_be_verified(self):
        pins = ['control/raw-staging-pins/' + 'a' * 64 + '.json']
        collector._reject_bootstrap_report(
            {'verified_collection_pins': pins}, type('Graph', (), {'collection_pins': {pins[0]: (1, [])}})())
        for report in ({}, {'verified_collection_pins': []},
                       {'verified_collection_pins': pins + ['extra']},
                       {'verified_bootstrap_pins': []}):
            graph = type('Graph', (), {'collection_pins': {pins[0]: (1, [])}})()
            with self.subTest(report=sorted(report)), self.assertRaisesRegex(RuntimeError, 'cannot authorize|did not cover'):
                collector._reject_bootstrap_report(report, graph)
        with self.assertRaisesRegex(RuntimeError, 'cannot authorize collection'):
            collector._reject_bootstrap_report({'verified_bootstrap_pins': []}, Mock(bootstrap_pins={}))

    def test_scheduled_cli_replans_without_reading_or_overwriting_the_old_cursor(self):
        store = Store()
        first = datetime(2026, 11, 18, 3, 0, tzinfo=timezone.utc)
        def image(identity):
            return f'pages/image/png/{identity * 64}/document.webp'
        target, second, over_budget, legacy, rollback, deployed, unhinted = map(image, 'abcdef0')
        chapter_root = 'chapters/ebook/epub/' + 'a' * 64 + '/' + 'b' * 16
        nested = chapter_root + '/chapters/chapter-0001.xhtml'
        chapter_manifest = chapter_root + '/chapter-manifest.json'
        original = 'native/ebook/chm/' + 'b' * 64 + '/document.epub'
        pdf_original = 'objects/aa/' + 'a' * 64 + '/' + 'b' * 16 + '/document.pdf'
        chm_chapter = chapter_manifest.replace('/epub/', '/chm/')
        snapshot = 'reader-index/generations/' + 'f' * 32 + '/reader_assets.json.gz'
        managed_snapshot = 'reader-index/snapshots/' + 'f' * 64 + '/reader_assets.json.gz'
        control = 'reader-index/v3/candidates/' + 'c' * 64 + '.json'
        identity = {'current': 'live'}
        catalog = {'version': 1, 'kind': 'reader-catalog', 'current': {'generation': 'live'},
                   'generations': {'live': {'generation': 'live', 'status': 'current', 'references': []},
                       'rollback': {'generation': 'rollback', 'status': 'superseded',
                           'superseded_at': '2020-01-01T00:00:00Z', 'replacement_acks': graph.ACKED,
                           'references': [{'bucket': ASSETS, 'path': rollback}]}},
                   'retired_generations': {'f' * 32: {'replacement_acks': graph.ACKED,
                       'snapshot': {'bucket': ASSETS, 'path': snapshot}}}}
        store.put(ASSETS, collector.CATALOG, catalog)
        identity['digest'] = hashlib.sha256(store.read_bytes(ASSETS, collector.CATALOG)).hexdigest()
        store.put(ASSETS, graph.RETIREMENT_REF[1], {'kind': 'reader-v3-retirement', 'version': 1,
            'replacement_acks': graph.ACKED, 'retired_paths': [control], 'resources': []})
        store.put(ASSETS, 'reader-index/live-chapter.json', {'resources': [{'bucket': ASSETS, 'path': nested}]})
        assets = (target, second, over_budget, legacy, rollback, deployed, unhinted, original, snapshot,
                  managed_snapshot, chm_chapter, chapter_manifest, nested, control)
        for path in assets:
            store.put(ASSETS, path, b'fixture')
        store.put(PDF, pdf_original, b'original')
        hinted = [path for path in assets if collector.retirement.bundle_root(path) and path != unhinted]
        receipt = collector.retirement.record([{'bucket': ASSETS, 'path': path} for path in hinted]
            + [{'bucket': PDF, 'path': pdf_original}], [], 'b' * 32, 'catalog-replacement')
        store.put(ASSETS, *receipt)
        old_cursor = b'{"scope":"unreferenced","legacy":"must not be consulted"}'
        store.put(ASSETS, collector.retirement.CURSOR, old_cursor)
        state_path = 'reader-index/reader_gc_state.json'
        observations = {f'{ASSETS}:{path}': {'first_seen': '2020-01-01', 'first_seen_at': first.isoformat()}
                        for path in assets}
        observations[f'{ASSETS}:{legacy}'].pop('first_seen_at')
        store.put(ASSETS, state_path, {'version': 1, 'kind': 'reader-gc-state', 'orphans': observations})
        consumers = {'resources': [{'bucket': ASSETS, 'path': deployed}]}
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {'GITHUB_RUN_ID': '987'}):
            output = Path(directory) / 'report.json'
            argv = ['collector', '--scheduled-retired-assets', '--apply', '--grace-days', '1', '--limit', '2',
                    '--storage', 's3', '--output', str(output)]
            with patch('sys.argv', argv), patch('scripts.reader_gc_store.CollectionStore', return_value=store), \
                 patch.object(collector, 'assert_collector_context'), \
                 patch.object(collector, 'GitHubProducerFence', return_value=Mock(check=Mock(return_value={}))), \
                 patch.object(collector, 'observe_projections', return_value=(identity, consumers)), \
                 patch.object(collector, 'retire_catalog') as retire, \
                 patch.object(collector.retirement, 'pending_plan') as resume, \
                 patch.object(collector, 's3_target_modified', return_value=first) as modified:
                collector.main()
            retire.assert_not_called()
            resume.assert_not_called()
            self.assertEqual(modified.call_count, 4)  # two targets, checked again before delete
            result = json.loads(output.read_bytes())['collection']
        self.assertEqual(result['scope'], graph.SCHEDULED_SCOPE)
        self.assertEqual([item['path'] for item in result['targets']], [target, second])
        self.assertEqual(result['confirmed_deleted_objects'], 2)
        self.assertEqual(result['observations'], {'candidates': 4, 'past_grace': 3,
                                                 'persisted': True, 'recreated': 0})
        self.assertEqual(store.read_bytes(ASSETS, collector.retirement.CURSOR), old_cursor)
        self.assertEqual(graph.decode(store.read_bytes(ASSETS, collector.CATALOG)), catalog)
        for path in set(assets) - {target, second}:
            self.assertIn(path, store.objects[ASSETS])
        self.assertIn(pdf_original, store.objects[PDF])
        current = graph.read_gc_state(store)['orphans']
        self.assertEqual(current[f'{ASSETS}:{over_budget}']['first_seen_at'], first.isoformat())
        self.assertGreater(datetime.fromisoformat(current[f'{ASSETS}:{legacy}']['first_seen_at']), first)
        self.assertNotIn(f'{ASSETS}:{rollback}', current)
        self.assertNotIn(f'{ASSETS}:{deployed}', current)
        self.assertNotIn('first_seen_at', current[f'{ASSETS}:{chapter_manifest}'])

    def test_scheduled_plan_does_not_write_state_and_first_apply_only_marks(self):
        store = Store()
        path = 'pages/image/png/' + 'a' * 64 + '/document.webp'
        key = f'{ASSETS}:{path}'
        store.put(ASSETS, path, b'derivative')
        state_path = 'reader-index/reader_gc_state.json'
        store.put(ASSETS, state_path, {'version': 1, 'kind': 'reader-gc-state',
                                      'orphans': {key: {'first_seen': '2020-01-01'}}})
        original = store.read_bytes(ASSETS, state_path)
        reference = graph.ReferenceGraph(store)
        scanned = reference.build()
        args = {'scheduled': True, 'grace_days': 1, 'limit': 1,
                'retirement_roots': {(ASSETS, collector.retirement.bundle_root(path))}, 'target_modified': Mock()}
        with patch.object(store, 'delete') as delete, patch.object(collector, 'verify_graph_documents') as verify:
            planned = collector.collect(store, Mock(), reference, scanned, {}, **args)
            self.assertEqual(store.read_bytes(ASSETS, state_path), original)
            self.assertEqual(planned['planned_objects'], 0)
            self.assertEqual(planned['candidate_sample'], [key])
            self.assertEqual(planned['observations'], {'candidates': 1, 'past_grace': 0,
                                                      'persisted': False, 'recreated': 0})
            verify.assert_called_once_with(store, reference)
            verify.reset_mock()
            applied = collector.collect(store, Mock(), reference, scanned, {}, apply=True, **args)
            self.assertTrue(applied['observations']['persisted'])
            self.assertEqual(applied['confirmed_deleted_objects'], 0)
            verify.assert_called_once_with(store, reference)
            args['target_modified'].assert_not_called()
            delete.assert_not_called()
        self.assertIn('first_seen_at', graph.read_gc_state(store)['orphans'][key])

    def test_scheduled_unlimited_collects_all_eligible_objects_in_bounded_batches(self):
        store = Store()
        paths = [f'pages/image/png/{i:064x}/document.webp' for i in range(501)]
        first = datetime.now(timezone.utc) - timedelta(days=2)
        for path in paths:
            store.put(ASSETS, path, b'derivative')
        store.put(ASSETS, 'reader-index/reader_gc_state.json', {'version': 1, 'kind': 'reader-gc-state',
            'orphans': {f'{ASSETS}:{path}': {'first_seen': first.date().isoformat(),
                                           'first_seen_at': first.isoformat()} for path in paths}})
        reference = graph.ReferenceGraph(store)
        scanned = reference.build()
        roots = {(ASSETS, collector.retirement.bundle_root(path)) for path in paths}
        modified = Mock(return_value=first)
        with patch.object(store, 'delete', wraps=store.delete) as delete:
            result = collector.collect(store, Mock(), reference, scanned, {}, apply=True, scheduled=True,
                grace_days=1, limit=0, retirement_roots=roots, target_modified=modified)
        self.assertEqual([len(call.args[1]) for call in delete.call_args_list], [500, 1])
        self.assertEqual(modified.call_count, 2 * len(paths))
        self.assertEqual(result['confirmed_deleted_objects'], len(paths))
        self.assertTrue(result['complete'])
        self.assertTrue(set(paths).isdisjoint(store.objects[ASSETS]))

    def test_scheduled_recreated_target_waits_for_a_new_observation(self):
        store = Store()
        path = 'pages/image/png/' + 'a' * 64 + '/document.webp'
        store.put(ASSETS, path, b'recreated')
        first = datetime.now(timezone.utc) - timedelta(days=2)
        key = f'{ASSETS}:{path}'
        store.put(ASSETS, 'reader-index/reader_gc_state.json', {'version': 1, 'kind': 'reader-gc-state',
            'orphans': {key: {'first_seen': first.date().isoformat(), 'first_seen_at': first.isoformat()}}})
        reference = graph.ReferenceGraph(store)
        scanned = reference.build()
        with patch.object(store, 'delete') as delete:
            result = collector.collect(store, Mock(), reference, scanned, {}, apply=True, scheduled=True,
                grace_days=1, limit=1, retirement_roots={(ASSETS, collector.retirement.bundle_root(path))},
                target_modified=lambda *_: first + timedelta(seconds=1))
            delete.assert_not_called()
        self.assertEqual(result['planned_objects'], 0)
        self.assertGreater(datetime.fromisoformat(graph.read_gc_state(store)['orphans'][key]['first_seen_at']), first)

    def test_scheduled_target_modified_after_checkpoint_blocks_deletion(self):
        store = Store()
        path = 'pages/image/png/' + 'a' * 64 + '/document.webp'
        store.put(ASSETS, path, b'derivative')
        first = datetime.now(timezone.utc) - timedelta(days=2)
        store.put(ASSETS, 'reader-index/reader_gc_state.json', {'version': 1, 'kind': 'reader-gc-state',
            'orphans': {f'{ASSETS}:{path}': {'first_seen': first.date().isoformat(), 'first_seen_at': first.isoformat()}}})
        reference = graph.ReferenceGraph(store)
        scanned = reference.build()
        modified = Mock(side_effect=[first, datetime.now(timezone.utc)])
        with patch.object(store, 'delete') as delete, self.assertRaisesRegex(RuntimeError, 'changed after planning'):
            collector.collect(store, Mock(), reference, scanned, {}, apply=True, scheduled=True,
                grace_days=1, limit=1, retirement_roots={(ASSETS, collector.retirement.bundle_root(path))},
                target_modified=modified)
        delete.assert_not_called()

    def test_scheduled_cli_rejects_resume_and_out_of_policy_flags_before_store_access(self):
        base = ['collector', '--scheduled-retired-assets', '--apply', '--output', 'unused.json']
        valid = ['--storage', 's3', '--grace-days', '1', '--limit', '0']
        for args in (valid + ['--auto-resume'], valid + ['--resume-run', '123'],
                     valid + ['--retired-snapshots-only'], valid + ['--orphan-snapshots-only'],
                     valid + ['--retired-assets-only'],
                     valid + ['--limit', '-1'], valid + ['--grace-days', '0'],
                     valid + ['--storage', 'hub'], valid + ['--path-prefix', 'pages/image/']):
            with self.subTest(args=args), patch('sys.argv', base + args), \
                 patch.object(collector, 'assert_collector_context') as context, \
                 patch('sys.stderr'), self.assertRaises(SystemExit):
                collector.main()
            context.assert_not_called()

    def test_path_prefix_selects_only_normalized_directory_targets(self):
        image = (ASSETS, 'pages/image/jpg/' + 'a' * 64 + '/document.webp')
        manifest = (ASSETS, 'pages/image/jpg/' + 'a' * 64 + '/page-manifest.json')
        other = (ASSETS, 'chapters/ebook/epub/' + 'b' * 64 + '/chapter-manifest.json')
        graph_mock = Mock(files={ASSETS: {p for _, p in (image, manifest, other)}})
        eligible = {image, manifest, other}
        self.assertEqual(collector._select_targets(graph_mock, eligible, 0, None, True, 'pages/image/'),
                         sorted([image, manifest]))
        self.assertEqual(collector._select_targets(graph_mock, eligible, 1, None, True, 'pages/image/'),
                         [image])
        for invalid in ('../pages/image/', '/pages/image/', 'pages/image', 'pages//image/', 'pages/image/../'):
            with self.subTest(prefix=invalid), self.assertRaises(ValueError):
                collector._select_targets(graph_mock, eligible, 0, None, True, invalid)
        resume = {'reader_only': True, 'targets': [{'bucket': ASSETS, 'path': other[1]}],
                  'plan_sha256': hashlib.sha256(collector.encode([other])).hexdigest()}
        with self.assertRaisesRegex(ValueError, 'differs from requested path prefix'):
            collector._select_targets(graph_mock, eligible, 0, resume, True, 'pages/image/')

    def test_explicit_path_prefix_ignores_pending_broad_auto_resume_plan(self):
        from types import SimpleNamespace
        args = SimpleNamespace(auto_resume=True, resume_run='', path_prefix='pages/image/')
        with patch.object(collector.retirement, 'pending_plan', side_effect=AssertionError('must not load')):
            self.assertEqual(collector._load_resume_plan(Mock(), args, 'retired-assets'),
                             ('retired-assets', None))

    def test_nested_graph_documents_require_fresh_exact_versions(self):
        from types import SimpleNamespace
        key = (PDF, 'objects/source/reading-manifest.json')
        reference = SimpleNamespace(root_hashes={}, loaded_digests={key: 'a' * 64},
                                    fingerprints={key: ('etag', '"old"')})
        store = Mock(spec=['list_exact_versions'])
        store.list_exact_versions.return_value = {key[1]: '"old"'}
        collector.verify_graph_documents(store, reference)
        store.list_exact_versions.assert_called_with(PDF, {key[1]})
        for latest in ({}, {key[1]: '"new"'}, {key[1]: 'old'}, {key[1]: None}):
            with self.subTest(latest=latest):
                store.list_exact_versions.return_value = latest
                with self.assertRaisesRegex(RuntimeError, 'nested graph document'):
                    collector.verify_graph_documents(store, reference)
        reference.fingerprints[key] = ('sha256', 'a' * 64)
        store.list_exact_versions.return_value = {key[1]: '"old"'}
        with self.assertRaisesRegex(RuntimeError, 'nested graph document'):
            collector.verify_graph_documents(store, reference)

    def nested_manifest_fixture(self, adapter=Store, targets=1):
        store = adapter()
        manifest = 'objects/live/document-manifest.json'
        paths = [f'objects/orphan/{i}/document.pdf' for i in range(targets)]
        store.put(ASSETS, 'reader-index/pinned.json', {
            'resources': [{'bucket': PDF, 'path': manifest}]})
        store.put(PDF, manifest, {'kind': 'static-pdf-stream', 'resources': []})
        for path in paths:
            store.put(PDF, path, b'orphan')
        reference = graph.ReferenceGraph(store)
        report = reference.build()
        self.assertTrue(report['graph_complete'], report['blockers'])
        self.assertIn((PDF, manifest), reference.loaded_digests)
        self.assertNotIn((PDF, manifest), reference.root_hashes)
        self.assertEqual(report['buckets'][PDF]['candidates'], paths)
        return store, manifest, paths, reference, report

    def test_collect_rechecks_nested_documents_after_plan_checkpoint(self):
        for adapter in (Store, VersionedStore):
            for mutation in ('unchanged', 'changed', 'missing'):
                with self.subTest(adapter=adapter.__name__, mutation=mutation):
                    store, manifest, paths, reference, report = self.nested_manifest_fixture(adapter)
                    def checkpoint(result):
                        if result['batches']:
                            return
                        if mutation == 'changed':
                            store.put(PDF, manifest, {'kind': 'static-pdf-stream',
                                'resources': [{'bucket': PDF, 'path': paths[0]}]})
                        elif mutation == 'missing':
                            store.objects[PDF].pop(manifest, None)
                    with patch.object(store, 'delete', wraps=store.delete) as delete:
                        if mutation == 'unchanged':
                            result = collector.collect(store, Mock(), reference, report, {}, apply=True,
                                                       checkpoint=checkpoint)
                            self.assertTrue(result['complete'])
                            self.assertEqual(result['confirmed_deleted_objects'], 1)
                            delete.assert_called_once_with(PDF, paths)
                        else:
                            with self.assertRaises((RuntimeError, FileNotFoundError)):
                                collector.collect(store, Mock(), reference, report, {}, apply=True,
                                                  checkpoint=checkpoint)
                            delete.assert_not_called()
                            self.assertIn(paths[0], store.objects[PDF])

    def test_collect_rechecks_nested_documents_at_periodic_and_post_delete_barriers(self):
        for targets in (1, 2):
            with self.subTest(targets=targets):
                store, manifest, paths, reference, report = self.nested_manifest_fixture(targets=targets)
                clock = [0.0]
                snapshots = []
                original_delete = store.delete
                def delete_and_change(bucket, batch):
                    original_delete(bucket, batch)
                    store.put(PDF, manifest, {'kind': 'static-pdf-stream',
                        'resources': [{'bucket': PDF, 'path': paths[-1]}]})
                    clock[0] += 61
                with patch.object(store, 'delete', side_effect=delete_and_change) as delete, \
                     patch.object(collector.time, 'monotonic', side_effect=lambda: clock[0]):
                    with self.assertRaisesRegex(RuntimeError, 'nested graph document changed'):
                        collector.collect(store, Mock(), reference, report, {}, apply=True, batch_size=1,
                            checkpoint=lambda result: snapshots.append(json.loads(json.dumps(result))))
                delete.assert_called_once_with(PDF, paths[:1])
                if targets == 2:
                    self.assertIn(paths[1], store.objects[PDF])
                self.assertFalse(snapshots[-1]['complete'])
                self.assertEqual(snapshots[-1]['confirmed_deleted_objects'], 0)
                self.assertEqual([entry['status'] for entry in snapshots[-1]['batches']], ['accepted'])

    def test_root_recheck_discards_stale_nested_listing_versions(self):
        store = Store()
        root = 'reader-index/fixture.json'
        ref = graph.ReferenceGraph(store)
        ref.files = {PDF: {root}}
        raw = b'{"version":1}'
        ref.root_hashes = {(PDF, root): hashlib.sha256(raw).hexdigest()}
        ref.fingerprints = {(PDF, root): ('etag', '"old"')}
        store.root_etags = {PDF: {root: '"old"'}}
        store.digest = Mock(return_value=hashlib.sha256(b'{"version":2}').hexdigest())
        ref.list_roots = lambda bucket: {root}
        with self.assertRaisesRegex(RuntimeError, 'root changed before deletion'):
            collector.verify_roots(store, ref)
        store.digest.assert_called_once_with(PDF, root)

    def test_complete_deployed_projection_is_required_before_catalog_retirement(self):
        store = Store()
        sidecar = {'v': 1, 'f': {'book': {'p': 'objects/live/document.pdf', 'b': PDF}}}
        store.put(ASSETS, SIDECAR, sidecar)
        catalog, generation = reader_lifecycle.catalog_generation(sidecar)
        store.put(ASSETS, collector.CATALOG, catalog)
        client = Mock()
        client.get.return_value.content = json.dumps(sidecar).encode()
        with patch.object(collector, 'current', return_value=(None, {'files': {}})):
            identity, consumers = collector.observe_projections(store, client)
            self.assertEqual(set(consumers['receipts']), {'hf', 'pages'})
            self.assertEqual(identity['current'], generation)
            self.assertRegex(identity['digest'], r'^[0-9a-f]{64}$')
            view, report = collector.retire_catalog(store, identity, consumers, 0, apply=True)
            self.assertEqual(list(view['generations']), [generation])
            self.assertNotIn('references', view['generations'][generation])
            full = json.loads(store.read_bytes(ASSETS, collector.CATALOG))
            self.assertEqual(full['generations'][generation]['references'], catalog['generations'][generation]['references'])
            self.assertEqual(report['current'], generation)
            self.assertEqual(report['after_generations'], 1)
            client.get.return_value.content = json.dumps({'v': 1, 'f': {}}).encode()
            with self.assertRaisesRegex(ValueError, 'complete sidecar'):
                collector.observe_projections(store, client)

    def test_partial_batch_failure_is_journaled_without_claiming_verified_deletion(self):
        store = Store()
        for number in range(2):
            store.put(PDF, f'objects/orphan/{number}/document.pdf', b'orphan')
        reference = graph.ReferenceGraph(store)
        report = reference.build()
        snapshots = []
        delete = store.delete
        calls = 0
        def failing_delete(bucket, paths):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise RuntimeError('partial mutation failure')
            delete(bucket, paths)
        with patch.object(store, 'delete', side_effect=failing_delete):
            with self.assertRaisesRegex(RuntimeError, 'partial mutation'):
                collector.collect(store, Mock(), reference, report, {}, apply=True, batch_size=1,
                    checkpoint=lambda result: snapshots.append(json.loads(json.dumps(result))))
        self.assertEqual(snapshots[-1]['confirmed_deleted_objects'], 0)
        self.assertEqual([batch['status'] for batch in snapshots[-1]['batches']],
                         ['accepted', 'submitted'])

    def test_zero_day_retirement_preserves_current_unacked_and_handoff_tombstone(self):
        catalog = {'version': 1, 'kind': 'reader-catalog', 'current': {'generation': 'new'},
                   'generations': {
                       'new': {'generation': 'new', 'status': 'current'},
                       'old': {'generation': 'old', 'status': 'superseded',
                               'superseded_at': '2026-10-10T00:00:00+00:00',
                               'references': [{'path': 'objects/old/content'}],
                               'replacement_acks': {'hf': True, 'pages': True}},
                       'pending': {'generation': 'pending', 'status': 'superseded',
                                   'superseded_at': '2026-10-10T00:00:00+00:00'}}}
        trimmed = reader_lifecycle.compact_catalog(catalog, 'new',
            datetime(2026, 10, 10, 0, 1, tzinfo=timezone.utc), 0)
        self.assertEqual(set(trimmed['generations']), {'new', 'pending'})
        self.assertNotIn('references', trimmed['retired_generations']['old'])
        store = Store()
        store.put(ASSETS, collector.CATALOG, trimmed)
        store.put(ASSETS, 'reader-index/processing/released.json', {
            'kind': 'reader-processing-roots', 'status': 'released', 'generation': 'old',
            'resources': [{'bucket': PDF, 'root': 'objects/old'}]})
        store.put(PDF, 'objects/old/content', b'old')
        scanned = graph.ReferenceGraph(store).build()
        self.assertTrue(scanned['graph_complete'], scanned['blockers'])
        self.assertIn('objects/old/content', scanned['buckets'][PDF]['candidates'])
        sidecar = {'v': 1, 'f': {}}
        current_catalog, _ = reader_lifecycle.catalog_generation(sidecar)
        current_catalog['retired_generations'] = trimmed['retired_generations']
        advanced, _ = reader_lifecycle.catalog_generation({'v': 1, 'f': {'changed': {'s': 4}}}, current_catalog)
        self.assertEqual(advanced['retired_generations'], trimmed['retired_generations'])

    def test_streaming_preserves_qualified_references_and_exact_wire_hash(self):
        payload = {'files': {'book': {'pages': {'1': {'text': 'x' * 10000,
                   'text_spans': [{'box': [0, 0, 1, 1]}], 'layout': {'writing_mode': 'ltr'},
                   'raw_resource': {'bucket': PDF, 'path': 'objects/raw/page.json.gz'}}}}},
                   'components': {'text': 'ready', 'document': 'ready'}}
        for compressed in (False, True):
            wire = json.dumps(payload).encode()
            wire = gzip.compress(wire) if compressed else wire
            parsed, digest = graph_json((wire[n:n + 7] for n in range(0, len(wire), 7)), compressed)
            self.assertEqual(digest, hashlib.sha256(wire).hexdigest())
            page = parsed['files']['book']['pages']['1']
            self.assertEqual(page, {'raw_resource': payload['files']['book']['pages']['1']['raw_resource']})
            self.assertEqual(parsed['components']['document'], 'ready')
            self.assertEqual(parsed['components']['text'], 'ready')
        with self.assertRaises(Exception):
            graph_json([b'{"files":{'])

    def test_zero_day_collects_unreferenced_bytes_without_touching_live_or_uploading_objects(self):
        store = Store()
        store.put(ASSETS, SIDECAR, {'v': 1, 'f': {'book': {'p': 'objects/live/document.pdf', 'b': PDF}}})
        store.put(PDF, 'objects/live/document.pdf', b'live')
        store.put(PDF, 'objects/orphan/document.pdf', b'orphan')
        store.put(INPUT, 'objects/uploading/page.png', b'input')
        store.put(ASSETS, 'reader-index/processing/live.json', {
            'kind': 'reader-processing-roots', 'status': 'uploaded',
            'resources': [{'bucket': INPUT, 'root': 'objects/uploading'}]})
        reference = graph.ReferenceGraph(store)
        report = reference.build()
        deleted = collector.collect(store, Mock(), reference, report, {}, apply=True, grace_days=0)
        self.assertEqual(deleted['confirmed_deleted_objects'], 1)
        self.assertEqual(deleted['confirmed_deleted_bytes'], 6)
        self.assertEqual(store.objects[PDF]['objects/live/document.pdf'], b'live')
        self.assertEqual(store.objects[INPUT]['objects/uploading/page.png'], b'input')
        self.assertNotIn('objects/orphan/document.pdf', store.objects[PDF])

    def test_root_change_or_unpaused_producer_blocks_deletion(self):
        for producer_changes in (False, True):
            with self.subTest(producer_changes=producer_changes):
                store = Store()
                store.put(PDF, 'objects/orphan/document.pdf', b'orphan')
                reference = graph.ReferenceGraph(store)
                report = reference.build()
                fence = Mock()
                if producer_changes:
                    fence.check.side_effect = [None, RuntimeError('producer resumed')]
                else:
                    store.put(ASSETS, SIDECAR, {'v': 1, 'f': {'now-live': {'p': 'objects/orphan/document.pdf', 'b': PDF}}})
                with self.assertRaises(RuntimeError):
                    collector.collect(store, fence, reference, report, {}, apply=True)
                self.assertIn('objects/orphan/document.pdf', store.objects[PDF])

    def test_incomplete_graph_and_unverified_delete_do_not_claim_reclamation(self):
        store = Store()
        store.put(PDF, 'objects/orphan/document.pdf', b'orphan')
        reference = graph.ReferenceGraph(store)
        report = reference.build()
        with self.assertRaises(RuntimeError):
            collector.collect(store, Mock(), reference, {**report, 'graph_complete': False}, {}, apply=True)
        with patch.object(store, 'delete', return_value=None):
            with self.assertRaisesRegex(RuntimeError, 'readback'):
                collector.collect(store, Mock(), reference, report, {}, apply=True)

    def test_current_snapshot_is_kept_and_only_retired_snapshots_are_deleted(self):
        store = Store()
        old_id = 'a' * 32
        old = f'reader-index/generations/{old_id}/reader_assets.json.gz'
        live = 'reader-index/generations/' + 'b' * 32 + '/reader_assets.json.gz'
        catalog = {'retired_generations': {old_id: {'snapshot': {'bucket': ASSETS, 'path': old},
                    'replacement_acks': {'hf': True, 'pages': True}}}}
        store.put(ASSETS, old, b'old')
        store.put(ASSETS, live, b'live')
        store.put(ASSETS, 'reader-index/pinned.json', {'resources': [{'bucket': ASSETS, 'path': live}]})
        reference = graph.ReferenceGraph(store)
        report = reference.build()
        # A caller-provided tombstone alone does not authorize this exception.
        result = collector.collect(store, Mock(), reference, report, catalog, apply=True)
        self.assertEqual(result['confirmed_deleted_objects'], 0)
        self.assertIn(old, store.objects[ASSETS])
        store.put(ASSETS, collector.CATALOG, {**catalog, 'version': 1, 'kind': 'reader-catalog',
                  'current': {'generation': 'b'*32}, 'generations': {'b'*32: {'status': 'current'}}})
        reference = graph.ReferenceGraph(store)
        report = reference.build()
        result = collector.collect(store, Mock(), reference, report, catalog, apply=True)
        self.assertEqual(result['confirmed_deleted_objects'], 1)
        self.assertNotIn(old, store.objects[ASSETS])
        self.assertIn(live, store.objects[ASSETS])

    def test_snapshot_retirement_verifies_identity_and_keeps_current(self):
        store = Store()
        def snapshot(generation, content):
            path = f'reader-index/generations/{generation}/reader_assets.json.gz'
            raw = gzip.compress(content)
            store.objects[ASSETS][path] = raw
            return {'bucket': ASSETS, 'path': path, 'bytes': len(raw),
                    'sha256': hashlib.sha256(raw).hexdigest()}
        old, live = 'a' * 32, 'b' * 32
        old_ref, live_ref = snapshot(old, b'old'), snapshot(live, b'live')
        catalog = {'version': 1, 'kind': 'reader-catalog', 'current': {'generation': live},
            'generations': {live: {'snapshot': live_ref}}, 'retired_generations': {
                old: {'snapshot': old_ref, 'replacement_acks': {'hf': True, 'pages': True}}}}
        store.put(ASSETS, collector.CATALOG, catalog)
        view, _ = collector.retire_catalog(store, collector.catalog_identity(store), {}, 0, apply=False)
        with patch.object(collector, 'MAX_FULL_SNAPSHOT_CATALOG_BYTES', 1):
            result = collector.collect_retired_snapshots(store, Mock(), view, apply=True)
        self.assertEqual(result['confirmed_deleted_objects'], 1)
        self.assertEqual(result['confirmed_deleted_bytes'], old_ref['bytes'])
        self.assertIn(live_ref['path'], store.objects[ASSETS])
        self.assertNotIn(old_ref['path'], store.objects[ASSETS])

    def test_snapshot_retirement_includes_v3_content_snapshot_for_retired_generation(self):
        store = Store()
        old, live = 'a' * 32, 'b' * 32
        old_raw = gzip.compress(b'{"v":1,"f":{"old":{}}}')
        live_raw = gzip.compress(b'{"v":1,"f":{"live":{}}}')
        old_sha = hashlib.sha256(old_raw).hexdigest()
        live_sha = hashlib.sha256(live_raw).hexdigest()
        old_path = f'reader-index/generations/{old}/reader_assets.json.gz'
        live_path = f'reader-index/generations/{live}/reader_assets.json.gz'
        old_v3 = f'reader-index/snapshots/{old_sha}/reader_assets.json.gz'
        live_v3 = f'reader-index/snapshots/{live_sha}/reader_assets.json.gz'
        store.objects[ASSETS][old_v3] = old_raw
        store.objects[ASSETS][live_path] = live_raw
        store.objects[ASSETS][live_v3] = live_raw
        old_snapshot = {'bucket': ASSETS, 'path': old_path, 'bytes': len(old_raw), 'sha256': old_sha}
        live_snapshot = {'bucket': ASSETS, 'path': live_path, 'bytes': len(live_raw), 'sha256': live_sha}
        catalog = {'version': 1, 'kind': 'reader-catalog', 'current': {'generation': live},
                   'generations': {live: {'snapshot': live_snapshot}}, 'retired_generations': {
                       old: {'snapshot': old_snapshot, 'replacement_acks': {'hf': True, 'pages': True}}}}
        store.put(ASSETS, collector.CATALOG, catalog)
        checkpoints = []
        result = collector.collect_retired_snapshots(store, Mock(), catalog, apply=True,
            checkpoint=lambda report: checkpoints.append(json.loads(collector.encode(report))))
        self.assertEqual(result['confirmed_deleted_objects'], 1)
        self.assertEqual(result['confirmed_deleted_bytes'], len(old_raw))
        self.assertEqual(result['plan_sha256'],
            hashlib.sha256(collector.encode(sorted([(ASSETS, old_v3)]))).hexdigest())
        self.assertTrue(all('plan_sha256' in entry for entry in checkpoints))
        self.assertNotIn(old_v3, store.objects[ASSETS])
        self.assertIn(live_v3, store.objects[ASSETS])
        self.assertIn(live_path, store.objects[ASSETS])

    def test_orphan_snapshot_scope_deletes_only_unreferenced_content_snapshots(self):
        store = Store()
        def snapshot(content):
            raw = gzip.compress(content)
            sha = hashlib.sha256(raw).hexdigest()
            path = f'reader-index/snapshots/{sha}/reader_assets.json.gz'
            store.objects[ASSETS][path] = raw
            return path, raw
        orphan, orphan_raw = snapshot(b'{"v":1,"f":{"orphan":{}}}')
        referenced, referenced_raw = snapshot(b'{"v":1,"f":{"referenced":{}}}')
        catalog = {'version': 1, 'kind': 'reader-catalog', 'current': {'generation': 'c' * 32},
                   'generations': {'c' * 32: {'status': 'current'}}, 'retired_generations': {}}
        store.put(ASSETS, collector.CATALOG, catalog)
        store.put(ASSETS, 'reader-index/retained-test.json',
                  {'resources': [{'bucket': ASSETS, 'path': referenced}]})
        result = collector.collect_orphan_snapshots(store, Mock(), catalog, apply=True)
        self.assertEqual(result['scope'], 'orphan-catalog-snapshots')
        self.assertEqual(result['planned_objects'], 1)
        self.assertEqual(result['confirmed_deleted_objects'], 1)
        self.assertEqual(result['confirmed_deleted_bytes'], len(orphan_raw))
        self.assertEqual(result['plan_sha256'],
                         hashlib.sha256(collector.encode(sorted([(ASSETS, orphan)]))).hexdigest())
        self.assertNotIn(orphan, store.objects[ASSETS])
        self.assertIn(referenced, store.objects[ASSETS])
        self.assertEqual(store.objects[ASSETS][referenced], referenced_raw)

    def test_orphan_snapshot_scope_rejects_checksum_mismatch_without_deletion(self):
        store = Store()
        raw = gzip.compress(b'{"v":1,"f":{}}')
        path = 'reader-index/snapshots/' + 'a' * 64 + '/reader_assets.json.gz'
        store.objects[ASSETS][path] = raw
        catalog = {'version': 1, 'kind': 'reader-catalog', 'current': {'generation': 'c' * 32},
                   'generations': {'c' * 32: {'status': 'current'}}, 'retired_generations': {}}
        store.put(ASSETS, collector.CATALOG, catalog)
        with self.assertRaisesRegex(ValueError, 'checksum'):
            collector.collect_orphan_snapshots(store, Mock(), catalog, apply=False)
        self.assertIn(path, store.objects[ASSETS])

    def test_numeric_acks_cannot_release_withdrawal_snapshot(self):
        store = Store(); old, current = 'a' * 32, 'b' * 32
        def snapshot(g):
            p = f'reader-index/generations/{g}/reader_assets.json.gz'
            raw = gzip.compress(b'{"v":1,"f":{}}')
            store.objects[ASSETS][p] = raw
            return dict(bucket=ASSETS, path=p, bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        old_ref, current_ref = snapshot(old), snapshot(current)
        catalog = {'version': 1, 'kind': 'reader-catalog', 'current': {'generation': current},
                   'generations': {current: {'status': 'current', 'snapshot': current_ref}},
                   'retired_generations': {old: {'withdrawal_reset_id': 'reset', 'snapshot': old_ref,
                       'replacement_generation': current, 'replacement_acks': {'hf': 1, 'pages': 1}}}}
        store.put(ASSETS, collector.CATALOG, catalog)
        reference = graph.ReferenceGraph(store); scan = reference.build()
        self.assertIn((ASSETS, old_ref['path']), reference.references)
        self.assertFalse(reference.handoff_resolved(old))
        for result in (collector.collect(store, Mock(), reference, scan, catalog, apply=True),
                       collector.collect_retired_snapshots(store, Mock(), catalog, apply=True)):
            self.assertEqual(result['confirmed_deleted_objects'], 0)
        self.assertIn(old_ref['path'], store.objects[ASSETS])

    def test_snapshot_tier_respects_another_live_root(self):
        store = Store()
        old, current = 'a' * 32, 'b' * 32
        def snapshot(generation):
            path = f'reader-index/generations/{generation}/reader_assets.json.gz'
            raw = gzip.compress(b'{"v":1,"f":{}}')
            store.objects[ASSETS][path] = raw
            return {'bucket': ASSETS, 'path': path, 'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}
        old_ref, current_ref = snapshot(old), snapshot(current)
        catalog = {'version': 1, 'kind': 'reader-catalog', 'current': {'generation': current},
                   'generations': {current: {'snapshot': current_ref}}, 'retired_generations': {
                       old: {'snapshot': old_ref, 'replacement_acks': {'hf': True, 'pages': True}}}}
        store.put(ASSETS, collector.CATALOG, catalog)
        store.put(ASSETS, 'reader-index/retained-review.json', {'resources': [old_ref]})
        result = collector.collect_retired_snapshots(store, Mock(), catalog, apply=True)
        self.assertEqual(result['confirmed_deleted_objects'], 0)
        self.assertIn(old_ref['path'], store.objects[ASSETS])

    def test_planned_primary_is_not_an_uploaded_dependency_but_real_candidate_is(self):
        store = Store()
        store.put(ASSETS, 'reader-index/v3/automation.json', {'version': 1,
            'kind': 'reader-v3-automation', 'tasks': {'one': {'spec': {
                'primary_source': {'repo': 'VoiceOfML/test', 'path': 'original.pdf'},
                'primary': {'bucket': PDF, 'path': 'objects/planned/document.pdf'}}}}, 'days': {}})
        scanned = graph.ReferenceGraph(store).build()
        self.assertTrue(scanned['graph_complete'], scanned['blockers'])
        store.put(ASSETS, 'reader-index/candidate.json', {'resources': [
            {'bucket': PDF, 'path': 'objects/actual/reading-manifest.json'}]})
        self.assertFalse(graph.ReferenceGraph(store).build()['graph_complete'])

    def test_fence_rejects_enabled_workflow_and_running_jobs_across_all_lanes(self):
        path = '.github/workflows/pdf-account-worker.yml'
        def api(endpoint):
            if '/actions/workflows?' in endpoint:
                return [{'total_count': 1, 'workflows': [{'id': 1, 'path': path, 'state': 'disabled_manually'}]}]
            if '/actions/runs?status=' in endpoint:
                return [{'total_count': 0, 'workflow_runs': []}]
            raise AssertionError(endpoint)
        self.assertEqual(len(GitHubProducerFence(api).check()['repositories']), len(producer_repositories()))
        def enabled(endpoint):
            pages = api(endpoint)
            if '/actions/workflows?' in endpoint:
                pages[0]['workflows'][0]['state'] = 'active'
            return pages
        with self.assertRaisesRegex(RuntimeError, 'not paused'):
            GitHubProducerFence(enabled).check()
        def running(endpoint):
            pages = api(endpoint)
            if 'status=in_progress&' in endpoint:
                repo = '/'.join(endpoint.split('/')[1:3])
                pages[0].update(total_count=1, workflow_runs=[{'id': 7, 'workflow_id': 1, 'path': path,
                                                               'status': 'in_progress', 'run_attempt': 1,
                                                               'repository': {'full_name': repo}}])
            return pages
        with self.assertRaisesRegex(RuntimeError, 'not drained'):
            GitHubProducerFence(running).check()
        with patch.dict('os.environ', {}, clear=True):
            with self.assertRaises(RuntimeError):
                assert_collector_context()

    def test_retired_repositories_stay_in_the_producer_fence(self):
        # Historical accounts can still own queued jobs, but no size-routing
        # matrix is needed to ensure isolation covers them.
        config = {'publisher_repository': 'anftm/pipeline',
                  'repositories': ['anftm/pipeline', 'vomebook/pdf-pipeline', 'alicetran68/pipeline']}
        with patch('scripts.reader_gc_fence.load_config', return_value=config):
            self.assertIn('alicetran68/pipeline', producer_repositories())
            self.assertIn('vomebook/pdf-pipeline', producer_repositories())

    def test_deletion_always_requires_the_complete_four_bucket_closure(self):
        for reader_only in (False, True):
            for missing in graph.EXTERNAL_REFERENCE_BUCKETS:
                with self.subTest(reader_only=reader_only, missing=missing):
                    store = Store()
                    store.put(PDF, 'objects/orphan/document.pdf', b'orphan')
                    reference = graph.ReferenceGraph(store)
                    report = reference.build()
                    del reference.files[missing]
                    with patch.object(store, 'delete') as delete:
                        with self.assertRaisesRegex(RuntimeError, 'four-bucket'):
                            collector.collect(store, Mock(), reference, report, {},
                                              apply=True, reader_only=reader_only)
                        delete.assert_not_called()

    def test_external_buckets_never_become_targets_even_when_reader_only_is_false(self):
        for reader_only in (False, True):
            for apply in (False, True):
                with self.subTest(reader_only=reader_only, apply=apply):
                    store = Store()
                    ccrd = graph.ccrd_lifecycle.BUCKET
                    store.put(INPUT, 'objects/orphan/page.png', b'archive')
                    store.put(ccrd, 'text/objects/orphan.txt', b'ocr text')
                    for bucket in graph.READER_BUCKETS:
                        store.put(bucket, 'objects/orphan/document.pdf', b'orphan')
                    external_before = {b: dict(store.objects[b]) for b in graph.EXTERNAL_REFERENCE_BUCKETS}
                    reference = graph.ReferenceGraph(store)
                    report = reference.build()
                    self.assertTrue(report['graph_complete'], report['blockers'])
                    with patch.object(store, 'delete', wraps=store.delete) as delete:
                        result = collector.collect(store, Mock(), reference, report, {},
                            apply=apply, reader_only=reader_only, workers=2, batch_size=1)
                    self.assertEqual({t['bucket'] for t in result['targets']}, set(graph.READER_BUCKETS))
                    self.assertEqual(result['planned_objects'], len(graph.READER_BUCKETS))
                    self.assertEqual(result['excluded_other_bucket_candidates'], 2)
                    self.assertEqual(result['confirmed_deleted_objects'],
                                     len(graph.READER_BUCKETS) if apply else 0)
                    self.assertEqual({c.args[0] for c in delete.call_args_list},
                                     set(graph.READER_BUCKETS) if apply else set())
                    for bucket, before in external_before.items():
                        self.assertEqual(store.objects[bucket], before)

    def test_external_roots_keep_reader_targets_and_are_rechecked_before_deletion(self):
        for reader_only in (False, True):
            for owner in graph.EXTERNAL_REFERENCE_BUCKETS:
                for changed in (False, True):
                    with self.subTest(reader_only=reader_only, owner=owner, changed=changed):
                        store = Store()
                        path = 'objects/live/document.pdf'
                        orphan = 'objects/orphan/document.pdf'
                        store.put(PDF, path, b'live')
                        store.put(PDF, orphan, b'orphan')
                        ref = {'bucket': PDF, 'path': path, 'bytes': 4,
                               'sha256': hashlib.sha256(b'live').hexdigest(), 'role': 'runtime'}
                        root = ('control/reader-pin.json' if owner == graph.ccrd_lifecycle.BUCKET
                                else 'reader-index/reader-pin.json')
                        payload = {'version': 1, 'kind': 'ccrd-ocr-retention', 'resources': [ref]}
                        store.put(owner, root, payload)
                        reference = graph.ReferenceGraph(store)
                        report = reference.build()
                        self.assertTrue(report['graph_complete'], report['blockers'])
                        self.assertIn((PDF, path), reference.references)
                        if changed:
                            store.put(owner, root, {**payload, 'resources': []})
                        with patch.object(store, 'delete', wraps=store.delete) as delete:
                            if changed:
                                with self.assertRaisesRegex(RuntimeError, 'root changed'):
                                    collector.collect(store, Mock(), reference, report, {},
                                                      apply=True, reader_only=reader_only)
                                delete.assert_not_called()
                            else:
                                result = collector.collect(store, Mock(), reference, report, {},
                                                           apply=True, reader_only=reader_only)
                                self.assertEqual(result['confirmed_deleted_objects'], 1)
                                delete.assert_called_once_with(PDF, [orphan])
                        self.assertEqual(store.objects[PDF][path], b'live')

    def test_old_resume_external_targets_are_rejected_even_if_already_missing(self):
        for reader_only in (False, True):
            for bucket in (*graph.EXTERNAL_REFERENCE_BUCKETS, 'other/search-metadata'):
                for present in (False, True):
                    for apply in (False, True):
                        with self.subTest(reader_only=reader_only, bucket=bucket, present=present, apply=apply):
                            store = Store()
                            path = 'text/objects/orphan.txt' if bucket == graph.ccrd_lifecycle.BUCKET else 'objects/orphan.png'
                            store.objects.setdefault(bucket, {})
                            if present:
                                store.put(bucket, path, b'external')
                            store.put(PDF, 'objects/orphan.pdf', b'reader')
                            reference = graph.ReferenceGraph(store)
                            report = reference.build()
                            targets = sorted([(bucket, path), (PDF, 'objects/orphan.pdf')])
                            plan = {'reader_only': reader_only,
                                    'targets': [{'bucket': b, 'path': p} for b, p in targets],
                                    'plan_sha256': hashlib.sha256(collector.encode(targets)).hexdigest()}
                            with patch.object(store, 'delete') as delete, patch.object(store, 'put_json') as write:
                                with self.assertRaisesRegex(ValueError, 'outside Reader ownership'):
                                    collector.collect(store, Mock(), reference, report, {},
                                        apply=apply, reader_only=reader_only, resume=plan)
                                delete.assert_not_called()
                                write.assert_not_called()

    def test_workflow_defaults_to_reader_only_and_rejects_false_apply(self):
        workflow = yaml.safe_load((Path(__file__).resolve().parents[1] /
            '.github/workflows/reader-gc-collect.yml').read_text())
        inputs = workflow.get('on', workflow.get(True))['workflow_dispatch']['inputs']
        self.assertIs(inputs['reader_only']['default'], True)
        step = next(s for s in workflow['jobs']['collect']['steps'] if 'READER_ONLY' in s.get('env', {}))
        for scope in ('unreferenced', 'retired-assets', 'retired-catalog-snapshots', 'orphan-catalog-snapshots'):
            with self.subTest(scope=scope):
                result = subprocess.run(['bash', '-eu', '-c',
                    'python() { echo unexpected-collector-invocation; };\n' + step['run']],
                    env={**os.environ, 'APPLY': 'true', 'READER_ONLY': 'false',
                         'GRACE_DAYS': '0', 'LIMIT': '0', 'SCOPE': scope},
                    capture_output=True, text=True)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn('requires reader_only=true', result.stderr)
                self.assertNotIn('unexpected-collector-invocation', result.stdout)

    def test_retired_v3_and_processing_roots_are_collected(self):
        store = Store()
        generation = "a" * 64
        retired = [f"reader-index/v3/promotions/{generation}.json",
                   f"reader-index/v3/generations/{generation}/catalog.json",
                   "reader-index/processing/v3-" + "b" * 32 + ".json"]
        for path in retired:
            store.put(ASSETS, path, {"kind": "reader-v3-history", "generation": generation})
        store.put(ASSETS, 'reader-index/v3/retirement.json', {
            'version': 1, 'kind': 'reader-v3-retirement', 'resources': [],
            'retired_paths': retired, 'replacement_acks': {'hf': True, 'pages': True}})
        reference = graph.ReferenceGraph(store)
        report = reference.build()
        self.assertTrue(report['graph_complete'], report['blockers'])
        result = collector.collect(store, Mock(), reference, report, {}, apply=True)
        self.assertEqual(result['confirmed_deleted_objects'], len(retired))
        for path in retired:
            self.assertNotIn(path, store.objects[ASSETS])

    def test_collection_plan_is_journaled_before_the_first_delete(self):
        store = Store()
        store.put(PDF, 'objects/orphan/document.pdf', b'orphan')
        reference = graph.ReferenceGraph(store)
        report = reference.build()
        journals = []
        collector.collect(store, Mock(), reference, report, {}, apply=True,
                          checkpoint=lambda value: journals.append(json.loads(json.dumps(value))))
        self.assertEqual(journals[0]['targets'],
                         [{'bucket': PDF, 'path': 'objects/orphan/document.pdf'}])
        self.assertTrue(journals[0]['plan_sha256'])
        self.assertNotIn('objects/orphan/document.pdf', store.objects[PDF])

    def test_many_batches_reuse_fence_window_and_resume_with_fresh_references(self):
        store = Store()
        for i in range(20):
            store.put(PDF, f'objects/orphan/{i}.pdf', b'page')
        reference = graph.ReferenceGraph(store)
        scanned = reference.build()
        fence = Mock()
        snapshots = []
        deleted = collector.collect(store, fence, reference, scanned, {}, apply=True, batch_size=1,
            checkpoint=lambda value: snapshots.append(json.loads(json.dumps(value))))
        self.assertEqual(deleted['confirmed_deleted_objects'], 20)
        self.assertLess(fence.check.call_count, 8)
        # An interrupted transfer can have removed some original targets. A new
        # reference to any surviving target must veto the old saved plan.
        old_plan = snapshots[0]
        store.put(PDF, 'objects/orphan/1.pdf', b'page')
        store.put(ASSETS, SIDECAR, {'v': 1, 'f': {'book': {'b': PDF, 'p': 'objects/orphan/1.pdf'}}})
        reference = graph.ReferenceGraph(store)
        scanned = reference.build()
        with self.assertRaisesRegex(RuntimeError, 'no longer eligible'):
            collector.collect(store, Mock(), reference, scanned, {}, apply=True, resume=old_plan)
        self.assertIn('objects/orphan/1.pdf', store.objects[PDF])

    def test_resuming_partial_plan_keeps_original_counts_and_verifies_missing_targets(self):
        store = Store()
        for i in range(3):
            store.put(PDF, f'objects/orphan/{i}.pdf', b'page')
        reference = graph.ReferenceGraph(store)
        scanned = reference.build()
        plan = collector.collect(store, Mock(), reference, scanned, {}, apply=False)
        store.delete(PDF, ['objects/orphan/0.pdf'])
        reference = graph.ReferenceGraph(store)
        scanned = reference.build()
        result = collector.collect(store, Mock(), reference, scanned, {}, apply=True, resume=plan, workers=2)
        self.assertEqual(result['confirmed_deleted_objects'], 3)
        self.assertEqual(result['confirmed_deleted_bytes'], 12)
        self.assertTrue(result['deleted_bytes_complete'])

    def test_resuming_partial_plan_accepts_already_missing_retired_processing_target(self):
        store = Store()
        sidecar = {'v': 1, 'f': {}}
        catalog, generation = reader_lifecycle.catalog_generation(sidecar)
        store.put(ASSETS, collector.CATALOG, catalog)
        record = 'reader-index/processing/released.json'
        store.put(ASSETS, record, {'kind': 'reader-processing-roots', 'status': 'released',
            'generation': generation, 'operation': 'upload',
            'resources': [{'bucket': ASSETS, 'root': 'documents/text/txt/orphan'}]})
        reference = graph.ReferenceGraph(store)
        scanned = reference.build()
        plan = collector.collect(store, Mock(), reference, scanned, {}, apply=False)
        self.assertIn(record, [t['path'] for t in plan['targets']])
        store.delete(ASSETS, [record])
        reference = graph.ReferenceGraph(store)
        scanned = reference.build()
        self.assertTrue(scanned['graph_complete'], scanned['blockers'])
        with patch.object(store, 'delete') as delete:
            result = collector.collect(store, Mock(), reference, scanned, {}, apply=True, resume=plan)
        self.assertEqual(result['confirmed_deleted_objects'], 1)
        self.assertTrue(result['applied'])
        delete.assert_not_called()

    def test_all_format_successful_processing_handoffs_retire_but_failed_and_open_stay(self):
        store = Store()
        sidecar = {'v': 1, 'f': {}}
        catalog, generation = reader_lifecycle.catalog_generation(sidecar)
        store.put(ASSETS, collector.CATALOG, catalog)
        roots = ['pages/image/tif/a', 'chapters/ebook/epub/b', 'documents/text/txt/c', 'documents/html/doc/d']
        records = []
        for i, root in enumerate(roots):
            path = f'reader-index/processing/{i}.json'
            store.put(ASSETS, path, {'kind': 'reader-processing-roots', 'status': 'released',
                'generation': generation, 'operation': 'upload', 'resources': [{'bucket': ASSETS, 'root': root}]})
            records.append(path)
        for status in ['processing', 'uploaded', 'failed']:
            store.put(ASSETS, f'reader-index/processing/{status}.json', {
                'kind': 'reader-processing-roots', 'status': status,
                'resources': [{'bucket': ASSETS, 'root': 'documents/text/txt/protected'}]})
        store.put(ASSETS, 'documents/text/txt/protected/document.txt', b'protected')
        reference = graph.ReferenceGraph(store)
        scanned = reference.build()
        self.assertTrue(scanned['graph_complete'], scanned['blockers'])
        result = collector.collect(store, Mock(), reference, scanned, {}, apply=True, batch_size=1)
        self.assertEqual(result['confirmed_deleted_objects'], 4)
        self.assertEqual({e['path'] for e in result['processing_retirements']}, set(records))
        self.assertIn('documents/text/txt/protected/document.txt', store.objects[ASSETS])
        for status in ['processing', 'uploaded', 'failed']:
            self.assertIn(f'reader-index/processing/{status}.json', store.objects[ASSETS])

    def test_canonical_processing_owner_survives_collection_and_next_publish(self):
        store = Store()
        catalog, generation = reader_lifecycle.catalog_generation({'v': 1, 'f': {}})
        store.put(ASSETS, collector.CATALOG, catalog)
        root = 'documents/text/txt/' + 'a' * 64
        kept = 'reader-index/processing/stream-upload-' + 'b' * 32 + '.json'
        retired = 'reader-index/processing/stream-upload-' + 'c' * 32 + '.json'
        record = reader_lifecycle.release_processing(reader_lifecycle.processing_record(
            [{'bucket': ASSETS, 'root': root}], 'reader-stream-upload', {}), generation)
        for path in (kept, retired):
            store.put(ASSETS, path, record)
        owner = {'path': root + '/document.txt', 'processing_roots': [kept]}
        store.put(ASSETS, owner['path'], b'current')
        store.put(ASSETS, 'documents/text/txt/index.json', {'files': [owner]})
        original = store.read_bytes(ASSETS, kept)
        reference = graph.ReferenceGraph(store)
        scanned = reference.build()
        self.assertTrue(scanned['graph_complete'], scanned['blockers'])
        result = collector.collect(store, Mock(), reference, scanned, catalog, apply=True)
        self.assertEqual(result['targets'], [{'bucket': ASSETS, 'path': retired}])
        self.assertEqual(result['confirmed_deleted_objects'], 1)
        self.assertEqual([entry['path'] for entry in result['processing_retirements']], [retired])
        self.assertNotIn(retired, store.objects[ASSETS])
        self.assertEqual(store.read_bytes(ASSETS, kept), original)
        self.assertEqual(reader_lifecycle.processing_handoffs(
            [owner], 'd' * 32, lambda path: json.loads(store.read_bytes(ASSETS, path))), {})
        report = graph.ReferenceGraph(store).build()
        self.assertTrue(report['graph_complete'], report['blockers'])
        self.assertNotIn(kept, report['buckets'][ASSETS]['candidates'])

    def test_retirement_writes_nothing_without_a_current_acknowledgment(self):
        store = Store()
        sidecar = {'v': 1, 'f': {}}
        store.put(ASSETS, SIDECAR, sidecar)
        catalog, generation = reader_lifecycle.catalog_generation(sidecar)
        store.put(ASSETS, collector.CATALOG, catalog)
        identity = {
            'current': generation,
            'bound_sidecar_sha256': catalog['generations'][generation]['sidecar_sha256'],
            'digest': hashlib.sha256(store.read_bytes(ASSETS, collector.CATALOG)).hexdigest(),
        }
        before = store.read_bytes(ASSETS, collector.CATALOG)
        _, report = collector.retire_catalog(store, identity, {'receipts': {}}, 0, apply=True)
        # Without the publishing workflow's receipt the canonical catalog is kept
        # byte-identical: an unverified consumer must never lose history.
        self.assertFalse(report['acknowledged'])
        self.assertFalse(report['catalog_written'])
        self.assertNotIn(collector.CONSUMERS, store.objects[ASSETS])
        self.assertEqual(report['acknowledgment_source'], 'no-acknowledgment-receipt')
        self.assertEqual(store.read_bytes(ASSETS, collector.CATALOG), before)

    def acknowledged_catalog(self, *, old=False, withdrawal=False, compressed=False):
        store = StreamingStore()
        sidecar = {'v': 1, 'f': {}}
        store.put(ASSETS, SIDECAR, sidecar)
        catalog, generation = reader_lifecycle.catalog_generation(sidecar)
        if old:
            catalog['generations']['a' * 32] = {'generation': 'a' * 32, 'status': 'superseded',
                'superseded_at': '2000-01-01T00:00:00Z', 'references': []}
        if withdrawal:
            catalog['retired_generations'] = {'b' * 32: {'withdrawal_reset_id': 'reset',
                'replacement_acks': {'hf': False, 'pages': False}}}
        raw = json.dumps(catalog, indent=2).encode()
        store.put(ASSETS, collector.CATALOG, gzip.compress(raw) if compressed else raw)
        identity = collector.catalog_identity(store)
        store.put(ASSETS, collector.ACKNOWLEDGMENTS, {
            'version': 1, 'kind': 'reader-gc-acknowledgments',
            'current': {'generation': generation, 'catalog_sha256': identity['digest'],
                        'sidecar_sha256': identity['bound_sidecar_sha256'],
                        'projection_sha256': store.digest(ASSETS, SIDECAR)}})
        return store, identity

    def test_no_drop_keeps_wire_identity_and_refreshes_only_the_consumer_root(self):
        consumers = {'receipts': {}, 'resources': [{'bucket': PDF, 'path': 'objects/live.pdf'}]}
        for compressed in (False, True):
            with self.subTest(compressed=compressed):
                store, identity = self.acknowledged_catalog(compressed=compressed)
                raw = store.read_bytes(ASSETS, collector.CATALOG)
                with patch.object(store, 'put_bytes', wraps=store.put_bytes) as put:
                    view, report = collector.retire_catalog(store, identity, consumers, 0, apply=True)
                    self.assertEqual(view.wire_digest, identity['digest'])
                    publish = publication.compact_legacy_catalog(store, apply=True)
                put.assert_called_once_with(ASSETS, collector.CONSUMERS, collector.encode(consumers))
                self.assertEqual(report['catalog_sha256'], identity['digest'])
                self.assertEqual(publish['after_digest'], identity['digest'])
                for result in (report, publish):
                    self.assertTrue(result['apply_requested'])
                    self.assertFalse(result['catalog_written'])
                    self.assertEqual(result['after_bytes'], len(raw))
                self.assertEqual(collector.catalog_acknowledged(store, collector.catalog_identity(store)),
                                 (True, 'workflow-receipt'))

    def test_withdrawal_only_update_is_written_by_collector_not_publisher(self):
        store, identity = self.acknowledged_catalog(withdrawal=True)
        with patch.object(store, 'put_bytes', wraps=store.put_bytes) as put:
            publish = publication.compact_legacy_catalog(store, apply=True)
            put.assert_not_called()
        self.assertFalse(publish['catalog_written'])
        self.assertEqual(publish['after_digest'], identity['digest'])
        _, plan = collector.retire_catalog(store, identity, {}, 0, apply=False)
        self.assertFalse(plan['catalog_written'])
        self.assertEqual(plan['catalog_sha256'], identity['digest'])
        self.assertNotEqual(plan['planned_digest'], plan['catalog_sha256'])
        _, report = collector.retire_catalog(store, identity, {}, 0, apply=True)
        self.assertEqual(report['dropped'], 0)
        self.assertEqual(report['withdrawal_acks_updated'], 1)
        self.assertTrue(report['catalog_written'])
        self.assertEqual(report['catalog_sha256'], store.digest(ASSETS, collector.CATALOG))
        catalog = json.loads(store.read_bytes(ASSETS, collector.CATALOG))
        tombstone = catalog['retired_generations']['b' * 32]
        self.assertEqual(tombstone['replacement_acks'], {'hf': True, 'pages': True})
        self.assertEqual(tombstone['replacement_generation'], identity['current'])
        self.assertEqual(collector.catalog_acknowledged(store, collector.catalog_identity(store)),
                         (False, 'stale-acknowledgment-receipt'))

    def test_actual_drop_reports_written_digest_only_after_apply(self):
        store, identity = self.acknowledged_catalog(old=True)
        with patch.object(publication, 'assert_writer') as writer:
            plan = publication.compact_legacy_catalog(store, apply=False)
            result = publication.compact_legacy_catalog(store, apply=True)
        writer.assert_called_once_with(store)
        self.assertFalse(plan['catalog_written'])
        self.assertEqual(plan['after_digest'], identity['digest'])
        self.assertNotEqual(plan['planned_digest'], identity['digest'])
        self.assertEqual(result['planned_bytes'], result['after_bytes'])
        self.assertEqual(result['retired'], 1)
        self.assertTrue(result['catalog_written'])
        self.assertNotEqual(result['after_digest'], plan['after_digest'])
        self.assertEqual(result['after_digest'], store.digest(ASSETS, collector.CATALOG))
        self.assertEqual(result['after_bytes'], len(store.read_bytes(ASSETS, collector.CATALOG)))

    def test_compaction_scan_must_match_accepted_identity_even_on_no_op(self):
        store, identity = self.acknowledged_catalog()
        raw = store.read_bytes(ASSETS, collector.CATALOG)
        from scripts.reader_gc_stream import catalog_identity
        def changed_scan(bucket, path, parser):
            # Digest before/after the compaction pass can agree even though
            # the parser saw a different wire object (ABA).
            return parser([raw if parser is catalog_identity else raw + b'\n'], False)
        with patch.object(store, 'read_graph_json', side_effect=changed_scan), patch.object(store, 'put_bytes') as put:
            for apply in (False, True):
                with self.assertRaisesRegex(RuntimeError, 'catalog changed'):
                    collector.retire_catalog(store, identity, {}, 0, apply=apply)
                with self.assertRaisesRegex(ValueError, 'catalog changed'):
                    publication.compact_legacy_catalog(store, apply=apply)
            put.assert_not_called()

    def test_publish_drop_does_not_acknowledge_an_unrelated_withdrawal(self):
        store, _ = self.acknowledged_catalog(old=True, withdrawal=True)
        before = json.loads(store.read_bytes(ASSETS, collector.CATALOG))['retired_generations']['b' * 32]
        with patch.object(publication, 'assert_writer'):
            result = publication.compact_legacy_catalog(store, apply=True)
        self.assertTrue(result['catalog_written'])
        retired = json.loads(store.read_bytes(ASSETS, collector.CATALOG))['retired_generations']
        self.assertEqual(retired['b' * 32], before)
        self.assertEqual(retired['a' * 32]['replacement_acks'], graph.ACKED)

    def test_control_view_keeps_only_processing_and_snapshot_inputs(self):
        store, identity = self.acknowledged_catalog(old=True, withdrawal=True)
        current = identity['current']
        source = json.loads(store.read_bytes(ASSETS, collector.CATALOG))
        source['generations'][current]['references'] = [{'bucket': PDF, 'path': 'objects/live/document.pdf'}]
        # Current, a retained sibling, and an opaque field unrelated to GC.
        source['generations']['a' * 32].pop('superseded_at')
        store.put(PDF, 'objects/live/document.pdf', b'protected')
        snap = f'reader-index/generations/{current}/reader_assets.json.gz'
        store.put(ASSETS, snap, {'v': 1, 'f': {}})
        source['generations'][current]['snapshot'] = {'bucket': ASSETS, 'path': snap,
            'bytes': len(store.read_bytes(ASSETS, snap)), 'sha256': store.digest(ASSETS, snap)}
        source['annotations'] = {'snapshot': {'bucket': ASSETS, 'path': 'wrong'}}
        store.put(ASSETS, collector.CATALOG, source)
        identity = collector.catalog_identity(store)
        with patch.object(collector, 'MAX_FULL_SNAPSHOT_CATALOG_BYTES', 1):
            view, _ = collector.retire_catalog(store, identity, {}, 0, apply=True)
        self.assertEqual(view['generations'][current], {k: source['generations'][current][k]
            for k in ('snapshot', 'sidecar_sha256', 'published_at')})
        self.assertEqual(view['generations']['a' * 32], {})
        self.assertEqual(view['retired_generations'], source['retired_generations'])
        reference = graph.ReferenceGraph(store)
        scanned = reference.build()
        self.assertTrue(scanned['graph_complete'], scanned['blockers'])
        self.assertIn((PDF, 'objects/live/document.pdf'), reference.references)
        from scripts import reader_processing_history as history
        root = 'documents/text/txt/' + 'd' * 64
        consumers = {'version': 1, 'kind': 'reader-gc-consumers', 'receipts': {s: {
            'projection_verified': True, 'base_sidecar_sha256': identity['bound_sidecar_sha256']}
            for s in ('hf', 'pages')}}
        for letter in ('a', 'c'):
            record = reader_lifecycle.processing_record([{'bucket': ASSETS, 'root': root}], 'upload', {'id': 1})
            record.update(generation=letter * 32, status='released', created_at='2000-01-01T00:00:00Z',
                          released_at='2000-01-01T00:00:00Z', updated_at='2000-01-01T00:00:00Z')
            store.put(ASSETS, f'reader-index/processing/{letter}.json', record)
        expected = history.reconcile(store, source, consumers)
        self.assertEqual(set(expected), {(ASSETS, 'reader-index/processing/c.json')})
        self.assertEqual(history.reconcile(store, view, consumers), expected)

    def test_snapshot_apply_requires_fresh_projection_and_exact_wire_not_just_a_claimed_digest(self):
        store, identity = self.acknowledged_catalog(compressed=True)
        view, _ = collector.retire_catalog(store, identity, {}, 0, apply=True)
        raw = store.read_bytes(ASSETS, collector.CATALOG)
        with patch.object(store, 'delete') as delete, patch.object(store, 'put_bytes') as put:
            # Same projection, different wire.
            store.put(ASSETS, collector.CATALOG, gzip.compress(gzip.decompress(raw) + b' '))
            with self.assertRaisesRegex(RuntimeError, 'catalog changed before snapshot'):
                collector.collect_retired_snapshots(store, Mock(), view, apply=True)
            # Correct digest, invented deletion authority. Both APIs fail closed.
            store.put(ASSETS, collector.CATALOG, raw)
            view['retired_generations']['b' * 32] = {'replacement_acks': graph.ACKED, 'snapshot': {
                'bucket': ASSETS, 'path': 'reader-index/generations/' + 'b' * 32 + '/reader_assets.json.gz'}}
            for forged in (view, dict(view)):
                with self.assertRaisesRegex(RuntimeError, 'catalog changed before snapshot'):
                    collector.collect_retired_snapshots(store, Mock(), forged, apply=True)
            delete.assert_not_called()
            put.assert_not_called()

    def test_digest_rechecked_before_each_retirement_write(self):
        for mutate_before in ('consumers', 'catalog'):
            store, identity = self.acknowledged_catalog(old=True)
            parent = store.read_bytes(ASSETS, collector.CATALOG)
            def mutate():
                store.put(ASSETS, collector.CATALOG, parent + b' ')
            real_parse = collector.catalog_control_view
            def parse(*args):
                result = real_parse(*args)
                if mutate_before == 'consumers':
                    mutate()
                return result
            real_put = store.put_bytes
            def put(bucket, path, payload):
                self.assertEqual(path, collector.CONSUMERS)
                real_put(bucket, path, payload)
                mutate()
            with patch.object(collector, 'catalog_control_view', side_effect=parse), \
                 patch.object(store, 'put_bytes', side_effect=put) as writes:
                with self.assertRaisesRegex(RuntimeError, 'catalog changed before retirement'):
                    collector.retire_catalog(store, identity, {}, 0, apply=True)
                self.assertEqual(writes.call_count, int(mutate_before == 'catalog'))
            self.assertEqual(store.read_bytes(ASSETS, collector.CATALOG), parent + b' ')

    def test_pending_sidecar_reconciliation_never_acknowledges_or_compacts(self):
        store = StreamingStore()
        sidecar = {'v': 1, 'f': {}}
        store.put(ASSETS, SIDECAR, sidecar)
        catalog, _ = reader_lifecycle.catalog_generation(sidecar)
        catalog['redirect_sidecar_pending'] = {'kind': 'pending'}
        store.put(ASSETS, collector.CATALOG, catalog)
        identity = collector.catalog_identity(store)
        self.assertTrue(identity['redirect_sidecar_pending'])
        self.assertEqual(collector.catalog_acknowledged(store, identity), (False, 'sidecar-reconciliation-pending'))
        with patch.object(publication, 'assert_writer') as writer:
            ack = publication.record_legacy_acknowledgments(store, apply=True)
            compact = publication.compact_legacy_catalog(store, apply=True)
        self.assertEqual(ack['reason'], 'sidecar-reconciliation-pending')
        self.assertEqual(compact['reason'], 'sidecar-reconciliation-pending')
        writer.assert_not_called()

    def test_acknowledgment_receipt_binds_catalog_sidecar_and_pinned_projection(self):
        store = StreamingStore()
        sidecar = {'v': 1, 'f': {}}
        store.put(ASSETS, SIDECAR, sidecar)
        catalog, generation = reader_lifecycle.catalog_generation(sidecar)
        store.put(ASSETS, collector.CATALOG, catalog)
        pinned = {'sha256': store.digest(ASSETS, SIDECAR)}
        with patch.object(publication, 'assert_writer', return_value=None), \
                patch.object(publication, 'current',
                             return_value=({'generation': 'v3'}, {'base_sidecar': pinned})):
            report = publication.record_legacy_acknowledgments(store, apply=True)
        self.assertEqual(report['current']['generation'], generation)
        acknowledged, reason = collector.catalog_acknowledged(
            store, collector.catalog_identity(store))
        self.assertTrue(acknowledged, reason)
        # A pinned projection that still serves an older sidecar must not
        # authorize retiring history the deployed consumers may use.
        with patch.object(publication, 'current',
                          return_value=({'generation': 'v3'},
                                        {'base_sidecar': {'sha256': '0' * 64}})):
            report = publication.record_legacy_acknowledgments(store, apply=True)
        self.assertEqual(report['reason'], 'pinned-sidecar-does-not-match-canonical')
        self.assertEqual(json.loads(store.read_bytes(ASSETS, collector.ACKNOWLEDGMENTS))
                         ['current']['generation'], generation)
        # A canonical sidecar newer than the catalog generation is equally unsafe.
        store.put(ASSETS, SIDECAR, {'v': 1, 'f': {'new': {'s': 4}}})
        with patch.object(publication, 'current', return_value=(None, {'files': {}})):
            report = publication.record_legacy_acknowledgments(store, apply=True)
        self.assertEqual(report['reason'], 'canonical-sidecar-newer-than-catalog')

    def test_compaction_refuses_a_receipt_for_a_superseded_sidecar(self):
        store = StreamingStore()
        sidecar = {'v': 1, 'f': {}}
        store.put(ASSETS, SIDECAR, sidecar)
        catalog, generation = reader_lifecycle.catalog_generation(sidecar)
        store.put(ASSETS, collector.CATALOG, catalog)
        identity = collector.catalog_identity(store)
        pinned = {'sha256': store.digest(ASSETS, SIDECAR)}
        with patch.object(publication, 'assert_writer', return_value=None), \
                patch.object(publication, 'current',
                             return_value=({'generation': 'v3'}, {'base_sidecar': pinned})):
            publication.record_legacy_acknowledgments(store, apply=True)
        before = store.read_bytes(ASSETS, collector.CATALOG)
        # Deploying a newer sidecar without a new catalog means the receipt is
        # stale; compaction must not bind to the old digest.
        store.put(ASSETS, SIDECAR, {'v': 1, 'f': {'later': {'s': 4}}})
        report = publication.compact_legacy_catalog(store, apply=True)
        self.assertEqual(report['reason'], 'stale-acknowledgment-receipt')
        self.assertFalse(report['applied'])
        self.assertEqual(store.read_bytes(ASSETS, collector.CATALOG), before)
        self.assertEqual(identity['current'], generation)

    def test_ccrd_projection_must_load_the_exact_current_release(self):
        store = Store()
        ccrd = graph.ccrd_lifecycle.BUCKET
        release = {'version': 1, 'kind': 'ccrd-ocr-search-release',
                   'base_metadata_sha256': 'b' * 64, 'builder_sha256': 'c' * 64,
                   'tokenizer_version': graph.ccrd_lifecycle.TOKENIZER,
                   'generation': 'e' * 64, 'documents': 1,
                   'exports': [{'bucket': ccrd, 'path': 'text/exports/' + 'a' * 64 + '/' + 'e' * 64 + '/manifest.json',
                                'bytes': 1, 'sha256': 'f' * 64, 'role': 'runtime'}],
                   'database': {'bucket': ccrd, 'path': 'indexes/ocr/' + 'e' * 64 + '/OCR.sqlite3',
                                'bytes': 1, 'sha256': 'd' * 64, 'role': 'runtime'}}
        release['generation'] = graph.ccrd_lifecycle.digest(graph.ccrd_lifecycle.canonical({
            key: release[key] for key in ('version', 'kind', 'base_metadata_sha256', 'builder_sha256',
                                          'tokenizer_version', 'exports')}))
        raw = json.dumps(release, sort_keys=True).encode()
        path = f'releases/ocr-{release["generation"]}/manifest.json'
        release['generation'] = release['generation']
        store.put(ccrd, path, raw)
        pointer = {'version': 1, 'kind': 'ccrd-ocr-current', 'generation': release['generation'],
                   'release': {'bucket': ccrd, 'path': path, 'bytes': len(raw),
                               'sha256': hashlib.sha256(raw).hexdigest(), 'role': 'runtime'},
                   'resources': [{'bucket': ccrd, 'path': path, 'bytes': len(raw),
                                  'sha256': hashlib.sha256(raw).hexdigest(), 'role': 'runtime'}]}
        store.put(ccrd, 'control/ocr-current.json', pointer)
        client = Mock()
        client.get.return_value.json.return_value = {
            'ready': True, 'ocr_release': release['generation'],
            'loaded_sources': ['CCRD', 'CW', 'OCR']}
        receipt = collector.observe_ccrd_projection(store, client)
        self.assertEqual(receipt['generation'], release['generation'])
        # A stale deployed index must block Reader deletion.
        client.get.return_value.json.return_value = {
            'ready': True, 'ocr_release': '0' * 64,
            'loaded_sources': ['CCRD', 'CW', 'OCR']}
        with self.assertRaisesRegex(ValueError, 'exact current OCR release'):
            collector.observe_ccrd_projection(store, client)

        # A detached consumer is accepted only with an exact acknowledged
        # withdrawal receipt. Its previous pointer keeps the release graph live.
        pointer_raw = store.read_bytes(ccrd, 'control/ocr-current.json')
        client.get.return_value.json.return_value = {
            'ready': True, 'ocr_release': None, 'loaded_sources': ['CCRD', 'CW', 'RMRB', 'PLA'],
            'bucket': {'generation': 'ccrd-four-' + 'a' * 64}}
        with self.assertRaisesRegex(ValueError, 'withdrawal receipt is missing'):
            collector.observe_ccrd_projection(store, client)
        withdrawal = {'version': 1, 'kind': 'ccrd-ocr-consumer', 'status': 'consumer-withdrawn',
                      'resources': [], 'previous_generation': pointer['generation'],
                      'pointer_sha256': hashlib.sha256(pointer_raw).hexdigest(),
                      'base_generation': 'ccrd-four-' + 'a' * 64}
        store.put(ccrd, 'control/ocr-consumer.json', withdrawal)
        detached = collector.observe_ccrd_projection(store, client)
        self.assertTrue(detached['consumer_withdrawn'])
        self.assertEqual(detached['generation'], pointer['generation'])
        for mutation in ('pointer', 'generation', 'base', 'resources', 'sources'):
            with self.subTest(mutation=mutation):
                altered = dict(withdrawal)
                status = client.get.return_value.json.return_value
                if mutation == 'pointer': altered['pointer_sha256'] = '0' * 64
                elif mutation == 'generation': altered['previous_generation'] = '0' * 64
                elif mutation == 'base': altered['base_generation'] = 'ccrd-four-' + 'f' * 64
                elif mutation == 'resources': altered['resources'] = [pointer['release']]
                else: status['loaded_sources'] = ['CCRD', 'CW']
                store.put(ccrd, 'control/ocr-consumer.json', altered)
                with self.assertRaises(ValueError):
                    collector.observe_ccrd_projection(store, client)
                status['loaded_sources'] = ['CCRD', 'CW', 'RMRB', 'PLA']


if __name__ == '__main__':
    unittest.main()
