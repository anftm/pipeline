import copy
import gzip
import importlib.util
from pathlib import Path
import sys
import unittest
from unittest.mock import call, patch

from scripts import publish_reader_v3 as publication, reader_page_audit as audit
from scripts import reader_page_history_inventory as inventory
from scripts import reader_page_migrate as migration
from tests.test_reader_page_audit import fixture, KEY, OLD, NEW, SECOND


class ReadOnlyStore:
    """Deliberately offers no write, delete, API or publication methods."""
    def __init__(self):
        self.objects = {}

    def read_bytes(self, bucket, path):
        try:
            return self.objects[bucket, path]
        except KeyError:
            raise FileNotFoundError(path) from None

    def list_files(self, bucket, prefixes):
        return [path for b, path in self.objects if b == bucket and path.startswith(prefixes)]


class HistoryInventoryTests(unittest.TestCase):
    def setUp(self):
        self.store = ReadOnlyStore()
        self.base = fixture()[-1]
        self.put(migration.CATALOG, {'version': 1, 'kind': 'reader-catalog',
                                    'current': None, 'generations': {}})

    def put(self, path, value):
        return self.put_raw(path, publication.encode(value))

    def put_raw(self, path, raw):
        self.store.objects[audit.ASSETS, path] = raw
        return publication.metadata(audit.ASSETS, path, raw)

    def snapshot(self, packed):
        digest = publication.metadata(audit.ASSETS, '', packed)['sha256']
        return self.put_raw(f'reader-index/snapshots/{digest}/reader_assets.json.gz', packed)

    def history(self, *, base=None, promotion=False, **fields):
        packed = gzip.compress(publication.encode(self.base if base is None else base), mtime=0)
        catalog = {'version': 3, 'kind': 'reader-reading-catalog', 'files': {},
                   'base_sidecar': self.snapshot(packed), **fields}
        catalog['generation'] = publication.text.digest(catalog)
        ref = self.put(inventory.GENERATIONS + catalog['generation'] + '/catalog.json', catalog)
        if promotion:
            self.put(inventory.PROMOTIONS + catalog['generation'] + '.json', {
                'version': 1, 'kind': 'reader-reading-promotion',
                'generation': catalog['generation'], 'resources': [ref]})
        return catalog, ref

    def retirement(self, resources=None, aliases=None):
        return self.put(inventory.RETIREMENT, {
            'version': 1, 'kind': 'reader-v3-retirement', 'retired_paths': [],
            'resources': resources or [], 'rollback_replacements': aliases or {}})

    def scan(self):
        before = copy.deepcopy(self.store.objects)
        result = inventory.inventory(self.store, {OLD: NEW})
        self.assertEqual(self.store.objects, before)
        for flag in ('graph_complete', 'fully_unreferenced', 'apply_allowed', 'deletion_authorized'):
            self.assertIs(result[flag], False)
        self.assertEqual(result['remote_mutations'], 0)
        return result

    def test_alias_only_history_discovered_with_no_promotion_or_catalog_listing(self):
        original = 'a' * 64
        catalog, ref = self.history(rollback_target=original)
        journal = self.retirement(aliases={original: ref})
        with patch.object(self.store, 'list_files', return_value=[]):
            result = self.scan()
        self.assertEqual(result['blockers'], [])
        self.assertTrue(result['scope_complete'])
        self.assertEqual(len(result['histories']), 1)
        history = result['histories'][0]
        self.assertEqual(history['classification'], 'needs_rewrite')
        self.assertEqual(history['rollback_target'], original)
        self.assertEqual(history['catalog_ref'], ref)
        self.assertEqual(history['base_sidecar'], catalog['base_sidecar'])
        self.assertEqual(result['aliases_needing_preserve'][0]['reference'], ref)
        self.assertTrue(result['aliases_needing_preserve'][0]['must_preserve'])
        self.assertIn(journal, result['evidence_resources'])
        self.assertIn(catalog['base_sidecar'], result['evidence_resources'])

    def test_sanitized_catalog_discovered_by_listing_without_promotion_or_alias(self):
        _, ref = self.history(rollback_target='a' * 64)
        result = self.scan()
        self.assertEqual(result['blockers'], [])
        self.assertEqual(result['histories'][0]['catalog_ref'], ref)
        self.assertEqual(result['histories'][0]['classification'], 'needs_rewrite')

    def test_duplicate_consistent_references_coalesce_and_retain_all_sources(self):
        catalog, ref = self.history(promotion=True, rollback_target='a' * 64)
        self.retirement(resources=[ref, ref], aliases={'a' * 64: ref})
        result = self.scan()
        self.assertEqual(result, self.scan())
        self.assertEqual(result['blockers'], [])
        self.assertEqual(len(result['histories']), 1)
        self.assertEqual(result['histories'][0]['sources'], [
            {'source': inventory.PROMOTIONS + catalog['generation'] + '.json', 'location': '/resources/0'},
            {'source': ref['path'], 'location': ''},
            {'source': inventory.RETIREMENT, 'location': '/resources/0'},
            {'source': inventory.RETIREMENT, 'location': '/resources/1'},
            {'source': inventory.RETIREMENT, 'location': '/rollback_replacements/' + 'a' * 64},
        ])
        self.assertEqual(result['evidence_resources'].count(ref), 1)
        self.assertEqual(result['evidence_resources'].count(catalog['base_sidecar']), 1)

    def test_derived_alias_and_listed_history_keep_distinct_paths_in_order(self):
        target = 'a' * 64
        catalog, listed = self.history(rollback_target=target)
        generation = catalog['generation']
        derived = self.put(f'reader-index/v3/history-replacements/derived-pdf/{target}/{generation}/catalog.json',
                           catalog)
        pointer = self.put(publication.POINTER, {'version': 1, 'kind': 'reader-reading-pointer',
                           'generation': generation, 'catalog': derived})
        journal = self.retirement(aliases={target: derived})
        result = self.scan()
        self.assertEqual(result['blockers'], [])
        # The pointer is discovered first, but reports are sorted by immutable path, not generation.
        self.assertEqual([item['catalog_ref'] for item in result['histories']], [listed, derived])
        self.assertEqual([item['aliases'] for item in result['histories']], [[], [target]])
        legacy_raw = self.store.objects[audit.ASSETS, migration.CATALOG]
        legacy = publication.metadata(audit.ASSETS, migration.CATALOG, legacy_raw)
        refs = [listed, derived, pointer, journal, catalog['base_sidecar'], legacy]
        self.assertEqual(result['evidence_resources'], sorted(refs, key=lambda ref: (ref['bucket'], ref['path'])))

    def test_digest_and_size_conflicts_block_with_exact_source(self):
        for field, wrong in (('sha256', 'f' * 64), ('bytes', 999)):
            with self.subTest(field=field):
                _, ref = self.history(promotion=True, rollback_target='a' * 64)
                bad = {**ref, field: wrong}
                self.retirement(resources=[ref], aliases={'a' * 64: bad})
                result = self.scan()
                conflict = next(b for b in result['blockers'] if b['code'] == 'digest_conflict')
                self.assertEqual(conflict['source'], inventory.RETIREMENT)
                self.assertEqual(conflict['location'], '/rollback_replacements/' + 'a' * 64)
                self.assertEqual(conflict['reference'], bad)
                self.assertEqual(conflict['previous_reference'], ref)
                self.assertFalse(result['scope_complete'])
                self.assertEqual(result['histories'][0]['classification'], 'blocked')

    def test_legacy_selected_roots_reported_and_unrelated_references_preserved(self):
        sibling = OLD.rsplit('/', 1)[0] + '-sibling/document.pdf'
        refs = [{'bucket': audit.BUCKET, 'path': OLD, 'sha256': 'b' * 64, 'bytes': 123},
                {'bucket': audit.BUCKET, 'path': OLD.rsplit('/', 1)[0] + '/derived-manifest.json'},
                {'bucket': audit.BUCKET, 'path': sibling},
                {'bucket': audit.BUCKET, 'path': 'derived/other/' + 'e' * 32 + '/document.pdf'}]
        entry = {'generation': 'legacy-one', 'status': 'superseded', 'references': refs,
                 'sidecar_sha256': 'c' * 64}
        self.put(migration.CATALOG, {'version': 1, 'kind': 'reader-catalog',
            'current': None, 'generations': {'legacy-one': entry}})
        base = copy.deepcopy(self.base)
        base['f']['unrelated'] = {'s': 2, 'b': audit.BUCKET, 'p': sibling}
        self.history(base=base, metadata={'previous_pdf': refs[-1]})
        result = self.scan()
        self.assertEqual(result['blockers'], [])
        legacy = result['legacy_generations'][0]
        self.assertEqual(legacy['entry'], entry)
        self.assertEqual([hit['reference'] for hit in legacy['selected_root_references']], refs[:2])
        self.assertEqual(len(result['histories'][0]['selected_references']), 1)

    def test_unsupported_selected_reference_has_exact_json_pointer_and_path(self):
        root = OLD.rsplit('/', 1)[0]
        base = copy.deepcopy(self.base)
        base['metadata'] = {'previous_pdf': {'path': root + '/derived-manifest.json'}}
        catalog, _ = self.history(base=base)
        result = self.scan()
        blocker = next(b for b in result['blockers'] if b['code'] == 'unsupported_selected_reference')
        self.assertEqual(blocker, {'code': 'unsupported_selected_reference',
            'source': catalog['base_sidecar']['path'], 'location': '/metadata/previous_pdf/path',
            'path': root + '/derived-manifest.json', 'bundle_root': root})
        self.assertEqual(result['histories'][0]['classification'], 'blocked')

    def test_unknown_ref_and_wrong_bucket_are_blockers(self):
        bad = {'bucket': 'melsm/pdf-archive-v2', 'path': OLD, 'sha256': 'a' * 64, 'bytes': 12}
        self.retirement(resources=[bad])
        result = self.scan()
        blocker = next(b for b in result['blockers'] if b['code'] == 'unsupported_reference')
        self.assertEqual(blocker['location'], '/resources/0')
        self.assertEqual(blocker['reference'], bad)
        self.assertFalse(result['scope_complete'])

    def test_alias_identity_and_pinned_checksum_are_verified(self):
        catalog, ref = self.history(rollback_target='b' * 64)
        self.retirement(aliases={'a' * 64: ref})
        self.assertIn('alias_target_mismatch', [b['code'] for b in self.scan()['blockers']])
        self.store.objects[audit.ASSETS, catalog['base_sidecar']['path']] = b'corrupt'
        result = self.scan()
        self.assertTrue(any('sidecar snapshot checksum mismatch' in b.get('error', '')
                            for b in result['blockers']))

    def test_catalog_checksum_is_verified(self):
        _, ref = self.history()
        self.retirement(resources=[ref])
        self.store.objects[audit.ASSETS, ref['path']] += b' '
        with patch.object(self.store, 'list_files', return_value=[]):
            result = self.scan()
        self.assertTrue(any('v3 catalog checksum mismatch' in b.get('error', '')
                            for b in result['blockers']))

    def test_current_catalog_is_identified_and_empty_scope_never_proves_no_refs(self):
        catalog, ref = self.history(base={'v': 1, 'f': {}})
        self.put(publication.POINTER, {'version': 1, 'kind': 'reader-reading-pointer',
            'generation': catalog['generation'], 'catalog': ref, 'resources': [ref]})
        result = self.scan()
        self.assertEqual(result['blockers'], [])
        self.assertTrue(result['histories'][0]['is_current'])
        self.assertEqual(result['histories'][0]['classification'], 'no_selected_references_in_catalog_and_base')
        self.assertTrue(result['scope_complete'])

    def test_selected_redirects_and_wrong_bucket_routes_are_classified(self):
        catalog, ref = self.history(base={'v': 1, 'f': {}}, derived_pdf_redirects={OLD: NEW})
        result = self.scan()
        self.assertEqual(result['blockers'], [])
        self.assertEqual(result['histories'][0]['classification'], 'needs_rewrite')
        base = copy.deepcopy(self.base)
        base['f'][KEY]['b'] = 'melsm/pdf-archive-v2'
        self.history(base=base)
        result = self.scan()
        self.assertTrue(any(b['code'] == 'unsupported_selected_reference' and b['path'] == OLD
                            for b in result['blockers']))

    def test_evidence_change_blocks_affected_history(self):
        _, ref = self.history()
        read = self.store.read_bytes
        reads = 0

        def changing(bucket, path):
            nonlocal reads
            raw = read(bucket, path)
            if path == ref['path']:
                reads += 1
                if reads > 2:  # listing, verified catalog read, final evidence check
                    return raw + b' '
            return raw

        with patch.object(self.store, 'read_bytes', side_effect=changing):
            result = self.scan()
        self.assertIn('evidence_changed', [b['code'] for b in result['blockers']])
        self.assertEqual(result['histories'][0]['classification'], 'blocked')

    def test_invalid_mapping_rejects_before_reading(self):
        dot_old = 'derived/../' + OLD.split('/')[2] + '/document.pdf'
        for mapping in ({}, {dot_old: NEW}):
            with self.subTest(mapping=mapping), patch.object(self.store, 'read_bytes') as read:
                with self.assertRaises(ValueError):
                    inventory.inventory(self.store, mapping)
                read.assert_not_called()

    def test_missing_legacy_catalog_and_bad_journal_are_blockers(self):
        del self.store.objects[audit.ASSETS, migration.CATALOG]
        self.put(inventory.RETIREMENT, {'version': 1})
        result = self.scan()
        self.assertEqual([b['code'] for b in result['blockers']], ['invalid_retirement', 'missing_document'])

    def test_flat_script_import_runs_the_same_inventory(self):
        self.history(promotion=True)
        spec = importlib.util.spec_from_file_location('reader_page_history_inventory', inventory.__file__)
        standalone = importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules), patch.object(sys, 'path', [str(Path(spec.origin).parent), *sys.path]):
            spec.loader.exec_module(standalone)
            self.assertEqual(standalone.publication.__name__, 'publish_reader_v3')
            self.assertEqual(standalone.inventory(self.store, {OLD: NEW}), self.scan())

    def test_document_encoding_and_raw_evidence(self):
        catalog, ref = self.history(base={'v': 1, 'f': {}})
        pointer = {'version': 1, 'kind': 'reader-reading-pointer',
                   'generation': catalog['generation'], 'catalog': ref, 'label': '目录'}
        raw = publication.encode(pointer).decode('utf-8').encode('utf-16')
        ptr_ref = self.put_raw(publication.POINTER, raw)
        result = self.scan()
        self.assertEqual(result['blockers'], [])
        self.assertIn(ptr_ref, result['evidence_resources'])
        self.assertTrue(result['histories'][0]['is_current'])
        for bad in (b'\xff', b'[]'):
            with self.subTest(raw=bad):
                journal = self.put_raw(inventory.RETIREMENT, bad)
                result = self.scan()
                self.assertEqual([(b['code'], b['source']) for b in result['blockers']],
                                 [('invalid_document', inventory.RETIREMENT)])
                self.assertEqual(result['root_observations'][inventory.RETIREMENT], 'observed')
                self.assertIn(journal, result['evidence_resources'])
                self.assertFalse(result['scope_complete'])

    def test_versioned_roots_reject_before_using_resources(self):
        _, ref = self.history()
        generation = 'a' * 64
        promotion = inventory.PROMOTIONS + generation + '.json'
        cases = (
            (publication.POINTER, 'invalid_pointer',
             {'version': 1, 'kind': 'reader-reading-pointer', 'generation': generation,
              'catalog': ref, 'resources': [ref]},
             ({'version': 2}, {'kind': 'other'}, {'generation': 'bad'}, {'resources': {}})),
            (promotion, 'invalid_promotion',
             {'version': 1, 'kind': 'reader-reading-promotion', 'generation': generation, 'resources': [ref]},
             ({'version': 2}, {'kind': 'other'}, {'generation': 'bad'}, {'resources': {}}, {'resources': []})),
            (inventory.RETIREMENT, 'invalid_retirement',
             {'version': 1, 'kind': 'reader-v3-retirement', 'resources': [ref], 'retired_paths': [],
              'rollback_replacements': {generation: ref}},
             ({'version': 2}, {'kind': 'other'}, {'resources': {}}, {'retired_paths': {}},
              {'rollback_replacements': []})),
            (migration.CATALOG, 'invalid_legacy_catalog',
             {'version': 1, 'kind': 'reader-catalog', 'generations': {}},
             ({'version': 2}, {'kind': 'other'}, {'generations': []})),
        )
        for path, code, document, changes in cases:
            for change in changes:
                with self.subTest(path=path, change=change):
                    self.put(path, {**document, **change, 'metadata': [OLD]})
                    listed = [promotion] if path == promotion else []
                    with patch.object(self.store, 'list_files', side_effect=[listed, []]):
                        result = self.scan()
                    expected = [{'code': code, 'source': path, 'location': ''}]
                    if path in (publication.POINTER, inventory.RETIREMENT):
                        expected.append({'code': 'unsupported_selected_reference', 'source': path,
                                         'location': '/metadata/0', 'path': OLD,
                                         'bundle_root': OLD.rsplit('/', 1)[0]})
                    self.assertEqual(result['blockers'], expected)
                    self.assertEqual(result['histories'], [])
                    self.assertEqual(result['aliases_needing_preserve'], [])
                    self.assertFalse(result['scope_complete'])
            del self.store.objects[audit.ASSETS, path]

    def test_listed_paths_are_deduplicated_sorted_and_checked_before_read(self):
        bad_name = inventory.PROMOTIONS + '0.json'
        bad_suffix = inventory.PROMOTIONS + '1' * 64
        missing = inventory.PROMOTIONS + '2' * 64 + '.json'
        generation = inventory.GENERATIONS + '3' * 64
        snapshot = generation + '/reader_assets.json.gz'
        catalog = generation + '/catalog.json'
        paths = [[missing, bad_suffix, bad_name, missing], [snapshot, catalog]]
        with patch.object(self.store, 'list_files', side_effect=paths), \
                patch.object(self.store, 'read_bytes', wraps=self.store.read_bytes) as read:
            result = self.scan()
        self.assertEqual([(b['code'], b['source']) for b in result['blockers']], [
            ('unsupported_promotion_path', bad_name), ('unsupported_promotion_path', bad_suffix),
            ('missing_document', missing), ('missing_document', catalog),
        ])
        self.assertEqual(read.call_args_list, [
            call(audit.ASSETS, publication.POINTER), call(audit.ASSETS, missing), call(audit.ASSETS, catalog),
            call(audit.ASSETS, inventory.RETIREMENT), call(audit.ASSETS, migration.CATALOG),
            call(audit.ASSETS, migration.CATALOG),
        ])
        self.assertEqual(result['root_observations'][catalog], 'absent')
        self.assertNotIn(snapshot, result['root_observations'])
        self.assertFalse(result['scope_complete'])

    def test_referring_generation_and_catalog_namespace_fail_before_reading(self):
        _, ref = self.history()
        bad_path = {**ref, 'path': inventory.GENERATIONS + 'f' * 64 + '/other.json'}
        self.put(publication.POINTER, {'version': 1, 'kind': 'reader-reading-pointer',
            'generation': 'f' * 64, 'catalog': ref, 'resources': [bad_path]})
        with patch.object(self.store, 'list_files', return_value=[]), \
                patch.object(self.store, 'read_bytes', wraps=self.store.read_bytes) as read:
            result = self.scan()
        self.assertEqual(result['blockers'], [
            {'code': 'unsupported_reference', 'source': publication.POINTER, 'location': '/catalog',
             'error': 'catalog path differs from referring generation', 'reference': ref},
            {'code': 'unsupported_reference', 'source': publication.POINTER, 'location': '/resources/0',
             'error': 'unsupported catalog path', 'reference': bad_path},
        ])
        self.assertEqual(result['histories'], [])
        self.assertNotIn(call(audit.ASSETS, ref['path']), read.call_args_list)
        self.assertNotIn(call(audit.ASSETS, bad_path['path']), read.call_args_list)

    def test_invalid_alias_name_is_preserved_with_escaped_location(self):
        target = 'a' * 64
        _, ref = self.history(rollback_target=target)
        alias = 'bad/~alias'
        self.retirement(aliases={alias: ref})
        result = self.scan()
        self.assertEqual(result['aliases_needing_preserve'], [{
            'generation': alias, 'reference': ref, 'source': inventory.RETIREMENT,
            'location': '/rollback_replacements/bad~1~0alias', 'must_preserve': True,
        }])
        self.assertEqual(result['blockers'], [
            {'code': 'invalid_alias_generation', 'source': inventory.RETIREMENT,
             'location': '/rollback_replacements/bad~1~0alias', 'reference': ref},
            {'code': 'alias_target_mismatch', 'source': ref['path'], 'location': '/rollback_target',
             'expected': alias, 'actual': target},
        ])
        self.assertEqual(result['histories'][0]['classification'], 'blocked')

    def test_catalog_validation_reports_first_failure_before_reading_base(self):
        catalog, _ = self.history()
        no_base = {'version': 3, 'kind': 'reader-reading-catalog', 'files': {}}
        no_base['generation'] = publication.text.digest(no_base)
        cases = (
            ([], 'f' * 64, 'catalog must be an object'),
            ({**catalog, 'version': 2}, 'f' * 64, 'invalid reading catalog'),
            ({**catalog, 'generation': 'f' * 64}, 'f' * 64, 'reading catalog generation mismatch'),
            (catalog, 'f' * 64, 'catalog path/generation mismatch'),
            (no_base, no_base['generation'], 'catalog requires its own pinned base'),
        )
        for value, generation, error in cases:
            with self.subTest(error=error):
                ref = self.put(inventory.GENERATIONS + generation + '/catalog.json', value)
                self.retirement(resources=[ref])
                with patch.object(self.store, 'list_files', return_value=[]), \
                        patch.object(self.store, 'read_bytes', wraps=self.store.read_bytes) as read:
                    result = self.scan()
                self.assertEqual(result['blockers'], [{'code': 'invalid_catalog_or_base', 'source': ref['path'],
                    'location': '', 'reference': ref, 'error': error}])
                self.assertEqual(result['histories'][0]['classification'], 'blocked')
                self.assertEqual(result['histories'][0]['selected_references'], [])
                self.assertNotIn(call(audit.ASSETS, catalog['base_sidecar']['path']), read.call_args_list)

    def test_pinned_base_identity_format_and_routes_fail_before_redirect_scan(self):
        packed = gzip.compress(publication.encode(self.base), mtime=0)
        pinned = self.snapshot(packed)
        misaddressed = {**pinned, 'path': f"reader-index/snapshots/{'0' * 64}/reader_assets.json.gz"}
        cases = (
            (misaddressed, 'sidecar snapshot identity mismatch'),
            (self.snapshot(packed[:-1]), 'Compressed file ended before'),
            (self.snapshot(gzip.compress(b'{"v":2,"f":{}}', mtime=0)), 'invalid sidecar snapshot'),
            (self.snapshot(gzip.compress(b'{"v":1,"f":{"bad":null}}', mtime=0)), 'invalid pinned sidecar entry'),
        )
        for snapshot, error in cases:
            with self.subTest(error=error):
                _, ref = self.history(base_sidecar=snapshot, derived_pdf_redirects={OLD: SECOND})
                self.retirement(resources=[ref])
                with patch.object(self.store, 'list_files', return_value=[]):
                    result = self.scan()
                self.assertEqual(len(result['blockers']), 1)
                blocker = result['blockers'][0]
                self.assertEqual((blocker['code'], blocker['reference']), ('invalid_catalog_or_base', ref))
                self.assertIn(error, blocker['error'])
                self.assertEqual(result['histories'][0]['selected_references'], [])
                self.assertEqual(result['histories'][0]['classification'], 'blocked')

    def test_exact_selected_paths_and_blocker_order(self):
        root = OLD.rsplit('/', 1)[0]
        old_key = OLD.replace('/', '~1')
        base = {'v': 1, 'f': {'目录/书~页': {'b': 'melsm/pdf-archive-v2', 'p': OLD, 'pd': OLD, 'pdb': audit.BUCKET}},
                'metadata': {OLD: [root, root + '-sibling/document.pdf']}}
        catalog, ref = self.history(base=base, derived_pdf_redirects={OLD: SECOND}, metadata=OLD)
        result = self.scan()
        pin = catalog['base_sidecar']['path']
        redirect_key = '/derived_pdf_redirects/' + old_key
        expected = [
            (pin, '/f/目录~1书~0页/p', OLD), (pin, '/f/目录~1书~0页/pd', OLD),
            (pin, '/metadata/' + old_key + '/@key', OLD), (pin, '/metadata/' + old_key + '/0', root),
            (ref['path'], redirect_key + '/@key', OLD), (ref['path'], '/metadata', OLD),
        ]
        self.assertEqual(result['histories'][0]['selected_references'], [
            {'source': source, 'location': location, 'path': path, 'bundle_root': root}
            for source, location, path in expected
        ])

        def unsupported(index):
            source, location, path = expected[index]
            return {'code': 'unsupported_selected_reference', 'source': source, 'location': location,
                    'path': path, 'bundle_root': root}

        self.assertEqual(result['blockers'], [unsupported(0), unsupported(2), unsupported(3),
            {'code': 'redirect_conflict', 'source': ref['path'], 'location': redirect_key,
             'expected': NEW, 'actual': SECOND}, unsupported(5)])
        self.assertTrue(result['histories'][0]['needs_rewrite'])
        self.assertEqual(result['histories'][0]['classification'], 'blocked')
        self.assertFalse(result['scope_complete'])

    def test_legacy_rejections_preserve_full_valid_entry_and_order(self):
        refs = [None, {'bucket': None, 'path': OLD}, {'bucket': audit.BUCKET},
                {'bucket': 'melsm/pdf-archive-v2', 'path': OLD}, {'bucket': audit.BUCKET, 'path': OLD, 'extra': [OLD]}]
        entry = {'status': 'superseded', 'references': refs, 'checksum': 'c' * 64}
        self.put(migration.CATALOG, {'version': 1, 'kind': 'reader-catalog', 'metadata': OLD,
            'generations': {'2/keep~': entry, '1': {'references': {}}, '0': []}})
        result = self.scan()
        prefix = '/generations/2~1keep~0/references/'
        self.assertEqual([(b['code'], b['source'], b['location']) for b in result['blockers']], [
            (code, migration.CATALOG, location) for code, location in [
                ('invalid_legacy_generation', '/generations/0'), ('invalid_legacy_generation', '/generations/1'),
                *[('unsupported_reference', prefix + str(i)) for i in range(3)],
                ('unsupported_selected_reference', prefix + '3/path'),
                ('unsupported_selected_reference', prefix + '4/extra/0'),
                ('unsupported_selected_reference', '/metadata'),
            ]
        ])
        self.assertEqual(len(result['legacy_generations']), 1)
        legacy = result['legacy_generations'][0]
        self.assertEqual((legacy['generation'], legacy['entry']), ('2/keep~', entry))
        self.assertEqual([hit['reference'] for hit in legacy['selected_root_references']], [refs[3], refs[4], refs[4]])
        self.assertFalse(result['scope_complete'])

    def test_store_failure_is_not_retried_and_fresh_scan_recovers(self):
        catalog, ref = self.history(promotion=True)
        self.put(publication.POINTER, {'version': 1, 'kind': 'reader-reading-pointer',
            'generation': catalog['generation'], 'catalog': ref})
        clean = self.scan()
        original_read = self.store.read_bytes

        def read_bytes(bucket, path):
            if path == publication.POINTER:
                raise ValueError('read unavailable')
            return original_read(bucket, path)

        with patch.object(self.store, 'read_bytes', side_effect=read_bytes) as read, \
                patch.object(self.store, 'list_files', side_effect=[OSError('listing unavailable'), [ref['path']]]) as listing:
            result = self.scan()
        self.assertEqual(read.call_args_list.count(call(audit.ASSETS, publication.POINTER)), 1)
        self.assertEqual(listing.call_args_list, [call(audit.ASSETS, (prefix,))
                                                for prefix in (inventory.PROMOTIONS, inventory.GENERATIONS)])
        self.assertEqual(result['blockers'], [
            {'code': 'unreadable_document', 'source': publication.POINTER, 'location': '', 'error': 'read unavailable'},
            {'code': 'listing_failed', 'source': inventory.PROMOTIONS, 'location': '', 'error': 'listing unavailable'},
        ])
        self.assertNotIn(publication.POINTER, result['root_observations'])
        self.assertFalse(result['histories'][0]['is_current'])
        self.assertFalse(result['scope_complete'])
        self.assertTrue(clean['scope_complete'])
        self.assertEqual(self.scan(), clean)

    def test_final_evidence_failure_blocks_affected_history_without_retry(self):
        catalog, ref = self.history()
        _, unaffected = self.history(base={'v': 1, 'f': {}})
        clean = self.scan()
        snapshot = catalog['base_sidecar']
        path = snapshot['path']
        original_read = self.store.read_bytes
        reads = 0

        def read_bytes(bucket, name):
            nonlocal reads
            if name == path:
                reads += 1
                if reads > 1:
                    raise FileNotFoundError('snapshot disappeared at evidence readback')
            return original_read(bucket, name)

        with patch.object(self.store, 'read_bytes', side_effect=read_bytes):
            result = self.scan()
        self.assertEqual(reads, 2)
        self.assertEqual(result['blockers'], [{'code': 'evidence_unreadable', 'source': path, 'location': '',
                         'error': 'snapshot disappeared at evidence readback', 'reference': snapshot}])
        histories = {history['catalog_ref']['path']: history for history in result['histories']}
        self.assertEqual(histories[ref['path']]['classification'], 'blocked')
        self.assertTrue(histories[ref['path']]['needs_rewrite'])
        self.assertEqual(histories[unaffected['path']]['classification'], 'no_selected_references_in_catalog_and_base')
        self.assertFalse(result['scope_complete'])
        self.assertEqual(self.scan(), clean)


if __name__ == '__main__':
    unittest.main()
