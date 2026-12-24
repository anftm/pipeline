"""Synthetic bootstrap pins and fail-closed GC; no network or live state."""
import copy
import io
import json
from pathlib import Path
import tempfile
import unittest
from contextlib import redirect_stdout
from unittest.mock import Mock, patch

from scripts import ccrd_lifecycle as lifecycle
from scripts import ccrd_newspaper_transport as transport
from scripts import ccrd_raw_release as release
from scripts import ccrd_raw_staging_pin as pin
from scripts import reader_gc_ccrd as gc
from scripts import reader_gc_collect as collect
from scripts import reader_gc_graph as graph
from tests.test_ccrd_raw_release import fixture, identity, index
from tests.test_reader_gc_ccrd import LegacyLive, Store, build_legacy
from tests.test_reader_gc_graph import MemoryStore


def digest(raw):
    return identity(raw)['sha256']


def key(raw):
    return pin.PIN_PREFIX + digest(raw) + '.json'


def exact_digest_spy(store):
    def read(bucket, path, *, expected_bytes=None):
        raw = store.read_bytes(bucket, path)
        if expected_bytes is not None and len(raw) != expected_bytes:
            raise ValueError('exact read size mismatch')
        return digest(raw)
    store.digest = Mock(side_effect=read)
    return store.digest


class BootstrapPinTests(unittest.TestCase):
    def setUp(self):
        self.base = '现行 CW:0\n'.encode()
        self.base_metadata = b'synthetic baseline metadata'
        self.raw_manifest, self.archive = fixture({'CCRD/test.txt': b'original', pin.CW0: self.base})
        for name, value in [('BASE_COUNT', 2), ('BASE_METADATA', (len(self.base_metadata), digest(self.base_metadata)))]:
            override = patch.object(release, name, value)
            override.start()
            self.addCleanup(override.stop)
        self.index_activation, self.manifest = map(json.loads, index(self.base))
        self.manifest.update(source_archive={'url': 'https://example.invalid/corpus.tar.gz',
                                             'bytes': 13, 'sha256': 'c' * 64},
                             builder={'url': 'https://example.invalid/builder.py', 'sha256': 'b' * 64},
                             previous_index_manifest_sha256='a' * 64,
                             previous_base_metadata_sha256='9' * 64, corpus_migration='cw-root-v1')
        prefix = f"generations/{self.manifest['generation']}/"
        self.manifest['metadata'] = [{**self.manifest['metadata'][0], 'path': prefix + name}
                                     for name in sorted(transport.METADATA_FILES)]
        self.manifest['databases']['CCRD']['path'] = 'generations/ccrd-older-index/CCRD.sqlite3'
        rmrb = self.manifest['databases']['RMRB']
        rmrb['path'] = f"indexes/newspapers/RMRB/{rmrb['sha256']}.sqlite3"
        self.args = self.snapshots()

    def snapshots(self, *, overlay=None):
        manifest = copy.deepcopy(self.manifest)
        if overlay is not None:
            manifest['source_overrides'][pin.CW0].update(identity(overlay))
        manifest_raw = lifecycle.canonical(manifest)
        index_raw = lifecycle.canonical({**self.index_activation, 'sha256': digest(manifest_raw)})
        release_raw = release.make_release(index_activation=index_raw, index_manifest=manifest_raw,
                                           archive=self.archive, manifest=self.raw_manifest,
                                           base_metadata=self.base_metadata, overlay=overlay,
                                           trusted_manifest_sha256=digest(self.raw_manifest))
        return self.bind(manifest, json.loads(release_raw), json.loads(index_raw))

    def bind(self, manifest, raw, activation=None):
        # Recompute the full trust chain to exercise structural checks, not
        # merely a stale digest. This helper is only for synthetic tests.
        manifest_raw = lifecycle.canonical(manifest)
        activation = {**(activation or self.index_activation), 'sha256': digest(manifest_raw)}
        index_raw = lifecycle.canonical(activation)
        release_raw = lifecycle.canonical({**raw, 'index_activation': activation})
        return {'incumbent_index_activation': index_raw, 'incumbent_index_manifest': manifest_raw,
                'bootstrap_raw_activation': release_raw, 'trusted_index_activation_sha256': digest(index_raw),
                'trusted_index_manifest_sha256': digest(manifest_raw),
                'approved_bootstrap_activation_sha256': digest(release_raw),
                'trusted_base_manifest_sha256': digest(self.raw_manifest), 'base_cw0': identity(self.base)}

    def approvals(self, **changes):
        return {**{k: v for k, v in self.args.items() if not k.endswith('_activation')
                   and k != 'incumbent_index_manifest'}, **changes}

    def test_canonical_bootstrap_with_full_direct_closure_and_no_planner(self):
        with patch.object(pin.importlib, 'import_module', side_effect=AssertionError('no bootstrap planner')):
            path, raw = pin.make_bootstrap(**self.args)
            self.assertEqual(pin.make_bootstrap(**self.args), (path, raw))
            self.assertEqual(path, key(raw))
            value = pin.decode_bootstrap(raw, path=path, **self.approvals())
            self.assertEqual(raw, lifecycle.canonical(value))
            self.assertEqual(set(value), {'version', 'kind', 'status', 'bucket', 'incumbent_index_activation',
                                          'incumbent_index_manifest', 'bootstrap_raw_activation', 'base_cw0'})
            self.assertEqual((value['version'], value['kind'], value['status'], value['bucket']),
                             (2, 'ccrd-raw-bootstrap-pin', 'staging', pin.BUCKET))
            for name in ('incumbent_index_activation', 'incumbent_index_manifest', 'bootstrap_raw_activation'):
                self.assertEqual(lifecycle.canonical(value[name]), self.args[name])
            act = value['incumbent_index_activation']
            manifest = value['incumbent_index_manifest']
            raw_activation = value['bootstrap_raw_activation']
            self.assertEqual(act, raw_activation['index_activation'])
            self.assertIsNone(raw_activation['overlay'])
            expected = [*manifest['databases'].values(), *manifest['metadata'], *manifest['archives'],
                        {'path': act['path'], **identity(self.args['incumbent_index_manifest'])},
                        *[raw_activation[name] for name in ('archive', 'manifest', 'base_metadata')]]
            expected = sorted(({'bucket': pin.BUCKET, 'role': entry.get('role', 'runtime'),
                                **{k: entry[k] for k in ('path', 'bytes', 'sha256')}} for entry in expected),
                              key=lambda ref: (ref['bucket'], ref['path']))
            self.assertEqual(pin.bootstrap_references(raw, path=path, **self.approvals()), expected)
            self.assertEqual(lifecycle.references(value, path), expected)
            self.assertFalse({r['path'] for r in expected} & {'current.json', 'data/index-release.json',
                                                              'data/raw-release.json'})

    def test_overlay_matches_incumbent_and_is_separately_approved(self):
        path, raw = pin.make_bootstrap(**self.args)
        overlay_args = self.snapshots(overlay=self.base)
        overlay_path, overlay_raw = pin.make_bootstrap(**overlay_args)
        self.assertNotEqual(overlay_path, path)  # same index and effective text, different raw activation
        approval = overlay_args['approved_bootstrap_activation_sha256']
        overlay_approvals = self.approvals(approved_bootstrap_activation_sha256=approval)
        overlay_refs = pin.bootstrap_references(overlay_raw, path=overlay_path, **overlay_approvals)
        refs = pin.bootstrap_references(raw, path=path, **self.approvals())
        overlay = json.loads(overlay_args['bootstrap_raw_activation'])['overlay']
        self.assertEqual([ref for ref in overlay_refs if ref not in refs],
                         [{'bucket': pin.BUCKET, 'role': 'runtime', **overlay}])
        for pin_raw, pin_path, approvals in [(raw, path, overlay_approvals),
                                             (overlay_raw, overlay_path, self.approvals())]:
            with self.assertRaisesRegex(ValueError, 'bootstrap raw activation approval mismatch'):
                pin.decode_bootstrap(pin_raw, path=pin_path, **approvals)
        value = json.loads(overlay_raw)
        value['base_cw0'] = identity(b'unreviewed base')
        forged = lifecycle.canonical(value)
        with self.assertRaisesRegex(ValueError, 'trusted base CW:0 identity mismatch'):
            pin.bootstrap_references(forged, path=key(forged), **overlay_approvals)

        # The reviewed base may differ from the incumbent CW:0. Only a matching
        # explicit overlay can bootstrap this incumbent without touching the index.
        different = self.snapshots(overlay=b'incumbent text differs')
        pin.make_bootstrap(**different)
        wrong_raw = {**json.loads(different['bootstrap_raw_activation']), 'overlay': None}
        bad = self.bind(json.loads(different['incumbent_index_manifest']), wrong_raw)
        with self.assertRaisesRegex(ValueError, 'CW:0 differs'):
            pin.make_bootstrap(**bad)

    def test_external_trust_required_at_make_and_decode(self):
        path, raw = pin.make_bootstrap(**self.args)
        for field, original in self.approvals().items():
            if field == 'base_cw0':
                values = [identity(b'untrusted text'), {**original, 'bytes': True},
                          {**original, 'bytes': release.MAX_FILE + 1}]
            else:
                values = ['f' * 64, original.upper(), False, original + '\n']
            for invalid in values:
                with self.subTest(field=field, invalid=invalid):
                    with self.assertRaises(ValueError):
                        pin.make_bootstrap(**{**self.args, field: invalid})
                    for fn in (pin.decode_bootstrap, pin.bootstrap_references):
                        with self.assertRaises(ValueError):
                            fn(raw, path=path, **self.approvals(**{field: invalid}))
            with self.assertRaises(TypeError):
                pin.make_bootstrap(**{k: v for k, v in self.args.items() if k != field})
            for fn in (pin.decode_bootstrap, pin.bootstrap_references):
                with self.assertRaises(TypeError):
                    fn(raw, path=path, **{k: v for k, v in self.approvals().items() if k != field})

    def test_reapproval_of_raw_does_not_replace_either_incumbent_anchor(self):
        manifest = copy.deepcopy(self.manifest)
        manifest['archives'][0]['sha256'] = '9' * 64
        replacement = self.bind(manifest, json.loads(self.args['bootstrap_raw_activation']))
        with self.assertRaisesRegex(ValueError, 'incumbent index manifest SHA-256 mismatch'):
            pin.make_bootstrap(**{**self.args, 'incumbent_index_manifest': replacement['incumbent_index_manifest'],
                                  'trusted_index_manifest_sha256': replacement['trusted_index_manifest_sha256']})
        path, raw = pin.make_bootstrap(**replacement)
        new_approvals = {k: replacement[k] for k in self.approvals()}
        for field, label in [('trusted_index_activation_sha256', 'activation'),
                             ('trusted_index_manifest_sha256', 'manifest')]:
            with self.subTest(field=field):
                with self.assertRaisesRegex(ValueError, f'incumbent index {label} approval mismatch'):
                    pin.make_bootstrap(**{**replacement, field: self.args[field]})
                with self.assertRaisesRegex(ValueError, f'incumbent index {label} approval mismatch'):
                    pin.decode_bootstrap(raw, path=path, **{**new_approvals, field: self.args[field]})
        # Even the same manifest digest with a different nested activation path
        # can't be substituted under a new raw approval.
        changed = json.loads(self.args['bootstrap_raw_activation'])
        changed['index_activation']['path'] = f"generations/ccrd-four-{'e' * 64}/manifest.json"
        changed_raw = lifecycle.canonical(changed)
        with self.assertRaisesRegex(ValueError, 'differs from the incumbent index activation'):
            pin.make_bootstrap(**{**self.args, 'bootstrap_raw_activation': changed_raw,
                                  'approved_bootstrap_activation_sha256': digest(changed_raw)})

    def test_canonical_bytes_content_key_and_snapshot_limits(self):
        path, raw = pin.make_bootstrap(**self.args)
        invalid = [raw + b' ', raw.rstrip(b'\n'), b'\xef\xbb\xbf' + raw, b'\xff', b'[]', bytearray(raw),
                   raw.replace(b'"version":2', b'"version":2,"version":2'), b' ' * (pin.MAX_PIN + 1)]
        for data in invalid:
            with self.subTest(prefix=data[:24]), self.assertRaises(ValueError):
                pin.decode_bootstrap(data, path=key(data), **self.approvals())
        for bad_path in (key(raw + b' '), 'current.json', path + '.tmp', path.replace(digest(raw), digest(raw).upper())):
            with self.subTest(path=bad_path), self.assertRaises(ValueError):
                pin.bootstrap_references(raw, path=bad_path, **self.approvals())
        for field, approval, limit in [('incumbent_index_activation', 'trusted_index_activation_sha256', pin.MAX_ACTIVATION),
                                        ('incumbent_index_manifest', 'trusted_index_manifest_sha256', pin.MAX_INDEX_MANIFEST),
                                        ('bootstrap_raw_activation', 'approved_bootstrap_activation_sha256', pin.MAX_ACTIVATION)]:
            snapshot = self.args[field]
            for data in (snapshot + b' ', b'', bytearray(snapshot), b' ' * (limit + 1),
                         b'{"field":1,"field":1}\n', b'{"field":"\\ud800"}\n'):
                with self.subTest(field=field, prefix=data[:18]), self.assertRaises(ValueError):
                    pin.make_bootstrap(**{**self.args, field: data, approval: digest(data)})
        # Embedded snapshots are also bounded, even in an otherwise canonical
        # and newly keyed pin whose exact manifest digest has been replaced.
        value = json.loads(raw)
        value['incumbent_index_manifest']['corpus_migration'] = 'x' * pin.MAX_INDEX_MANIFEST
        new_sha = digest(lifecycle.canonical(value['incumbent_index_manifest']))
        value['incumbent_index_activation']['sha256'] = new_sha
        value['bootstrap_raw_activation']['index_activation']['sha256'] = new_sha
        oversized = lifecycle.canonical(value)
        with self.assertRaisesRegex(ValueError, 'incumbent index manifest bytes'):
            lifecycle.references(value, key(oversized))

    def test_bootstrap_envelope_is_not_a_v1_update_or_parent_raw_pin(self):
        path, raw = pin.make_bootstrap(**self.args)
        v1_approval = self.args['approved_bootstrap_activation_sha256']
        for fn in (pin.decode, pin.references):
            with self.assertRaises(ValueError):
                fn(raw, path=path, approved_child_activation_sha256=v1_approval)
        for changes in ({'version': True}, {'version': 1}, {'version': 2.0}, {'version': 3},
                        {'kind': 'ccrd-raw-staging-pin'}, {'status': 'committed'}, {'bucket': 'wrong/bucket'},
                        {'parent_raw_activation': None}, {'candidate_index_activation': {}}, {'references': []}):
            value = {**json.loads(raw), **changes}
            changed = lifecycle.canonical(value)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                lifecycle.references(value, key(changed))

    def test_raw_shape_source_commit_content_paths_and_sizes(self):
        original = json.loads(self.args['bootstrap_raw_activation'])
        mutations = [lambda r: r.update(version=True), lambda r: r.update(version=1.0),
                     lambda r: r.update(extra_paths=[]), lambda r: r.update(source_commit='a' * 40),
                     lambda r: r['archive'].update(bytes=pin.MAX_ARCHIVE + 1),
                     lambda r: r['archive'].update(path='raw-corpus/v1/archives/some.zip'),
                     lambda r: r['manifest'].update(bytes=True),
                     lambda r: r['manifest'].update(bytes=pin.MAX_MANIFEST + 1),
                     lambda r: r['base_metadata'].update(bytes=r['base_metadata']['bytes'] + 1),
                     lambda r: r.update(overlay={'path': '../overlay.txt', **identity(b'wrong')})]
        for i, change in enumerate(mutations):
            modified = copy.deepcopy(original)
            change(modified)
            with self.subTest(mutation=i), self.assertRaises(ValueError):
                pin.make_bootstrap(**self.bind(self.manifest, modified))
        for changes in ({'version': True}, {'version': 1.0}, {'bucket': 'wrong/bucket'},
                        {'path': 'current.json'}, {'path': f"generations/ccrd-four-{'e' * 64}/manifest.json"},
                        {'extra': 'ignored'}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                pin.make_bootstrap(**self.bind(self.manifest, original, {**self.index_activation, **changes}))

    def test_full_reapproved_index_still_requires_known_immutable_direct_references(self):
        release_value = json.loads(self.args['bootstrap_raw_activation'])
        changes = [lambda m: m.update(format=2.0), lambda m: m.update(unknown_ref={}),
                   lambda m: m['source_archive'].update(path='unexpected-reference'),
                   lambda m: m['databases'].pop('CW'), lambda m: m['databases']['RMRB'].update(text_rows=True),
                   lambda m: m['databases']['RMRB'].update(path=f"indexes/newspapers/RMRB/{'f' * 64}.sqlite3"),
                   lambda m: m['databases']['RMRB'].update(bytes=pin.MAX_NEWSPAPER_DATABASE + 1),
                   lambda m: m['databases']['CW'].update(path='generations/ccrd-%2e/CW.sqlite3'),
                   lambda m: m['databases']['CW'].update(bytes=pin.MAX_INDEX_MEMBER + 1),
                   lambda m: m['metadata'].pop(0), lambda m: m['metadata'].append(dict(m['metadata'][0])),
                   lambda m: m['metadata'][0].update(bucket='wrong/bucket'),
                   lambda m: m['metadata'][0].update(path=m['metadata'][0]['path'] + '/../../current.json'),
                   lambda m: m['metadata'][0].update(bytes=0), lambda m: m['metadata'][0].update(role=[]),
                   lambda m: m['archives'].pop(0), lambda m: m['archives'].append(dict(m['archives'][0])),
                   lambda m: m['archives'][0].update(sha256='A' * 64),
                   lambda m: m['archives'][0].update(bytes=pin.MAX_INDEX_MEMBER + 1),
                   lambda m: m['archives'][0].update(year=1976.0), lambda m: m['archives'][0].update(source=[]),
                   lambda m: m['archives'][0].update(path=m['archives'][0]['path'] + '.tmp'),
                   lambda m: m['source_overrides'].update({'CW/not-approved.txt': identity(b'not pinned')})]
        for i, change in enumerate(changes):
            manifest = copy.deepcopy(self.manifest)
            change(manifest)
            with self.subTest(mutation=i), self.assertRaises(ValueError):
                pin.make_bootstrap(**self.bind(manifest, release_value))
        # Preserved hash-addressed newspaper DBs may legitimately exceed 4 GiB.
        manifest = copy.deepcopy(self.manifest)
        manifest['databases']['RMRB']['bytes'] = pin.MAX_NEWSPAPER_DATABASE
        pin.make_bootstrap(**self.bind(manifest, release_value))

    def test_existing_gc_paths_keep_blockers_for_valid_and_noncanonical_bootstrap(self):
        path, raw = pin.make_bootstrap(**self.args)
        store, directories, counts = build_legacy()
        live = LegacyLive(directories, counts)
        before_pin = gc.legacy_plan(store, client=live)
        store.put(path, raw)
        refs = pin.bootstrap_references(raw, path=path, **self.approvals())
        self.assertEqual(gc.index_control_pins(store), ({path: digest(raw)},
                         {r['path']: r for r in refs if r['path'].startswith(gc.INDEX_PREFIXES)}))
        with self.assertRaisesRegex(gc.Blocker, 'raw staging pin member verification'):
            gc.legacy_plan(store, client=live)
        with patch.object(gc.reader_gc_chm_window, 'require_clear'), self.assertRaisesRegex(
                gc.Blocker, 'raw staging pin member verification'):
            gc.legacy_apply(store, before_pin, client=live)
        self.assertEqual(store.deleted, [])

        memory = MemoryStore()
        memory.put(pin.BUCKET, path, raw)
        reader = graph.ReferenceGraph(memory)
        report = reader.build()
        self.assertEqual(reader.expected_resources, {(r['bucket'], r['path']): r for r in refs})
        self.assertFalse(report['graph_complete'])
        self.assertTrue(all(not entry['candidates'] for entry in report['buckets'].values()))
        self.assertTrue(any('collection remains blocked' in item for item in report['blockers']))

        store.put(path, raw + b' ')
        with self.assertRaisesRegex(gc.Blocker, 'invalid JSON document'):
            gc.index_control_pins(store)
        memory.put(pin.BUCKET, path, raw + b' ')
        self.assertIsNone(graph.ReferenceGraph(memory).load((pin.BUCKET, path)))

    def complete_pin(self):
        manifest = copy.deepcopy(self.manifest)
        objects = {}
        for name, ref in manifest['databases'].items():
            body = f'synthetic {name} database'.encode()
            ref.update(identity(body))
            if name == 'RMRB':
                ref['path'] = f"indexes/newspapers/{name}/{ref['sha256']}.sqlite3"
            objects[ref['path']] = body
        for ref in [*manifest['metadata'], *manifest['archives']]:
            body = ref['path'].encode()
            ref.update(identity(body))
            if ref['path'].endswith('/data/search_data.json.gz'):
                manifest['base_metadata_sha256'] = ref['sha256']
            objects[ref['path']] = body
        overlay = b'synthetic overlay'
        with patch.object(self, 'manifest', manifest):
            args = self.snapshots(overlay=overlay)
        path, raw = pin.make_bootstrap(**args)
        activation = json.loads(args['bootstrap_raw_activation'])
        for name, body in [('archive', self.archive), ('manifest', self.raw_manifest),
                           ('base_metadata', self.base_metadata), ('overlay', overlay)]:
            objects[activation[name]['path']] = body
        index_path = activation['index_activation']['path']
        objects[index_path] = args['incumbent_index_manifest']
        objects[path] = raw
        return path, index_path, objects, activation

    def fixture_stores(self, objects):
        legacy, _, _ = build_legacy(orphan=True)
        legacy.objects.update(objects)
        reader = MemoryStore()
        # Keep wire bytes, including .gz suffixes; MemoryStore.put compresses them.
        reader.objects[pin.BUCKET].update(objects)
        for store in (legacy, reader):
            exact_digest_spy(store)
            store.delete = Mock(side_effect=AssertionError('read-only verification called delete'))
            store.put_json = Mock(side_effect=AssertionError('read-only verification wrote state'))
        return legacy, reader

    def test_complete_pin_report_protects_every_member_without_authorizing_collection(self):
        path, manifest, objects, _ = self.complete_pin()
        sibling = manifest.rsplit('/', 1)[0] + '/retained-sibling.txt'
        legacy, reader = self.fixture_stores(objects)
        legacy.objects[sibling] = b'conservatively retained with the pinned generation'
        plan = gc.legacy_plan(legacy, keep_generations=1, verify_live=False, verify_bootstrap_pins=True)
        self.assertEqual(plan['verified_bootstrap_pins'], [path])
        self.assertFalse(plan['deletion_enabled'])
        pinned_index_paths = {p for p in objects if p.startswith(gc.INDEX_PREFIXES)} | {sibling}
        self.assertLessEqual(pinned_index_paths, plan['protected_sizes'].keys())
        self.assertEqual(plan['candidates'], [])
        self.assertEqual(plan['candidate_sizes'], {})
        plan_without_marker = {k: v for k, v in plan.items() if k != 'verified_bootstrap_pins'}
        for diagnostic in (plan, plan_without_marker):
            with self.assertRaisesRegex(gc.Blocker, 'cannot authorize collection'):
                gc.legacy_apply(legacy, diagnostic)
            with self.assertRaisesRegex(gc.Blocker, 'cannot be written as collection journals'):
                gc.write_legacy_journal(legacy, diagnostic)

        unused = 'objects/unreferenced.bin'
        reader.put(graph.READER_ASSETS_BUCKET, unused, b'unrelated')
        reference = graph.ReferenceGraph(reader, verify_bootstrap_pins=True)
        report = reference.build()
        self.assertTrue(report['graph_complete'], report['blockers'])
        self.assertEqual(report['verified_bootstrap_pins'], [path])
        self.assertFalse(report['deletion_enabled'])
        self.assertLessEqual({(pin.BUCKET, p) for p in objects}, reference.references)
        self.assertEqual(report['buckets'][graph.READER_ASSETS_BUCKET]['unreferenced'], [unused])
        self.assertTrue(all(not entry['candidates'] for entry in report['buckets'].values()))
        with self.assertRaisesRegex(RuntimeError, 'cannot authorize orphan observations'):
            graph.plan_retention({}, report, 0, 0)
        with self.assertRaisesRegex(RuntimeError, 'cannot authorize collection'):
            collect.collect(reader, Mock(), reference, report, {}, apply=True)
        report_without_marker = {k: v for k, v in report.items() if k != 'verified_bootstrap_pins'}
        with self.assertRaisesRegex(RuntimeError, 'cannot authorize collection'):
            collect.collect(reader, Mock(), reference, report_without_marker, {}, apply=True)
        for store in (legacy, reader):
            fetched = [(call.args, call.kwargs['expected_bytes']) for call in store.digest.call_args_list
                       if 'expected_bytes' in call.kwargs]
            self.assertCountEqual(fetched, [((pin.BUCKET, p), len(raw)) for p, raw in objects.items()])
            store.delete.assert_not_called()
            store.put_json.assert_not_called()

    def test_collection_pin_verification_enables_legacy_collection_after_member_proof(self):
        path, manifest, objects, _ = self.complete_pin()
        legacy, _ = self.fixture_stores(objects)
        legacy.delete = Store.delete.__get__(legacy)
        legacy.put_json = Store.put_json.__get__(legacy)
        with patch.object(gc.reader_gc_chm_window, 'require_clear'):
            plan = gc.legacy_plan(legacy, keep_generations=1, verify_live=False,
                                  verify_collection_pins=True)
            self.assertEqual(plan['verified_collection_pins'], [path])
            self.assertNotIn('verified_bootstrap_pins', plan)
            self.assertFalse(plan['deletion_enabled'])
            pinned_index_paths = {p for p in objects if p.startswith(gc.INDEX_PREFIXES)}
            self.assertLessEqual(pinned_index_paths, plan['protected_sizes'].keys())
            self.assertIn('generations/gen-orphan/CCRD.sqlite3', plan['candidates'])
            gc.legacy_apply(legacy, plan)
        self.assertTrue(plan['complete'])
        self.assertNotIn('generations/gen-orphan/CCRD.sqlite3', legacy.objects)
        self.assertTrue(pinned_index_paths <= legacy.objects.keys())
        self.assertIn(path, legacy.objects)

    def test_collection_pin_verification_fails_closed_on_member_drift(self):
        path, manifest, objects, activation = self.complete_pin()
        changed = activation['base_metadata']['path']
        objects[changed] = b'x' * len(objects[changed])
        legacy, _ = self.fixture_stores(objects)
        with self.assertRaisesRegex(gc.Blocker, 'bootstrap pin verification SHA-256 mismatch'):
            gc.legacy_plan(legacy, keep_generations=1, verify_live=False,
                           verify_collection_pins=True)
        legacy.delete.assert_not_called()
        legacy.put_json.assert_not_called()

    def test_collection_pin_verification_without_pins_allows_normal_collection(self):
        legacy, _, _ = build_legacy(orphan=True)
        with patch.object(gc.reader_gc_chm_window, 'require_clear'):
            plan = gc.legacy_plan(legacy, keep_generations=1, verify_live=False,
                                  verify_collection_pins=True)
        self.assertEqual(plan['verified_collection_pins'], [])
        self.assertIn('generations/gen-orphan/CCRD.sqlite3', plan['candidates'])

    def test_cli_collection_pin_mode_requires_legacy_scope_and_is_exclusive(self):
        with patch.object(gc, 'HubBucketStore') as legacy_store:
            for argv in (
                    ['--scope', 'ocr', '--verify-collection-pins'],
                    ['--scope', 'legacy-generations', '--verify-bootstrap-pins',
                     '--verify-collection-pins']):
                with self.subTest(argv=argv), self.assertRaises(SystemExit) as err:
                    gc.main(argv)
                self.assertEqual(err.exception.code, 2)
        legacy_store.assert_not_called()

    def test_incomplete_drifted_and_unknown_bytes_fail_closed(self):
        path, manifest, good, activation = self.complete_pin()
        db = next(p for p in good if p.startswith('indexes/newspapers/'))
        for target, change in ((activation['archive']['path'], 'absent'), (manifest, 'absent'),
                               (activation['base_metadata']['path'], 'truncated'), (db, 'same length'),
                               (activation['manifest']['path'], 'read denied'), (path, 'noncanonical')):
            with self.subTest(target=target, change=change):
                objects = good.copy()
                if change == 'absent':
                    del objects[target]
                elif change == 'truncated':
                    objects[target] = objects[target][:-1]
                elif change == 'same length':
                    objects[target] = b'x' * len(objects[target])
                elif change == 'noncanonical':
                    objects[target] += b' '
                legacy, reader = self.fixture_stores(objects)
                if change == 'read denied':
                    def deny(bucket, name, *, expected_bytes=None):
                        if name == target and expected_bytes is not None:
                            raise PermissionError('fixture denied GET')
                        return digest(reader.read_bytes(bucket, name))
                    for store in (legacy, reader):
                        store.digest.side_effect = deny
                with self.assertRaises(gc.Blocker):
                    gc.legacy_plan(legacy, verify_live=False, verify_bootstrap_pins=True)
                report = graph.ReferenceGraph(reader, verify_bootstrap_pins=True).build()
                self.assertFalse(report['graph_complete'], report)
                self.assertEqual(report['verified_bootstrap_pins'], [])
                self.assertTrue(all(not entry['candidates'] for entry in report['buckets'].values()))
                for store in (legacy, reader):
                    store.delete.assert_not_called()
                    store.put_json.assert_not_called()

    def test_new_pin_namespace_entry_at_final_listing_blocks_both_reports(self):
        _, _, objects, _ = self.complete_pin()
        legacy, reader = self.fixture_stores(objects)
        for store in (legacy, reader):
            listing = store.list_files
            def list_files(bucket, prefixes, listing=listing):
                paths = listing(bucket, prefixes)
                if bucket == pin.BUCKET and prefixes == (pin.PIN_PREFIX,):
                    return paths | {pin.PIN_PREFIX + 'late.tmp'}
                return paths
            store.list_files = list_files
        with self.assertRaisesRegex(gc.Blocker, 'pin inventory changed'):
            gc.legacy_plan(legacy, verify_live=False, verify_bootstrap_pins=True)
        report = graph.ReferenceGraph(reader, verify_bootstrap_pins=True).build()
        self.assertFalse(report['graph_complete'])
        self.assertIn('raw staging pin inventory changed during verification', report['blockers'])

    def test_same_key_pin_overwrite_during_final_listing_blocks_both_reports(self):
        path, _, objects, _ = self.complete_pin()
        legacy, reader = self.fixture_stores(objects)
        modified = b'x' + objects[path][1:]
        for store, rows in ((legacy, legacy.objects), (reader, reader.objects[pin.BUCKET])):
            listing = store.list_files
            def list_files(bucket, prefixes, listing=listing, rows=rows):
                paths = listing(bucket, prefixes)
                if bucket == pin.BUCKET and prefixes == (pin.PIN_PREFIX,):
                    rows[path] = modified
                return paths
            store.list_files = list_files
        with self.assertRaisesRegex(gc.Blocker, 'pin verification SHA-256 mismatch'):
            gc.legacy_plan(legacy, verify_live=False, verify_bootstrap_pins=True)
        report = graph.ReferenceGraph(reader, verify_bootstrap_pins=True).build()
        self.assertFalse(report['graph_complete'])
        self.assertEqual(report['verified_bootstrap_pins'], [])
        self.assertIn(f'bootstrap pin verification SHA-256 mismatch: {pin.BUCKET}:{path}', report['blockers'])

    def test_no_pins_is_not_a_successful_bootstrap_verification(self):
        legacy, reader = self.fixture_stores({})
        with self.assertRaisesRegex(gc.Blocker, 'no v2 bootstrap pins'):
            gc.legacy_plan(legacy, verify_live=False, verify_bootstrap_pins=True)
        report = graph.ReferenceGraph(reader, verify_bootstrap_pins=True).build()
        self.assertFalse(report['graph_complete'])
        self.assertEqual(report['verified_bootstrap_pins'], [])
        self.assertIn('no v2 bootstrap pins were found to verify', report['blockers'])

    def test_unreadable_pin_that_disappears_cannot_yield_empty_success(self):
        path, _, objects, _ = self.complete_pin()
        _, reader = self.fixture_stores(objects)
        read = reader.read_bytes
        def disappear(bucket, name):
            if (bucket, name) == (pin.BUCKET, path):
                reader.objects[bucket].pop(name, None)
                raise FileNotFoundError(name)
            return read(bucket, name)
        reader.read_bytes = disappear
        report = graph.ReferenceGraph(reader, verify_bootstrap_pins=True).build()
        self.assertFalse(report['graph_complete'])
        self.assertEqual(report['verified_bootstrap_pins'], [])
        self.assertIn('not every observed raw staging pin was validated as a v2 bootstrap root', report['blockers'])

    def test_conflicting_hash_in_retained_index_manifest_blocks_legacy_verification(self):
        _, _, objects, _ = self.complete_pin()
        legacy, _ = self.fixture_stores(objects)
        active = json.loads(legacy.objects[gc.LEGACY_CURRENT])
        shared = 'generations/ccrd-older-index/CCRD.sqlite3'
        active['databases']['CCRD'].update(path=shared, bytes=len(objects[shared]), sha256='f' * 64)
        # The prior manifest is intentionally not the current pointer but its
        # dependency on this key is independent and cannot be overwritten by the pin.
        prior = json.loads(legacy.objects['generations/gen-prev/manifest.json'])
        prior['databases']['CCRD'] = active['databases']['CCRD']
        legacy.put('generations/gen-prev/manifest.json', prior)
        with self.assertRaisesRegex(gc.Blocker, 'conflicting bootstrap pin and retained index identity'):
            gc.legacy_plan(legacy, verify_live=False, verify_bootstrap_pins=True)
        legacy.delete.assert_not_called()

    def test_legacy_cli_read_failure_replaces_a_success_report_without_provider_details(self):
        path, _, objects, _ = self.complete_pin()
        for target in ('control LIST', 'pin GET'):
            with self.subTest(target=target), tempfile.TemporaryDirectory() as directory:
                legacy, _ = self.fixture_stores(objects)
                listing, read = legacy.list_files, legacy.read_bytes
                def list_files(bucket, prefixes):
                    if target == 'control LIST' and prefixes == ('control/',):
                        raise PermissionError('synthetic provider error detail')
                    return listing(bucket, prefixes)
                def read_bytes(bucket, name):
                    if target == 'pin GET' and name == path:
                        raise PermissionError('synthetic provider error detail')
                    return read(bucket, name)
                output = Path(directory) / 'report.json'
                gc.write_output(output, {'verified_bootstrap_pins': [path], 'old_success': True})
                with patch.object(legacy, 'list_files', side_effect=list_files), \
                        patch.object(legacy, 'read_bytes', side_effect=read_bytes), \
                        patch.object(gc, 'HubBucketStore', return_value=legacy), redirect_stdout(io.StringIO()) as stdout:
                    self.assertEqual(gc.main(['--scope', 'legacy-generations', '--verify-bootstrap-pins',
                                              '--skip-live', '--output', str(output)]), 2)
                raw = output.read_text(encoding='utf-8')
                report = json.loads(raw)
                self.assertNotIn('old_success', report)
                self.assertEqual(report['kind'], gc.BOOTSTRAP_REPORT_KIND)
                self.assertEqual(report['verified_bootstrap_pins'], [])
                self.assertFalse(report['deletion_enabled'])
                self.assertFalse(report['applied'])
                self.assertIn('PermissionError', raw)
                self.assertNotIn('synthetic provider error detail', raw + stdout.getvalue())
                legacy.delete.assert_not_called()
                legacy.put_json.assert_not_called()

    def test_cli_rejects_verification_with_any_write_option_before_store_init(self):
        with patch.object(gc, 'HubBucketStore') as legacy_store, self.assertRaises(SystemExit) as err:
            gc.main(['--scope', 'legacy-generations', '--verify-bootstrap-pins', '--apply'])
        self.assertEqual(err.exception.code, 2)
        legacy_store.assert_not_called()
        for option in ('--record-observations', '--allow-incomplete'):
            with self.subTest(option=option), patch('sys.argv', ['reader_gc_graph.py', '--verify-bootstrap-pins',
                        option, '--output', 'unused.json']), patch.object(graph, 'HubBucketStore') as reader_store, \
                    self.assertRaises(SystemExit) as err:
                graph.main()
            self.assertEqual(err.exception.code, 2)
            reader_store.assert_not_called()


if __name__ == '__main__':
    unittest.main()
