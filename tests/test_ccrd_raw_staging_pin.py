"""Synthetic, offline raw staging pins; no bucket, Space or production calls."""
import copy
import hashlib
import importlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest.mock import patch
from urllib.parse import quote

from scripts import ccrd_lifecycle as lifecycle
from scripts import ccrd_raw_staging_pin as pin


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def ident(raw):
    return {'bytes': len(raw), 'sha256': digest(raw)}


def raw_ref(raw, directory, extension):
    return {'path': f'raw-corpus/v1/{directory}/{digest(raw)}.{extension}', **ident(raw)}


def index(old, planner):
    generation = 'ccrd-four-' + 'd' * 64
    prefix = f'generations/{generation}/'
    databases = {}
    for name in ('CCRD', 'CW', 'RMRB', 'PLA'):
        databases[name] = {'path': f'{prefix}{name}.sqlite3', 'bytes': 1, 'sha256': 'a' * 64,
                           'documents': 1, 'fts_rows': 1}
        if name in ('RMRB', 'PLA'):
            databases[name].update(source=name, index_profile='newspaper-hybrid-texts-v1', text_rows=1)
    metadata = [{'bucket': pin.BUCKET, 'path': prefix + name, 'bytes': 1, 'sha256': 'b' * 64, 'role': 'runtime'}
                for name in sorted(planner.assembly.transport.METADATA_FILES)]
    archives = [{'bucket': pin.BUCKET, 'path': f'{prefix}archives/{name}/{name}-1976.tar.gz',
                 'bytes': 1, 'sha256': 'c' * 64, 'role': 'runtime', 'source': name,
                 'year': 1976, 'documents': 1} for name in ('RMRB', 'PLA')]
    value = {'format': 2, 'kind': 'ccrd-four-source-generation', 'generation': generation,
             'tokenizer_version': lifecycle.TOKENIZER, 'base_metadata_sha256': 'b' * 64,
             'databases': databases, 'metadata': metadata, 'archives': archives,
             'source_overrides': {pin.CW0: {**ident(old), 'url': 'https://example.invalid/old'}}}
    # A parent pointer need not be canonical. Its exact bytes, not parsed JSON,
    # are what the parent activation, description and pin must bind.
    return json.dumps(value, ensure_ascii=False).encode('utf-8'), value


def description(pointer, parent, old, new, planner):
    prefix = f"generations/{parent['generation']}/"
    metadata = {name: {'source': 'candidate' if name in planner.patch.PATHS else 'parent',
                       'parent_path': prefix + name,
                       'sha256': ('d' if name in planner.patch.PATHS else 'b') * 64,
                       'bytes': 2 if name in planner.patch.PATHS else 1}
                for name in planner.assembly.transport.METADATA_FILES}
    result = {'version': 1, 'kind': 'ccrd-cw0-local-four-source-candidate',
              'parent_generation': parent['generation'], 'parent_pointer_sha256': digest(pointer),
              'old_text': ident(old), 'new_text': ident(new),
              'source_observation': {**ident(new), 'revision': 'a' * 40,
                                     'url': f"{pin.preflight.source.UPSTREAM_REPO}/{'a' * 40}/"
                                            + quote(pin.preflight.source.UPSTREAM_PATHS[0], safe='/'),
                                     'source_stable': True, 'remote_writes': 0},
              'cw_database': {'parent_path': parent['databases']['CW']['path'], 'sha256': 'e' * 64, 'bytes': 2},
              'preserved_databases': {name: parent['databases'][name] for name in ('CCRD', 'RMRB', 'PLA')},
              'metadata': metadata, 'archives': parent['archives'],
              'metadata_target_files': sorted(planner.patch.PATHS),
              'non_target_database_audit': {'non_target_rows': {'documents': 0, 'fts': 0, 'anchors': 0, 'metadata': 2},
                                            'old_posting_rows': 3, 'new_posting_rows': 4,
                                            'changed_posting_keys_checked': 1, 'sqlite_integrity': 'ok', 'seconds': 0.1},
              'remaining': ['verify source and parent against remote at publication time'],
              'publication_ready': False, 'remote_writes': 0}
    normalized = {**result, 'non_target_database_audit': {k: v for k, v in result['non_target_database_audit'].items() if k != 'seconds'}}
    result['candidate_identity'] = digest(lifecycle.canonical(normalized))
    return result


def activation(manifest, manifest_sha):
    return {'version': 1, 'kind': 'ccrd-index-activation', 'bucket': pin.BUCKET,
            'path': f"generations/{manifest['generation']}/manifest.json", 'sha256': manifest_sha}


class PinTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # ijson is only imported by a helper and is not used by the real
        # planner. Missing dependencies are separately tested fail-closed.
        cls.modules = patch.dict(sys.modules, {} if importlib.util.find_spec('ijson') else
                                 {'ijson': types.ModuleType('ijson')})
        cls.modules.start()
        cls.addClassCleanup(cls.modules.stop)
        cls.planner = importlib.import_module('scripts.ccrd_staging_plan')

    def setUp(self):
        self.base = '旧的 CW:0\n'.encode()
        self.new = '新的 CW:0\n'.encode()
        self.archive = raw_ref(b'synthetic ZIP identity', 'archives', 'zip')
        self.manifest = raw_ref(b'synthetic JSONL identity', 'manifests', 'jsonl')
        self.base_metadata = raw_ref(b'synthetic baseline metadata', 'metadata', 'json.gz')
        metadata_patch = patch.object(pin.raw_release, 'BASE_METADATA',
                                      (self.base_metadata['bytes'], self.base_metadata['sha256']))
        metadata_patch.start()
        self.addCleanup(metadata_patch.stop)
        self.pointer, self.parent = index(self.base, self.planner)
        self.description = description(self.pointer, self.parent, self.base, self.new, self.planner)
        self.plan = self.planner.make(self.pointer, copy.deepcopy(self.description))
        self.parent_raw = {'version': 1, 'kind': 'ccrd-raw-activation', 'bucket': pin.BUCKET,
                           'source_commit': pin.SOURCE_COMMIT, 'index_activation': activation(self.parent, digest(self.pointer)),
                           'archive': self.archive, 'manifest': self.manifest,
                           'base_metadata': self.base_metadata, 'overlay': None}
        self.child_raw = {**self.parent_raw, 'index_activation': activation(self.plan['manifest'], self.plan['manifest_sha256']),
                          'overlay': raw_ref(self.new, 'objects', 'txt')}
        self.approved = lifecycle.canonical(self.description)
        self.args = {'parent_raw_activation': lifecycle.canonical(self.parent_raw), 'parent_index_pointer': self.pointer,
                     'candidate_raw_activation': lifecycle.canonical(self.child_raw), 'approved_description': self.approved,
                     'parent_activation_sha256': digest(lifecycle.canonical(self.parent_raw)),
                     'parent_pointer_sha256': digest(self.pointer), 'approved_description_sha256': digest(self.approved),
                     'approved_child_activation_sha256': digest(lifecycle.canonical(self.child_raw)),
                     'trusted_base_manifest_sha256': self.manifest['sha256'], 'base_cw0': ident(self.base)}

    def make(self, **changes):
        return pin.make(**{**self.args, **changes})

    def validate_value(self, value):
        raw = lifecycle.canonical(value)
        return self.decode(raw, pin.PIN_PREFIX + digest(raw) + '.json')

    def decode(self, raw, path):
        return pin.decode(raw, path=path, approved_child_activation_sha256=self.args['approved_child_activation_sha256'])

    def references(self, raw, path):
        return pin.references(raw, path=path, approved_child_activation_sha256=self.args['approved_child_activation_sha256'])

    def test_canonical_deterministic_pin_and_complete_declared_union(self):
        key, raw = self.make()
        self.assertEqual((key, raw), self.make())
        self.assertEqual(key, pin.PIN_PREFIX + digest(raw) + '.json')
        value = self.decode(raw, key)
        self.assertEqual(raw, lifecycle.canonical(value))
        self.assertEqual(value['status'], 'staging')
        self.assertEqual(value['candidate_identity'], self.description['candidate_identity'])
        self.assertEqual(bytes.fromhex(value['parent_pointer_hex']), self.pointer)
        self.assertEqual(bytes.fromhex(value['description_hex']), self.approved)
        refs = self.references(raw, key)
        self.assertIn(self.base_metadata['path'], {ref['path'] for ref in refs})
        self.assertEqual(refs, sorted(refs, key=lambda r: (r['bucket'], r['path'])))
        self.assertEqual(len(refs), len({(r['bucket'], r['path']) for r in refs}))
        expected = [*lifecycle.references(self.parent, self.parent_raw['index_activation']['path']),
                    *lifecycle.references(self.plan['manifest'], self.child_raw['index_activation']['path'])]
        expected += [{'bucket': pin.BUCKET, **r, 'role': 'runtime'} for r in
                     (self.archive, self.manifest, self.base_metadata, self.child_raw['overlay'])]
        for act, content in ((self.parent_raw['index_activation'], self.pointer),
                             (self.child_raw['index_activation'], lifecycle.canonical(self.plan['manifest']))):
            expected.append({'bucket': pin.BUCKET, 'path': act['path'], 'bytes': len(content),
                             'sha256': act['sha256'], 'role': 'runtime'})
        self.assertEqual(refs, pin._union(expected))
        self.assertTrue(all(set(r) == {'bucket', 'path', 'bytes', 'sha256', 'role'} for r in refs))
        self.assertFalse(any(r['path'] in {'current.json', 'data/index-release.json', 'data/raw-release.json'} for r in refs))

    def test_retains_old_and_new_overlay_and_exact_parent_identity(self):
        old_overlay = raw_ref(self.base, 'objects', 'txt')
        parent = {**self.parent_raw, 'overlay': old_overlay}
        parent_bytes = lifecycle.canonical(parent)
        key, raw = self.make(parent_raw_activation=parent_bytes, parent_activation_sha256=digest(parent_bytes))
        paths = {r['path'] for r in self.references(raw, key)}
        self.assertIn(old_overlay['path'], paths)
        self.assertIn(self.child_raw['overlay']['path'], paths)
        self.assertNotEqual(key, self.make()[0])

    def test_null_candidate_overlay_must_match_authenticated_base_identity(self):
        # Parent may itself be an overlay, with a candidate returning to base.
        parent = {**self.parent_raw, 'overlay': raw_ref(self.base, 'objects', 'txt')}
        child = {**self.child_raw, 'overlay': None}
        parent_bytes = lifecycle.canonical(parent)
        args = {'parent_raw_activation': parent_bytes, 'parent_activation_sha256': digest(parent_bytes),
                'candidate_raw_activation': lifecycle.canonical(child),
                'approved_child_activation_sha256': digest(lifecycle.canonical(child)), 'base_cw0': ident(self.new)}
        key, raw = self.make(**args)
        self.assertNotIn(self.child_raw['overlay']['path'], {r['path'] for r in pin.references(
            raw, path=key, approved_child_activation_sha256=args['approved_child_activation_sha256'])})
        with self.assertRaisesRegex(ValueError, 'candidate raw CW:0'):
            self.make(**{**args, 'base_cw0': ident(self.base)})

    def test_parent_pointer_and_approval_digest_changes_fail_closed(self):
        for field, value in [('parent_pointer_sha256', '0' * 64), ('parent_activation_sha256', '0' * 64),
                             ('approved_child_activation_sha256', '0' * 64), ('approved_description_sha256', '0' * 64),
                             ('trusted_base_manifest_sha256', '0' * 64),
                             ('parent_index_pointer', self.pointer + b' '), ('approved_description', self.approved + b' '),
                             ('base_cw0', ident(b'wrong'))]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.make(**{field: value})
        # Re-approving only the changed bytes is not enough: the plan and
        # activation also pin the original pointer identity.
        altered = self.pointer + b' '
        with self.assertRaises(ValueError):
            self.make(parent_index_pointer=altered, parent_pointer_sha256=digest(altered))

    def test_reapproved_changed_candidate_has_distinct_key_and_plan(self):
        desc = copy.deepcopy(self.description)
        desc['cw_database']['sha256'] = 'f' * 64
        normalized = {**desc, 'non_target_database_audit': {k: v for k, v in desc['non_target_database_audit'].items() if k != 'seconds'}}
        normalized.pop('candidate_identity')
        desc['candidate_identity'] = digest(lifecycle.canonical(normalized))
        desc_raw = lifecycle.canonical(desc)
        plan = self.planner.make(self.pointer, desc)
        child = {**self.child_raw, 'index_activation': activation(plan['manifest'], plan['manifest_sha256'])}
        key, raw = self.make(approved_description=desc_raw, approved_description_sha256=digest(desc_raw),
                             candidate_raw_activation=lifecycle.canonical(child),
                             approved_child_activation_sha256=digest(lifecycle.canonical(child)))
        self.assertNotEqual(key, self.make()[0])
        self.assertNotEqual(pin.decode(raw, path=key, approved_child_activation_sha256=digest(lifecycle.canonical(child)))
                            ['candidate_identity'], self.description['candidate_identity'])
        with self.assertRaisesRegex(ValueError, 'reproduced staging plan'):
            self.make(approved_description=desc_raw, approved_description_sha256=digest(desc_raw))

    def test_raw_index_plan_binding_and_unknown_fields(self):
        key, raw = self.make()
        original = self.decode(raw, key)
        changes = [lambda v: v.update(extra=True), lambda v: v.update(status='committed'),
                   lambda v: v.update(version=True), lambda v: v.update(bucket='other/bucket'),
                   lambda v: v.update(candidate_identity='f' * 64),
                   lambda v: v['candidate_raw_activation'].update(extra=1),
                   lambda v: v['candidate_raw_activation'].update(bucket='other/bucket'),
                   lambda v: v['candidate_raw_activation'].update(source_commit='a' * 40),
                   lambda v: v['candidate_raw_activation']['index_activation'].update(extra=1),
                   lambda v: v['candidate_raw_activation']['index_activation'].update(sha256='f' * 64),
                   lambda v: v['candidate_raw_activation']['index_activation'].update(path='generations/../manifest.json'),
                   lambda v: v['candidate_raw_activation']['overlay'].update(bytes=True),
                   lambda v: v['candidate_raw_activation']['overlay'].update(path='../bad'),
                   lambda v: v['candidate_raw_activation']['overlay'].update(sha256='A' * 64),
                   lambda v: v['candidate_raw_activation']['overlay'].update(extra=1),
                   lambda v: v['candidate_raw_activation']['archive'].update(bytes=99),
                   lambda v: v['parent_raw_activation']['index_activation'].update(sha256='f' * 64),
                   lambda v: v.pop('base_cw0'), lambda v: v['base_cw0'].update(extra=1)]
        for change in changes:
            v = copy.deepcopy(original); change(v)
            with self.subTest(value=v), self.assertRaises(ValueError):
                self.validate_value(v)
        wrong_overlay = raw_ref(b'other', 'objects', 'txt')
        v = copy.deepcopy(original); v['candidate_raw_activation']['overlay'] = wrong_overlay
        v['candidate_activation_sha256'] = digest(lifecycle.canonical(v['candidate_raw_activation']))
        changed = lifecycle.canonical(v)
        with self.assertRaisesRegex(ValueError, 'candidate raw CW:0'):
            pin.decode(changed, path=pin.PIN_PREFIX + digest(changed) + '.json',
                       approved_child_activation_sha256=v['candidate_activation_sha256'])

    def test_canonical_json_duplicates_utf8_key_conflicts_and_size(self):
        key, raw = self.make()
        invalid = [raw.rstrip(b'\n'), raw + b' ', b'\xef\xbb\xbf' + raw,
                   raw.replace(b'"version":1', b'"version":1,"version":1', 1),
                   raw.replace(b'"status":"staging"', b'"status":NaN'),
                   b'\xff', b'[]', b'{}', bytearray(raw), b' ' * (pin.MAX_PIN + 1)]
        for bad in invalid:
            with self.subTest(prefix=bad[:30]), self.assertRaises(ValueError):
                self.decode(bad, key)
        for bad_path in ('../pin.json', pin.PIN_PREFIX + 'f' * 64 + '.json',
                         pin.PIN_PREFIX + digest(raw).upper() + '.json', pin.PIN_PREFIX + digest(raw) + '.json/extra'):
            with self.subTest(path=bad_path), self.assertRaises(ValueError):
                self.decode(raw, bad_path)
        with self.assertRaises(ValueError):
            self.make(parent_raw_activation=self.args['parent_raw_activation'] + b' ')
        # Duplicate keys also fail in a noncanonical legacy parent pointer.
        duplicate = self.pointer.replace(b'"format": 2', b'"format": 2, "format": 2')
        with self.assertRaises(ValueError):
            self.make(parent_index_pointer=duplicate, parent_pointer_sha256=digest(duplicate))

    def test_conflicting_duplicate_keys_are_never_last_writer_wins(self):
        ref = {'bucket': pin.BUCKET, 'path': 'generations/ccrd-four-' + 'a' * 64 + '/CW.sqlite3',
               'bytes': 1, 'sha256': 'a' * 64, 'role': 'runtime'}
        self.assertEqual(pin._union([ref, dict(ref)]), [ref])
        for changed in ({**ref, 'bytes': 2}, {**ref, 'sha256': 'b' * 64}, {**ref, 'role': 'review'},
                        {**ref, 'bucket': 'wrong/bucket'}, {**ref, 'path': '../bad'}):
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                pin._union([ref, changed])

    def test_conflicting_overlay_identities_in_reproduced_plan_are_rejected(self):
        # Both activations name the same content-addressed key, but claim
        # different sizes. Even a self-consistent index plan cannot mask this.
        parent = {**self.parent_raw, 'overlay': raw_ref(self.base, 'objects', 'txt')}
        parent_bytes = lifecycle.canonical(parent)
        new_id = {'sha256': digest(self.base), 'bytes': len(self.base) + 1}
        desc = copy.deepcopy(self.description)
        desc['new_text'] = new_id
        desc['source_observation'].update(new_id)
        normalized = {**desc, 'non_target_database_audit': {k: v for k, v in desc['non_target_database_audit'].items() if k != 'seconds'}}
        normalized.pop('candidate_identity')
        desc['candidate_identity'] = digest(lifecycle.canonical(normalized))
        desc_raw = lifecycle.canonical(desc)
        plan = self.planner.make(self.pointer, desc)
        child = {**self.child_raw, 'index_activation': activation(plan['manifest'], plan['manifest_sha256']),
                 'overlay': {**parent['overlay'], 'bytes': new_id['bytes']}}
        with self.assertRaisesRegex(ValueError, 'conflicting identities'):
            self.make(parent_raw_activation=parent_bytes, parent_activation_sha256=digest(parent_bytes),
                      candidate_raw_activation=lifecycle.canonical(child),
                      approved_child_activation_sha256=digest(lifecycle.canonical(child)), approved_description=desc_raw,
                      approved_description_sha256=digest(desc_raw))

    def test_child_activation_approval_null_and_overlay_are_not_interchangeable(self):
        parent = {**self.parent_raw, 'overlay': raw_ref(self.base, 'objects', 'txt')}
        parent_bytes = lifecycle.canonical(parent)
        null = {**self.child_raw, 'overlay': None}
        explicit = self.child_raw
        null_bytes, explicit_bytes = lifecycle.canonical(null), lifecycle.canonical(explicit)
        shared = {'parent_raw_activation': parent_bytes, 'parent_activation_sha256': digest(parent_bytes),
                  'base_cw0': ident(self.new)}
        null_key, null_pin = self.make(**shared, candidate_raw_activation=null_bytes,
                                       approved_child_activation_sha256=digest(null_bytes))
        explicit_key, explicit_pin = self.make(**shared, candidate_raw_activation=explicit_bytes,
                                               approved_child_activation_sha256=digest(explicit_bytes))
        self.assertNotEqual(null_key, explicit_key)
        for child, approval in ((null_bytes, digest(explicit_bytes)), (explicit_bytes, digest(null_bytes))):
            with self.subTest(child=child), self.assertRaisesRegex(ValueError, 'child activation approval'):
                self.make(**shared, candidate_raw_activation=child, approved_child_activation_sha256=approval)
        for key, raw, approval in ((null_key, null_pin, digest(explicit_bytes)),
                                   (explicit_key, explicit_pin, digest(null_bytes))):
            for function in (pin.decode, pin.references):
                with self.subTest(function=function.__name__), self.assertRaisesRegex(ValueError, 'approval mismatch'):
                    function(raw, path=key, approved_child_activation_sha256=approval)
        # Even a new content-addressed pin key and a replaced embedded digest
        # cannot make the opposite approval authorize this activation.
        value = pin.decode(null_pin, path=null_key, approved_child_activation_sha256=digest(null_bytes))
        value['candidate_raw_activation'] = explicit
        value['candidate_activation_sha256'] = digest(explicit_bytes)
        forged = lifecycle.canonical(value)
        with self.assertRaisesRegex(ValueError, 'approval mismatch'):
            pin.decode(forged, path=pin.PIN_PREFIX + digest(forged) + '.json',
                       approved_child_activation_sha256=digest(null_bytes))
        with self.assertRaises(TypeError):
            pin.decode(null_pin, path=null_key)
        with self.assertRaises(TypeError):
            pin.references(null_pin, path=null_key)
        with self.assertRaises(TypeError):
            pin.make(**{k: v for k, v in self.args.items() if k != 'approved_child_activation_sha256'})

    def _approved_description_args(self, desc):
        # Recompute every identity, preventing stale hashes from masking the
        # actual field and URL validation under test.
        normalized = {**desc, 'non_target_database_audit':
                      {k: v for k, v in desc['non_target_database_audit'].items() if k != 'seconds'}}
        normalized.pop('candidate_identity', None)
        desc['candidate_identity'] = digest(lifecycle.canonical(normalized))
        desc_raw = lifecycle.canonical(desc)
        plan = self.planner.make(self.pointer, copy.deepcopy(desc))
        child = {**self.child_raw, 'index_activation': activation(plan['manifest'], plan['manifest_sha256'])}
        child_bytes = lifecycle.canonical(child)
        return {'approved_description': desc_raw, 'approved_description_sha256': digest(desc_raw),
                'candidate_raw_activation': child_bytes, 'approved_child_activation_sha256': digest(child_bytes)}

    def test_source_revision_url_matches_exact_preflight_allowlist(self):
        revision = self.description['source_observation']['revision']
        for path in pin.preflight.source.UPSTREAM_PATHS:
            desc = copy.deepcopy(self.description)
            desc['source_observation']['url'] = f'{pin.preflight.source.UPSTREAM_REPO}/{revision}/{quote(path, safe="/")}'
            self.make(**self._approved_description_args(desc))
        original = self.description['source_observation']['url']
        variants = [original.replace(revision, 'master'), original.replace(revision, 'b' * 40),
                    original.replace('raw.githubusercontent.com', 'evil.example'), original + '?x=1',
                    original.replace('%20', ' ', 1), original.replace('%20', '%20%2e%2e%2f', 1)]
        for url in variants:
            desc = copy.deepcopy(self.description); desc['source_observation']['url'] = url
            with self.subTest(url=url), self.assertRaisesRegex(ValueError, 'source URL'):
                self.make(**self._approved_description_args(desc))
        for revision in ('A' * 40, 'a' * 39, 'a' * 40 + '\n'):
            desc = copy.deepcopy(self.description); desc['source_observation']['revision'] = revision
            with self.subTest(revision=revision), self.assertRaisesRegex(ValueError, 'source revision'):
                self.make(**self._approved_description_args(desc))

    def test_description_strict_types_and_unknown_fields_even_when_reapproved(self):
        changes = [lambda d: d.update(version=True), lambda d: d.update(version=1.0),
                   lambda d: d.update(remote_writes=False), lambda d: d.update(remote_writes=0.0),
                   lambda d: d.update(unrecognized={'path': 'unprotected'}),
                   lambda d: d['source_observation'].update(remote_writes=False),
                   lambda d: d['source_observation'].update(extra='unprotected'),
                   lambda d: d['non_target_database_audit'].update(extra={'bucket': pin.BUCKET, 'path': 'unprotected'})]
        for change in changes:
            desc = copy.deepcopy(self.description); change(desc)
            with self.subTest(desc=desc), self.assertRaises(ValueError):
                self.make(**self._approved_description_args(desc))

    def test_index_known_legacy_fields_and_unknown_reference_semantics(self):
        manifest = copy.deepcopy(self.parent)
        manifest.update(builder={'url': 'https://example.invalid/builder.py', 'sha256': 'a' * 64},
                        source_archive={'url': 'https://example.invalid/corpus.tar.gz', 'sha256': 'b' * 64, 'bytes': 12},
                        corpus_migration='cw-root-v1', previous_base_metadata_sha256='c' * 64,
                        previous_index_manifest_sha256='d' * 64)
        manifest['databases']['CCRD'].update(postings=2, snippet_anchors=3)
        manifest['databases']['PLA'].update(postings=2)
        path = self.parent_raw['index_activation']['path']
        pin._index(manifest, path)
        changes = [lambda m: m.update(unrecognized={'bucket': pin.BUCKET, 'path': 'extra'}),
                   lambda m: m['builder'].update(path='extra'), lambda m: m['source_archive'].update(path='extra'),
                   lambda m: m['databases']['CW'].update(extra='x'), lambda m: m['metadata'][0].update(extra='x'),
                   lambda m: m['archives'][0].update(extra='x'), lambda m: m['databases']['CW'].update(postings=True),
                   lambda m: m['databases']['CW'].update(fts_rows=True), lambda m: m.update(format=2.0)]
        for change in changes:
            bad = copy.deepcopy(manifest); change(bad)
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                pin._index(bad, path)

    def test_reapproved_nested_archive_and_database_numeric_types_are_exact(self):
        # JSON True/1 and 1.0/1 compare equal in Python. Archives are
        # copied from the parent by the planner, which accepts even altered
        # boolean/float descriptions. Recompute all approvals and the child.
        mutations = [lambda d, field=field, value=value: d['archives'][0].update(**{field: value})
                     for field, value in (('bytes', True), ('bytes', 1.0),
                                          ('documents', True), ('documents', 1.0),
                                          ('year', 1976.0))]
        mutations += [lambda d, field=field, value=value: d['preserved_databases']['CCRD'].update(**{field: value})
                      for field, value in (('bytes', True), ('bytes', 1.0),
                                           ('documents', True), ('documents', 1.0),
                                           ('fts_rows', True), ('fts_rows', 1.0))]
        mutations += [lambda d: d['archives'][0].update(extra='unreviewed'),
                      lambda d: d['preserved_databases']['CCRD'].update(extra='unreviewed')]
        for number, mutate in enumerate(mutations):
            desc = copy.deepcopy(self.description); mutate(desc)
            # Every numeric archive mutation is actually accepted by the real
            # planner; require a fully regenerated, approved child for those.
            if number < 5:
                args = self._approved_description_args(desc)
            else:
                try:
                    args = self._approved_description_args(desc)
                except ValueError:
                    args = self._description_approval_only(desc)
            with self.subTest(desc=desc), self.assertRaisesRegex(ValueError, 'value or type'):
                self.make(**args)

    def _description_approval_only(self, desc):
        # For an invalid structure the child plan need not be regenerated:
        # pin validation must reject it before invoking the planner.
        normalized = {**desc, 'non_target_database_audit':
                      {k: v for k, v in desc['non_target_database_audit'].items() if k != 'seconds'}}
        normalized.pop('candidate_identity', None)
        desc['candidate_identity'] = digest(lifecycle.canonical(normalized))
        raw = lifecycle.canonical(desc)
        return {'approved_description': raw, 'approved_description_sha256': digest(raw)}

    def test_audit_requires_exact_complete_producer_receipt_and_strict_types(self):
        original = self.description['non_target_database_audit']
        variants = [{}, {'seconds': 0.1}, {k: v for k, v in original.items() if k != 'seconds'},
                    {k: v for k, v in original.items() if k != 'sqlite_integrity'},
                    {**original, 'non_target_rows': {}},
                    {**original, 'non_target_rows': {**original['non_target_rows'], 'documents': False}},
                    {**original, 'non_target_rows': {**original['non_target_rows'], 'metadata': 2.0}},
                    {**original, 'old_posting_rows': True}, {**original, 'new_posting_rows': 4.0},
                    {**original, 'changed_posting_keys_checked': False},
                    {**original, 'changed_posting_keys_checked': 0},
                    {**original, 'changed_posting_keys_checked': 8}, {**original, 'seconds': True},
                    {**original, 'sqlite_integrity': 'corrupt'}]
        for audit in variants:
            desc = copy.deepcopy(self.description); desc['non_target_database_audit'] = audit
            args = self._approved_description_args(desc)  # planner accepts, every SHA is updated
            with self.subTest(audit=audit), self.assertRaises(ValueError):
                self.make(**args)
        for mutate in (lambda d: d['cw_database'].update(bytes=True),
                       lambda d: d['metadata'][next(iter(d['metadata']))].update(bytes=True),
                       lambda d: d.update(metadata_target_files=True)):
            desc = copy.deepcopy(self.description); mutate(desc)
            with self.assertRaises(ValueError):
                self.make(**self._description_approval_only(desc))

    def test_accepts_unmodified_real_sqlite_audit_from_producer(self):
        from scripts import ccrd_cw_candidate as candidate
        from tests.test_ccrd_cw_candidate import make_database, OLD, NEW

        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            source, old, new = root / 'source.sqlite', root / 'old.txt', root / 'new.txt'
            make_database(source); old.write_bytes(OLD.encode()); new.write_bytes(NEW.encode())
            candidate.build(source, old, new, root / 'out', source_identity=ident(source.read_bytes()),
                            old_identity=ident(old.read_bytes()), new_identity=ident(new.read_bytes()),
                            expected_documents=3)
            real_audit = candidate.audit_unchanged(source, root / 'out/CW.sqlite3', documents=3)
        desc = copy.deepcopy(self.description); desc['non_target_database_audit'] = real_audit
        args = self._approved_description_args(desc)
        key, raw = self.make(**args)
        decoded = pin.decode(raw, path=key, approved_child_activation_sha256=args['approved_child_activation_sha256'])
        self.assertEqual(json.loads(bytes.fromhex(decoded['description_hex']))['non_target_database_audit'], real_audit)

    def test_real_assembly_description_with_full_sqlite_audit(self):
        from scripts import ccrd_candidate_assembly as assembly, ccrd_cw_candidate as candidate
        from tests.test_ccrd_cw_candidate import make_database, OLD, NEW

        # Exercise the actual description producer and SQLite auditor. Only
        # metadata file inventory/patch I/O is substituted with inert fixtures.
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            source, old, new = root / 'source.sqlite', root / 'old.txt', root / 'new.txt'
            make_database(source); old.write_bytes(OLD.encode()); new.write_bytes(NEW.encode())
            candidate.build(source, old, new, root / 'out', source_identity=ident(source.read_bytes()),
                            old_identity=ident(old.read_bytes()), new_identity=ident(new.read_bytes()),
                            expected_documents=3)
            pointer, parent = index(old.read_bytes(), self.planner)
            parent['databases']['CW'].update(**ident(source.read_bytes()), documents=3, fts_rows=3)
            pointer = json.dumps(parent, ensure_ascii=False).encode()
            revision = 'a' * 40
            url = f'{pin.preflight.source.UPSTREAM_REPO}/{revision}/' + quote(
                pin.preflight.source.UPSTREAM_PATHS[0], safe='/')
            observation = {**ident(new.read_bytes()), 'revision': revision, 'url': url,
                           'source_stable': True, 'remote_writes': 0}
            consumer = {'generation': parent['generation'], 'cw0': ident(old.read_bytes()),
                        'cw0_bytes_verified': True, 'status_observed_twice': True,
                        'loaded_sources': ['CCRD', 'CW', 'RMRB', 'PLA']}
            changed_metadata = {name: {'bytes': 2, 'sha256': 'd' * 64} for name in self.planner.patch.PATHS}
            with patch.object(assembly, '_local_metadata', return_value={
                    'target_files': sorted(self.planner.patch.PATHS)}), \
                 patch.object(assembly, '_candidate_metadata', return_value=changed_metadata):
                desc = assembly.assemble(pointer, old.read_bytes(), new.read_bytes(), consumer, observation,
                                         approved_pointer_sha256=digest(pointer), parent_metadata=root,
                                         candidate_metadata=root, parent_cw=source,
                                         candidate_cw=root / 'out/CW.sqlite3')
            plan = self.planner.make(pointer, desc)
            parent_raw = {**self.parent_raw, 'index_activation': activation(parent, digest(pointer))}
            child_raw = {**parent_raw, 'index_activation': activation(plan['manifest'], plan['manifest_sha256']),
                         'overlay': raw_ref(new.read_bytes(), 'objects', 'txt')}
            parent_bytes, child_bytes = lifecycle.canonical(parent_raw), lifecycle.canonical(child_raw)
            description_bytes = lifecycle.canonical(desc)
            key, raw = pin.make(parent_raw_activation=parent_bytes, parent_index_pointer=pointer,
                                candidate_raw_activation=child_bytes, approved_description=description_bytes,
                                parent_activation_sha256=digest(parent_bytes), parent_pointer_sha256=digest(pointer),
                                approved_child_activation_sha256=digest(child_bytes),
                                approved_description_sha256=digest(description_bytes),
                                trusted_base_manifest_sha256=self.manifest['sha256'], base_cw0=ident(old.read_bytes()))
            value = pin.decode(raw, path=key, approved_child_activation_sha256=digest(child_bytes))
            self.assertEqual(json.loads(bytes.fromhex(value['description_hex'])), desc)
            self.assertEqual(desc['non_target_database_audit']['non_target_rows']['documents'], 2)
            self.assertEqual(desc['non_target_database_audit']['sqlite_integrity'], 'ok')

    def test_planner_internal_exceptions_keep_original_type_and_identity(self):
        key, raw = self.make()
        approval = self.args['approved_child_activation_sha256']
        for error in (KeyError('internal invariant'), TypeError('internal bug'), AttributeError('internal attribute')):
            with self.subTest(error=error), patch.object(self.planner, 'make', side_effect=error):
                for invoke in (lambda: self.make(), lambda: pin.decode(raw, path=key, approved_child_activation_sha256=approval),
                               lambda: pin.references(raw, path=key, approved_child_activation_sha256=approval)):
                    with self.assertRaises(type(error)) as caught:
                        invoke()
                    self.assertIs(caught.exception, error)

    def test_lifecycle_internal_exceptions_keep_original_type_and_identity(self):
        key, raw = self.make()
        value = json.loads(raw)
        for method in ('references', 'resource'):
            for error in (KeyError('internal invariant'), TypeError('internal bug'), AttributeError('internal attribute')):
                with self.subTest(method=method, error=error), patch.object(lifecycle, method, side_effect=error):
                    for invoke in (lambda: self.make(), lambda: pin.retention_references(value, path=key)):
                        with self.assertRaises(type(error)) as caught:
                            invoke()
                        self.assertIs(caught.exception, error)

    def test_missing_planner_is_not_a_parent_only_fallback(self):
        key, raw = self.make()
        with patch.object(pin.importlib, 'import_module', side_effect=ImportError('missing planner')):
            with self.assertRaisesRegex(RuntimeError, 'planner or its dependencies are unavailable'):
                self.make()
            # Existing pins must also fail closed if they cannot be reproduced.
            with self.assertRaises(RuntimeError):
                self.decode(raw, key)
            with self.assertRaises(RuntimeError):
                self.references(raw, key)


if __name__ == '__main__':
    unittest.main()
