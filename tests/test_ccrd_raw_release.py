"""Offline synthetic raw-release tests: no repository, bucket or network access."""
import copy
from contextlib import contextmanager
import hashlib
import importlib
import importlib.util
import io
import json
import stat
import sys
import types
import unittest
import zipfile
from unittest.mock import patch

from scripts import ccrd_lifecycle as lifecycle
from scripts import ccrd_raw_release as subject


def identity(raw):
    return {'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}


def record(path, raw):
    git = hashlib.sha1(b'blob ' + str(len(raw)).encode() + b'\0' + raw).hexdigest()
    return {'path': path, 'git_blob': git, 'sha256': identity(raw)['sha256'], 'size': len(raw)}


def fixture(members, *, head_change=None, records_change=None, mode=None):
    records = sorted((record(p, raw) for p, raw in members.items()), key=lambda r: r['path'].encode())
    if records_change:
        records_change(records)
    head = {'format': 'cw-ccrd-raw-v1', 'source': {'kind': 'git-commit', 'commit': subject.SOURCE_COMMIT,
                                                    'object_format': 'sha1'},
            'count': len(records), 'total_size': sum(r['size'] for r in records)}
    if head_change:
        head.update(head_change)
    manifest = b''.join((json.dumps(v, ensure_ascii=False, separators=(',', ':')) + '\n').encode()
                        for v in [head, *records])
    out = io.BytesIO()
    with zipfile.ZipFile(out, 'w', compression=zipfile.ZIP_DEFLATED, allowZip64=False) as z:
        for path in sorted(members, key=lambda p: p.encode()):
            zi = zipfile.ZipInfo(path, (1980, 1, 1, 0, 0, 0))
            zi.create_system = 3
            zi.external_attr = (mode or (stat.S_IFREG | 0o644)) << 16
            zi.compress_type = zipfile.ZIP_DEFLATED
            z.writestr(zi, members[path])
    return manifest, out.getvalue()


def index(raw, generation='d' * 64):
    generation = 'ccrd-four-' + generation
    prefix = 'generations/' + generation
    databases = {}
    for name in ('CCRD', 'CW', 'RMRB', 'PLA'):
        databases[name] = {'path': f'{prefix}/{name}.sqlite3', 'bytes': 1, 'sha256': 'a' * 64,
                           'documents': 1, 'fts_rows': 1}
        if name in ('RMRB', 'PLA'):
            databases[name].update(source=name, index_profile='newspaper-hybrid-texts-v1', text_rows=1)
    metadata = {'bucket': subject.BUCKET, 'path': prefix + '/data/search_data.json.gz',
                'bytes': 1, 'sha256': 'b' * 64, 'role': 'runtime'}
    archives = [{'bucket': subject.BUCKET, 'path': f'{prefix}/archives/{name}/{name}-1976.tar.gz',
                 'bytes': 1, 'sha256': 'c' * 64, 'role': 'runtime', 'source': name,
                 'year': 1976, 'documents': 1} for name in ('RMRB', 'PLA')]
    value = {'format': 2, 'kind': 'ccrd-four-source-generation', 'generation': generation,
             'tokenizer_version': lifecycle.TOKENIZER, 'base_metadata_sha256': metadata['sha256'],
             'databases': databases, 'metadata': [metadata], 'archives': archives,
             'source_overrides': {subject.CW0: {**identity(raw), 'url': 'https://example.invalid/pinned'}}}
    manifest = lifecycle.canonical(value)
    activation = {'version': 1, 'kind': 'ccrd-index-activation', 'bucket': subject.BUCKET,
                  'path': f"generations/{value['generation']}/manifest.json", 'sha256': identity(manifest)['sha256']}
    return subject.canonical(activation), manifest


@contextmanager
def real_planner():
    # The environment may lack ijson, which is imported by the metadata module
    # but never used in planning.make. Do not mock the planner or its helpers.
    available = importlib.util.find_spec('ijson') is not None
    modules = {} if available else {'ijson': types.ModuleType('ijson')}
    with patch.dict(sys.modules, modules):
        yield importlib.import_module('scripts.ccrd_staging_plan')


def staging_fixture(planner, old, new):
    activation, raw = index(old)
    parent = json.loads(raw)
    prefix = 'generations/' + parent['generation'] + '/'
    parent['metadata'] = [{'bucket': subject.BUCKET, 'path': prefix + name,
                           'bytes': 1, 'sha256': 'b' * 64, 'role': 'runtime'}
                          for name in sorted(planner.assembly.transport.METADATA_FILES)]
    raw = lifecycle.canonical(parent)
    act = json.loads(activation); act['sha256'] = identity(raw)['sha256']
    activation = subject.canonical(act)
    metadata = {name: {'source': 'candidate' if name in planner.patch.PATHS else 'parent',
                       'parent_path': prefix + name,
                       'sha256': ('d' if name in planner.patch.PATHS else 'b') * 64,
                       'bytes': 2 if name in planner.patch.PATHS else 1}
                for name in planner.assembly.transport.METADATA_FILES}
    description = {'version': 1, 'kind': 'ccrd-cw0-local-four-source-candidate',
                   'parent_generation': parent['generation'], 'parent_pointer_sha256': identity(raw)['sha256'],
                   'old_text': identity(old), 'new_text': identity(new),
                   'source_observation': {**identity(new), 'revision': 'a' * 40,
                                          'url': 'https://example.invalid/pinned', 'source_stable': True},
                   'cw_database': {'parent_path': parent['databases']['CW']['path'], 'sha256': 'e' * 64, 'bytes': 2},
                   'preserved_databases': {name: parent['databases'][name] for name in ('CCRD', 'RMRB', 'PLA')},
                   'metadata': metadata, 'archives': parent['archives'],
                   'metadata_target_files': sorted(planner.patch.PATHS),
                   'non_target_database_audit': {'checked': True, 'seconds': 0.1},
                   'publication_ready': False, 'remote_writes': 0}
    normalized = {**description, 'non_target_database_audit': {'checked': True}}
    description['candidate_identity'] = identity(lifecycle.canonical(normalized))['sha256']
    return activation, raw, description


class RawReleaseTests(unittest.TestCase):
    def setUp(self):
        self.base = '原始 CW:0\n'.encode()
        self.updated = '新的 CW:0\n'.encode()
        self.members = {'CCRD/目录/names.txt': b'protected\x00bytes', subject.CW0: self.base,
                        'CW/other.txt': b'unchanged'}
        self.manifest, self.archive = fixture(self.members)
        self.anchor = identity(self.manifest)['sha256']
        self.index_activation, self.index_manifest = index(self.base)
        self.count_patch = patch.object(subject, 'BASE_COUNT', len(self.members))
        self.count_patch.start()
        self.addCleanup(self.count_patch.stop)
        self.base_metadata = b'fixture independently approved metadata'
        self.metadata_patch = patch.object(subject, 'BASE_METADATA',
                                           (len(self.base_metadata), identity(self.base_metadata)['sha256']))
        self.metadata_patch.start()
        self.addCleanup(self.metadata_patch.stop)

    def args(self, **kwargs):
        return {'index_activation': self.index_activation, 'index_manifest': self.index_manifest,
                'archive': self.archive, 'manifest': self.manifest, 'base_metadata': self.base_metadata,
                'trusted_manifest_sha256': self.anchor, **kwargs}

    def make(self, **kwargs):
        return subject.make_release(**self.args(**kwargs))

    def check(self, release, **kwargs):
        return subject.verify_release(release, **self.args(**kwargs))

    def test_null_baseline_canonical_exact_schema_and_readonly(self):
        archive = self.archive
        manifest = self.manifest
        raw = self.make()
        value = subject.decode_release(raw)
        self.assertEqual(raw, subject.canonical(value))
        self.assertEqual(value['source_commit'], subject.SOURCE_COMMIT)
        self.assertIsNone(value['overlay'])
        self.assertEqual(value['archive']['sha256'], identity(archive)['sha256'])
        self.assertEqual(value['base_metadata']['sha256'], identity(self.base_metadata)['sha256'])
        verified = self.check(raw)
        self.assertEqual(verified.base_metadata_sha256, identity(self.base_metadata)['sha256'])
        self.assertEqual((verified.count, verified.cw0_bytes, verified.overlay_present), (3, len(self.base), False))
        self.assertEqual((self.archive, self.manifest), (archive, manifest))
        self.assertEqual(self.make(), raw)
        with self.assertRaises(Exception):
            verified.count = 10

    def test_overlay_binds_index_without_touching_base(self):
        self.index_activation, self.index_manifest = index(self.updated)
        original = self.archive
        raw = self.make(overlay=self.updated)
        parsed = subject.decode_release(raw)
        self.assertEqual(parsed['overlay']['path'], 'raw-corpus/v1/objects/' + identity(self.updated)['sha256'] + '.txt')
        verified = self.check(raw, overlay=self.updated)
        self.assertTrue(verified.overlay_present)
        self.assertEqual(verified.cw0_sha256, identity(self.updated)['sha256'])
        self.assertEqual(self.archive, original)
        with self.assertRaisesRegex(ValueError, 'null overlay'):
            self.make()
        with self.assertRaises(ValueError):
            self.check(raw, overlay=self.base)
        with self.assertRaises(ValueError):
            self.check(raw)

    def test_trust_hash_size_and_mutable_inputs_fail_closed(self):
        raw = self.make()
        for change in ({'trusted_manifest_sha256': '0' * 64}, {'archive': self.archive + b'x'},
                       {'manifest': self.manifest + b' '}, {'base_metadata': self.base_metadata + b'x'},
                       {'base_metadata': bytearray(self.base_metadata)}, {'index_manifest': self.index_manifest + b' '},
                       {'archive': bytearray(self.archive)}, {'manifest': memoryview(self.manifest)},
                       {'index_activation': bytearray(self.index_activation)}):
            with self.subTest(change=list(change)), self.assertRaises(ValueError):
                self.check(raw, **change)
        value = subject.decode_release(raw)
        for field in ('archive', 'manifest', 'base_metadata'):
            for key in ('bytes', 'sha256'):
                bad = copy.deepcopy(value)
                bad[field][key] = bad[field][key] + 1 if key == 'bytes' else '0' * 64
                if key == 'sha256':
                    kind, ext = {'archive': ('archives', 'zip'), 'manifest': ('manifests', 'jsonl'),
                                 'base_metadata': ('metadata', 'json.gz')}[field]
                    bad[field]['path'] = f"raw-corpus/v1/{kind}/{'0' * 64}.{ext}"
                with self.subTest(field=field, key=key), self.assertRaises(ValueError):
                    self.check(subject.canonical(bad))

    def test_strict_activation_schema_malformed_json_types_paths(self):
        value = subject.decode_release(self.make())
        variants = []
        for key, v in [('version', True), ('version', 1.0), ('kind', 'other'), ('bucket', 'other'),
                       ('source_commit', 'a' * 40), ('extra', 1), ('overlay', [])]:
            bad = copy.deepcopy(value); bad[key] = v; variants.append(bad)
        for field in ('archive', 'manifest', 'base_metadata'):
            for key, v in [('bytes', True), ('bytes', 1.0), ('bytes', 0), ('sha256', 'A' * 64),
                           ('path', '../escape'), ('unexpected', 'x')]:
                bad = copy.deepcopy(value); bad[field][key] = v; variants.append(bad)
        for key, v in [('version', True), ('path', 'generations/../manifest.json'),
                       ('sha256', 'a' * 63), ('extra', 1)]:
            bad = copy.deepcopy(value); bad['index_activation'][key] = v; variants.append(bad)
        for bad in variants:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                subject.decode_release(subject.canonical(bad))
        for bad in (b'{}', b'\xff', b'{"version":1,"version":1}', b'{"x":NaN}', b'[]'):
            with self.subTest(raw=bad), self.assertRaises(ValueError):
                subject.decode_release(bad)

    def test_wrong_index_full_object_and_wrong_generation_rejected(self):
        raw = self.make()
        other_activation, other_manifest = index(self.base, 'e' * 64)
        with self.assertRaisesRegex(ValueError, 'index activation differs'):
            self.check(raw, index_activation=other_activation, index_manifest=other_manifest)
        activation = json.loads(self.index_activation)
        activation['path'] = 'generations/ccrd-four-' + 'e' * 64 + '/manifest.json'
        with self.assertRaisesRegex(ValueError, 'wrong index generation'):
            self.check(raw, index_activation=subject.canonical(activation))
        bad = json.loads(self.index_manifest)
        bad['source_overrides']['CW/another.txt'] = identity(self.base)
        manifest = subject.canonical(bad)
        activation = json.loads(self.index_activation); activation['sha256'] = identity(manifest)['sha256']
        with self.assertRaisesRegex(ValueError, 'unsupported index source overrides'):
            self.make(index_activation=subject.canonical(activation), index_manifest=manifest)
        duplicate = self.index_activation.replace(b'"version":1', b'"version":1,"version":1')
        with self.assertRaisesRegex(ValueError, 'duplicate JSON'):
            self.check(raw, index_activation=duplicate)

    def test_successor_requires_recomputed_approved_plan(self):
        with real_planner() as planner:
            parent_a, parent_m, description = staging_fixture(planner, self.base, self.updated)
            approved = subject.canonical(description)
            parent_raw = self.make(index_activation=parent_a, index_manifest=parent_m)
            plan = planner.make(parent_m, copy.deepcopy(description))
            child_m = lifecycle.canonical(plan['manifest'])

            def child_args(manifest):
                value = json.loads(manifest)
                activation = subject.canonical({'version': 1, 'kind': 'ccrd-index-activation',
                    'bucket': subject.BUCKET, 'path': f"generations/{value['generation']}/manifest.json",
                    'sha256': identity(manifest)['sha256']})
                raw = self.make(index_activation=activation, index_manifest=manifest, overlay=self.updated)
                return {'child_release': raw, 'child_index_activation': activation, 'child_index_manifest': manifest}

            args = {'parent_release': parent_raw, 'parent_index_activation': parent_a,
                    'parent_index_manifest': parent_m, **child_args(child_m), 'archive': self.archive,
                    'manifest': self.manifest, 'base_metadata': self.base_metadata,
                    'trusted_manifest_sha256': self.anchor, 'child_overlay': self.updated,
                    'approved_description': approved, 'approved_description_sha256': identity(approved)['sha256']}
            args['approved_child_release_sha256'] = identity(args['child_release'])['sha256']
            with patch.object(planner, 'make', wraps=planner.make) as actual:
                parent, child = subject.verify_successor(**args)
            actual.assert_called_once()
            self.assertEqual(actual.call_args.args, (parent_m, description))
            self.assertEqual(child.index_generation, plan['generation'])
            self.assertEqual(child.index_manifest_sha256, plan['manifest_sha256'])
            self.assertFalse(parent.overlay_present); self.assertTrue(child.overlay_present)
            self.assertEqual(approved, subject.canonical(description))

            # Each forged child is internally self-consistent and accepted by
            # standalone raw verification; only the approved-plan check rejects it.
            generation = plan['generation']
            arbitrary = 'ccrd-four-' + 'f' * 64
            forged_generation = child_m.replace(generation.encode(), arbitrary.encode())
            changed_metadata = json.loads(child_m)
            changed_metadata['metadata'][0]['sha256'] = '0' * 64
            changed_archive = json.loads(child_m)
            changed_archive['archives'][0]['sha256'] = '0' * 64
            changed_db = json.loads(child_m)
            changed_db['databases']['CW']['sha256'] = '0' * 64
            changed_parent = json.loads(child_m)
            changed_parent['previous_index_manifest_sha256'] = '0' * 64
            for label, bad in [('generation', forged_generation), ('metadata', subject.canonical(changed_metadata)),
                               ('archive', subject.canonical(changed_archive)), ('database', subject.canonical(changed_db)),
                               ('parent', subject.canonical(changed_parent)), ('noncanonical', child_m + b' ')]:
                with self.subTest(label=label):
                    altered = {**args, **child_args(bad)}
                    # Independently approve the forged raw bytes for this test,
                    # so rejection exercises the plan/parent checks, not the pin.
                    altered['approved_child_release_sha256'] = identity(altered['child_release'])['sha256']
                    subject.verify_release(altered['child_release'], index_activation=altered['child_index_activation'],
                                           index_manifest=bad, archive=self.archive, manifest=self.manifest,
                                           base_metadata=self.base_metadata,
                                           trusted_manifest_sha256=self.anchor, overlay=self.updated)
                    error = 'wrong exact parent' if label == 'parent' else 'differs from the approved staging plan'
                    with self.assertRaisesRegex(ValueError, error):
                        subject.verify_successor(**altered)
            with self.assertRaisesRegex(ValueError, 'approved description SHA-256'):
                subject.verify_successor(**{**args, 'approved_description': approved + b' '})
            with self.assertRaisesRegex(ValueError, 'approved description SHA-256'):
                subject.verify_successor(**{**args, 'approved_description_sha256': '0' * 64})
            changed_description = copy.deepcopy(description)
            changed_description['parent_pointer_sha256'] = 'f' * 64
            normalized = {**changed_description, 'non_target_database_audit': {'checked': True}}
            normalized.pop('candidate_identity')
            changed_description['candidate_identity'] = identity(lifecycle.canonical(normalized))['sha256']
            changed_approved = subject.canonical(changed_description)
            with self.assertRaisesRegex(ValueError, 'approved description SHA-256'):
                subject.verify_successor(**{**args, 'approved_description': changed_approved})
            with self.assertRaisesRegex(ValueError, 'parent pointer identity'):
                subject.verify_successor(**{**args, 'approved_description': changed_approved,
                                            'approved_description_sha256': identity(changed_approved)['sha256']})
            duplicate = approved.replace(b'"version":1', b'"version":1,"version":1')
            with self.assertRaisesRegex(ValueError, 'duplicate JSON'):
                subject.verify_successor(**{**args, 'approved_description': duplicate,
                                            'approved_description_sha256': identity(duplicate)['sha256']})
            with self.assertRaises(ValueError):
                subject.verify_successor(**{**args, 'approved_description': bytearray(approved)})
            with self.assertRaises(ValueError):
                subject.verify_successor(**{**args, 'child_overlay': self.base})
            for field in ('approved_description', 'approved_description_sha256', 'approved_child_release_sha256'):
                with self.subTest(missing=field), self.assertRaises(TypeError):
                    subject.verify_successor(**{k: v for k, v in args.items() if k != field})
            with patch.object(subject.importlib, 'import_module', side_effect=ImportError('missing dependency')):
                with self.assertRaisesRegex(RuntimeError, 'planner or its dependencies are unavailable'):
                    subject.verify_successor(**args)

    def test_successor_return_to_baseline_requires_exact_approved_raw_activation(self):
        with real_planner() as planner:
            # The parent indexes A as an overlay on the authenticated B base.
            # The next approved plan indexes B again, which can be represented
            # by either null or an explicit overlay with exactly the same bytes.
            parent_a, parent_m, description = staging_fixture(planner, self.updated, self.base)
            approved = subject.canonical(description)
            parent_raw = self.make(index_activation=parent_a, index_manifest=parent_m, overlay=self.updated)
            plan = planner.make(parent_m, copy.deepcopy(description))
            child_m = lifecycle.canonical(plan['manifest'])
            child_a = subject.canonical({'version': 1, 'kind': 'ccrd-index-activation',
                                         'bucket': subject.BUCKET,
                                         'path': f"generations/{plan['generation']}/manifest.json",
                                         'sha256': plan['manifest_sha256']})
            null_raw = self.make(index_activation=child_a, index_manifest=child_m)
            overlay_raw = self.make(index_activation=child_a, index_manifest=child_m, overlay=self.base)
            self.assertNotEqual(null_raw, overlay_raw)
            self.assertIsNone(subject.decode_release(null_raw)['overlay'])
            self.assertEqual(subject.decode_release(overlay_raw)['overlay']['sha256'], identity(self.base)['sha256'])
            common = {'parent_release': parent_raw, 'parent_index_activation': parent_a,
                      'parent_index_manifest': parent_m, 'parent_overlay': self.updated,
                      'child_index_activation': child_a, 'child_index_manifest': child_m,
                      'archive': self.archive, 'manifest': self.manifest, 'base_metadata': self.base_metadata,
                      'trusted_manifest_sha256': self.anchor,
                      'approved_description': approved, 'approved_description_sha256': identity(approved)['sha256']}
            representations = ((null_raw, None), (overlay_raw, self.base))
            for approved_raw, approved_overlay in representations:
                for actual_raw, actual_overlay in representations:
                    args = {**common, 'child_release': actual_raw, 'child_overlay': actual_overlay,
                            'approved_child_release_sha256': identity(approved_raw)['sha256']}
                    with self.subTest(approved_overlay=approved_overlay is not None,
                                      actual_overlay=actual_overlay is not None):
                        if approved_raw == actual_raw:
                            parent, child = subject.verify_successor(**args)
                            self.assertTrue(parent.overlay_present)
                            self.assertEqual(child.overlay_present, actual_overlay is not None)
                            self.assertEqual(child.release_sha256, identity(approved_raw)['sha256'])
                            self.assertEqual(child.cw0_sha256, identity(self.base)['sha256'])
                        else:
                            with self.assertRaisesRegex(ValueError, 'approved child raw activation SHA-256 mismatch'):
                                subject.verify_successor(**args)
            args = {**common, 'child_release': null_raw, 'child_overlay': None,
                    'approved_child_release_sha256': identity(null_raw)['sha256']}
            for bad in ('0' * 64, 'A' * 64, '0' * 63, None, True, 1):
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    subject.verify_successor(**{**args, 'approved_child_release_sha256': bad})
            with self.assertRaises(TypeError):
                subject.verify_successor(**{k: v for k, v in args.items()
                                            if k != 'approved_child_release_sha256'})
            with self.assertRaises(ValueError):
                subject.verify_successor(**{**args, 'child_release': bytearray(null_raw)})
            with self.assertRaisesRegex(ValueError, 'approved child raw activation SHA-256 mismatch'):
                subject.verify_successor(**{**args, 'child_release': null_raw + b' '})

    def test_manifest_paths_protected_and_provenance_verified(self):
        for path in ('CW/../escape', '/CW/absolute', 'CW/x\\evil', 'CW/./x', 'data/index-release.json',
                     'CW/C:evil', 'CW//bad', 'CW/line\nfile'):
            members = {**self.members, path: b'bad'}
            manifest, archive = fixture(members)
            with self.subTest(path=path), patch.object(subject, 'BASE_COUNT', len(members)), self.assertRaises(ValueError):
                self.make(manifest=manifest, archive=archive, trusted_manifest_sha256=identity(manifest)['sha256'])
        for extra in ({'CW/A/x': b'a', 'CW/a/y': b'b'}, {'CW/a': b'a', 'CW/a/b': b'b'},
                      {'CW/é': b'a', 'CW/e\u0301': b'b'}):
            members = {**self.members, **extra}; manifest, archive = fixture(members)
            with self.subTest(extra=extra), patch.object(subject, 'BASE_COUNT', len(members)), self.assertRaises(ValueError):
                self.make(manifest=manifest, archive=archive, trusted_manifest_sha256=identity(manifest)['sha256'])
        for source in ({'kind': 'local-simulation', 'base_commit': subject.SOURCE_COMMIT},
                       {'kind': 'git-commit', 'commit': 'f' * 40, 'object_format': 'sha1'}):
            manifest, archive = fixture(self.members, head_change={'source': source})
            with self.subTest(source=source), self.assertRaises(ValueError):
                self.make(manifest=manifest, archive=archive, trusted_manifest_sha256=identity(manifest)['sha256'])

    def test_zip_members_every_hash_size_and_symlink_checked(self):
        for change in ('sha256', 'git_blob', 'size', 'unknown'):
            def mutate(rows):
                if change == 'size': rows[0]['size'] += 1
                elif change == 'unknown': rows[0]['unknown'] = 1
                else: rows[0][change] = '0' * (40 if change == 'git_blob' else 64)
            manifest, archive = fixture(self.members, records_change=mutate)
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.make(manifest=manifest, archive=archive, trusted_manifest_sha256=identity(manifest)['sha256'])
        manifest, archive = fixture(self.members, mode=stat.S_IFLNK | 0o777)
        with self.assertRaisesRegex(ValueError, 'unsupported ZIP'):
            self.make(manifest=manifest, archive=archive, trusted_manifest_sha256=identity(manifest)['sha256'])
        with self.assertRaises(ValueError):
            self.make(archive=self.archive[:-1])

    def test_missing_cw0_bad_count_duplicate_keys_and_extra_manifest_data(self):
        members = {'CW/not-target': b'x', 'CCRD/file': b'y'}
        manifest, archive = fixture(members)
        with patch.object(subject, 'BASE_COUNT', 2), self.assertRaisesRegex(ValueError, 'missing CW:0'):
            self.make(manifest=manifest, archive=archive, trusted_manifest_sha256=identity(manifest)['sha256'])
        for bad in (self.manifest + b'{}\n', self.manifest.replace(b'"count":3', b'"count":true'),
                    self.manifest.replace(b'"count":3', b'"count":3,"count":3')):
            with self.subTest(bad=bad[:200]), self.assertRaises(ValueError):
                self.make(manifest=bad, trusted_manifest_sha256=identity(bad)['sha256'])


if __name__ == '__main__':
    unittest.main()
