"""Raw Space successor planning, materialization and recovery without remote I/O."""
from copy import deepcopy
from dataclasses import replace
import json
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
import urllib.error
import urllib.parse

from scripts import ccrd_activation_recovery as recovery
from scripts import ccrd_raw_staging_pin as pin
from scripts import ccrd_space_activation as space
from tests import test_ccrd_raw_binding as fixtures
from tests.test_ccrd_stage_manifest import ManifestMemoryStore

canonical, digest, identity = fixtures.canonical, fixtures.digest, fixtures.identity
CHILD = 'e' * 40


class RawSpaceActivationTests(unittest.TestCase):
    def setUp(self):
        fixture = self.fixture = fixtures.BindingTests()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        self.revision = fixture.observed.parent_space_revision
        self.api = Mock()
        self.set_active(self.revision)
        self.api.get_space_variables.return_value = {}
        self.api.get_space_secrets.return_value = {}
        self.api.get_paths_info.side_effect = self.paths_info
        self.get = Mock(side_effect=self.read)
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.load_candidate(fixture.value, fixture.approved, fixture.observed)

    def load_candidate(self, binding, approved, observed):
        fixture = self.fixture
        self.observed = observed
        self.description = json.loads(approved)
        self.candidate = space.planning.make(fixture.parent_manifest, self.description)
        self.store = ManifestMemoryStore(fixture.parent_manifest)
        self.store.raw_manifest = observed.child_index_manifest
        self.store.preserved.update(observed.index_members)
        self.store.objects.update(observed.index_members)
        self.snapshots = Mock(return_value=observed)
        self.context = space.RawContext(
            binding=canonical(binding), approved_binding_sha256=digest(canonical(binding)),
            approved_description_sha256=digest(approved), observe=self.snapshots, **fixture.anchor,
        )
        text = str(space.source.CORPUS_PATH)
        self.parent_files = {space.ACTIVATION: fixture.parent_index, space.RAW_ACTIVATION: fixture.parent_raw,
                             text: fixture.base}
        self.candidate_files = {space.ACTIVATION: observed.child_index_activation,
                                space.RAW_ACTIVATION: observed.child_raw_activation, text: fixture.new}
        for path in space.metadata.PATHS:
            self.parent_files[path] = fixture.objects[self.description['metadata'][path]['parent_path']]
            self.candidate_files[path] = fixture.objects[f"generations/{self.candidate['generation']}/{path}"]
            target = self.root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(self.candidate_files[path])

    def keep_sidecar_bytes(self, path):
        # Rebuild the approved successor and its independently read fixture
        # objects, not just the final activation plan or declared file maps.
        fixture = self.fixture
        description = deepcopy(self.description)
        description['metadata'][path].update(identity(self.parent_files[path]))
        normalized = {k: v for k, v in description.items() if k != 'candidate_identity'}
        normalized['non_target_database_audit'] = {k: v for k, v in description['non_target_database_audit'].items()
                                                   if k != 'seconds'}
        description['candidate_identity'] = digest(canonical(normalized))
        approved = canonical(description)
        candidate = space.planning.make(fixture.parent_manifest, description)
        child_m = canonical(candidate['manifest'])
        child_index = canonical(fixtures.pinned.activation(candidate['manifest'], digest(child_m)))
        child_raw = space.raw_release.make_release(index_activation=child_index, index_manifest=child_m,
                                                   overlay=fixture.new, **fixture.raw_objects)
        _, child_pin = pin.make(parent_raw_activation=fixture.parent_raw, candidate_raw_activation=child_raw,
                                parent_index_pointer=fixture.parent_manifest, approved_description=approved,
                                parent_activation_sha256=digest(fixture.parent_raw),
                                parent_pointer_sha256=digest(fixture.parent_manifest),
                                approved_child_activation_sha256=digest(child_raw),
                                approved_description_sha256=digest(approved), **fixture.anchor)
        old_prefix = f"generations/{self.candidate['generation']}/"
        new_prefix = f"generations/{candidate['generation']}/"
        for entry in candidate['objects']:
            key = entry['target']
            relative = key.removeprefix(new_prefix)
            fixture.objects[key] = (self.parent_files[path] if relative == path else fixture.objects[old_prefix + relative])
        refs = [*space.lifecycle.references(json.loads(fixture.parent_manifest), 'current.json'),
                *space.lifecycle.references(candidate['manifest'], 'current.json')]
        observed = replace(self.observed, child_pin=child_pin, child_index_manifest=child_m,
                           child_index_activation=child_index, child_raw_activation=child_raw,
                           index_members={ref['path']: identity(fixture.objects[ref['path']]) for ref in refs})
        self.load_candidate({**fixture.value, 'child_pin': fixtures.pin_ref(child_pin),
                             'child_raw_activation_sha256': digest(child_raw)}, approved, observed)

    def set_active(self, revision, *, stage='RUNNING'):
        self.api.space_info.return_value = SimpleNamespace(sha=revision)
        self.api.get_space_runtime.return_value = SimpleNamespace(stage=stage, raw={'sha': revision})

    def paths_info(self, repo_id, paths, *, repo_type, revision):
        self.assertEqual((repo_id, repo_type), (space.SPACE, 'space'))
        self.assertEqual(paths, [space.ACTIVATION, 'data/ocr-release.json'])
        files = self.files_at(revision)
        return [SimpleNamespace(path=path, blob_id='a' * 40) for path in paths if path in files]

    def files_at(self, revision):
        return {self.revision: self.parent_files, CHILD: self.candidate_files}[revision]

    def read(self, url, limit):
        scope = f'https://huggingface.co/spaces/{space.SPACE}/resolve/'
        self.assertTrue(url.startswith(scope))
        rev, path = urllib.parse.unquote(url[len(scope):]).split('/', 1)
        files = self.files_at(rev)
        if path not in files:
            raise urllib.error.HTTPError(url, 404, 'missing fixture', {}, None)
        raw = files[path]
        self.assertLessEqual(len(raw), limit)
        return raw

    def args(self, **overrides):
        return dict(api=self.api, store=self.store, capture=lambda: self.description['source_observation'],
                    observe=lambda: {'generation': self.candidate['identity']['parent_generation'],
                                     'cw0': self.description['old_text'], 'cw0_bytes_verified': True,
                                     'status_observed_twice': True, 'loaded_sources': ['CCRD', 'CW', 'RMRB', 'PLA']},
                    get=self.get, current_manifest=self.fixture.parent_manifest,
                    candidate_manifest=self.observed.child_index_manifest, raw_context=self.context) | overrides

    def plan(self, **kwargs):
        return space.plan(self.fixture.parent_manifest, self.candidate, self.description,
                          space_revision=self.revision, **self.args(**kwargs))

    def apply(self, value, **kwargs):
        args = self.args(before_commit=lambda: None) | kwargs
        return space.apply(value, self.fixture.parent_manifest, self.candidate, self.description,
                           candidate_root=self.root, new_text=self.fixture.new,
                           confirm_plan_sha256=value['plan_sha256'], **args)

    @staticmethod
    def rehash(value):
        value['plan_sha256'] = digest(canonical({k: v for k, v in value.items() if k != 'plan_sha256'}))
        return value

    def test_exact_v2_plan_and_atomic_payload(self):
        with patch.object(space.raw_binding, 'verify', wraps=space.raw_binding.verify) as verifier:
            planned = self.plan()
            self.assertEqual(planned['version'], 2)
            self.assertEqual(planned['raw_binding'], self.fixture.value)
            self.assertEqual(canonical(planned['raw_binding']), self.fixture.raw)
            self.assertEqual(bytes.fromhex(planned['parent_raw_activation_hex']), self.fixture.parent_raw)
            self.assertEqual(bytes.fromhex(planned['child_raw_activation_hex']), self.fixture.observed.child_raw_activation)
            self.assertEqual(self.rehash(dict(planned)), planned)
            self.assertEqual(space._local_changes(planned, self.root, self.fixture.new), self.candidate_files)
            self.api.create_commit.assert_not_called()
            self.assertEqual(self.store.manifest_creates, 0)

            def commit(**kwargs):
                self.assertEqual(kwargs['repo_id'], space.SPACE)
                self.assertEqual(kwargs['repo_type'], 'space')
                self.assertEqual(kwargs['parent_commit'], self.revision)
                self.assertEqual(len(kwargs['operations']), 7)
                self.assertEqual({op.path_in_repo: op.path_or_fileobj for op in kwargs['operations']}, self.candidate_files)
                self.set_active(CHILD)
                return SimpleNamespace(oid=CHILD)

            def guard():
                self.assertEqual(self.snapshots.call_count, 3)  # plan, apply refresh, pre-write refresh
                self.assertEqual(verifier.call_count, 3)
                self.api.create_commit.assert_not_called()

            self.api.create_commit.side_effect = commit
            result = self.apply(planned, before_commit=guard)
        self.assertEqual(result['files_written'], sorted(self.candidate_files))
        self.assertFalse(result['consumer_verified'])
        self.assertFalse(result['pointer_written'])
        self.api.create_commit.assert_called_once()

    def test_same_length_sidebar_patch_can_preserve_exact_bytes(self):
        relative = 'data/sidebar/sources/CW.json'
        old, new = self.fixture.base.decode(), self.fixture.new.decode()
        self.assertNotEqual(old, new)
        self.assertEqual(len(old.encode()), len(new.encode()))
        item = {'doc_id': 'CW:0', 'name': 'book.txt', 'size': len(old.encode())}
        original = self.root / 'before.json'
        rewritten = self.root / 'after.json'
        original.write_bytes(canonical({'files': [item], 'folders': []}).removesuffix(b'\n'))
        updates = space.metadata._patch_fields(relative, item, len(old.encode()), len(new.encode()), old, new)
        space.metadata.rewrite(original, rewritten, relative, item, updates)
        space.metadata.verify(original, rewritten, relative, item, updates)
        self.assertEqual(original.read_bytes(), rewritten.read_bytes())

    def test_unchanged_sidecar_is_still_written_and_verified_but_not_in_diff(self):
        unchanged = 'data/sidebar/sources/CW.json'
        self.keep_sidecar_bytes(unchanged)
        planned = self.plan()
        before, after = recovery._parent_map(planned), recovery._candidate_map(planned)
        self.assertEqual(before[unchanged], after[unchanged])
        changed = set(self.candidate_files) - {unchanged}
        self.assertEqual(recovery.expected_raw_changed_paths(before, after), changed)
        self.assertEqual(recovery.expected_raw_changed_paths(after, before), changed)

        def commit(**kwargs):
            self.assertEqual(kwargs['parent_commit'], self.revision)
            self.assertEqual({op.path_in_repo: op.path_or_fileobj for op in kwargs['operations']}, self.candidate_files)
            self.set_active(CHILD)
            return SimpleNamespace(oid=CHILD)

        self.api.create_commit.side_effect = commit
        self.assertEqual(self.apply(planned)['files_written'], sorted(after))
        self.api.create_commit.assert_called_once()
        observation = recovery.observe(planned, api=self.api, get=self.get, exact_diff=lambda *_: changed)
        self.assertEqual((observation['status'], observation['files_verified']), ('candidate', 7))
        for invalid in (changed | {unchanged}, changed - {'data/initial/sources/CW.json'}, changed | {'app.py'}):
            with self.subTest(diff=invalid), self.assertRaisesRegex(ValueError, 'exact changed-identity paths'):
                recovery.observe(planned, api=self.api, get=self.get, exact_diff=lambda *_: invalid)
        self.candidate_files[unchanged] = b'X' + self.candidate_files[unchanged][1:]
        with self.assertRaisesRegex(ValueError, 'path differs: data/sidebar/sources/CW.json'):
            recovery.observe(planned, api=self.api, get=self.get, exact_diff=lambda *_: changed)

    def test_expected_changes_require_both_activations_and_cw0(self):
        planned = self.plan()
        before, after = recovery._parent_map(planned), recovery._candidate_map(planned)
        after.update({path: before[path] for path in space.metadata.PATHS})
        required = {space.ACTIVATION, space.RAW_ACTIVATION, str(space.source.CORPUS_PATH)}
        self.assertEqual(recovery.expected_raw_changed_paths(before, after), required)
        for path in required:
            with self.subTest(unchanged=path), self.assertRaisesRegex(ValueError, 'both activations and CW:0'):
                recovery.expected_raw_changed_paths(before, {**after, path: before[path]})

    def test_plan_refuses_wrong_approval_observations_and_unpaired_space_bytes(self):
        for name in ('approved_binding_sha256', 'approved_description_sha256', 'trusted_base_manifest_sha256'):
            with self.subTest(approval=name), self.assertRaises(ValueError):
                self.plan(raw_context=replace(self.context, **{name: '0' * 64}))
        for name in ('parent_index_activation', 'child_index_activation', 'parent_index_manifest', 'child_index_manifest'):
            observed = replace(self.fixture.observed, **{name: getattr(self.fixture.observed, name) + b' '})
            with self.subTest(observation=name), self.assertRaisesRegex(ValueError, 'exact parent and candidate index'):
                self.plan(raw_context=replace(self.context, observe=lambda: observed))
        self.parent_files[space.ACTIVATION] += b' '
        with self.assertRaises(ValueError):  # semantically identical JSON is not the same activation
            self.plan()
        self.parent_files[space.ACTIVATION] = self.fixture.parent_index
        self.parent_files[space.RAW_ACTIVATION] += b' '
        with self.assertRaisesRegex(ValueError, 'exact Space parent activation'):
            self.plan()
        del self.parent_files[space.RAW_ACTIVATION]
        with self.assertRaises(urllib.error.HTTPError):
            self.plan()
        self.api.create_commit.assert_not_called()

    def test_raw_ocr_checks_require_affirmative_off_evidence(self):
        self.api.get_space_variables.return_value = {'CCRD_OCR_RELEASE_SHA256': SimpleNamespace(value='')}
        with self.assertRaisesRegex(ValueError, 'OCR selectors'):
            self.plan()
        self.api.get_space_variables.return_value = {}
        self.api.get_space_secrets.return_value = None
        with self.assertRaisesRegex(TypeError, 'secret names are unavailable'):
            self.plan()
        self.api.get_space_secrets.return_value = {}
        self.api.get_paths_info.side_effect = None
        for entries in ([], [SimpleNamespace(path=space.ACTIVATION)]):
            self.api.get_paths_info.return_value = entries
            with self.subTest(entries=entries), self.assertRaisesRegex(ValueError, 'exact index witness'):
                self.plan()
        self.api.create_commit.assert_not_called()

    def test_apply_refuses_missing_context_downgrade_and_uncertain_response(self):
        planned = self.plan()
        with self.assertRaisesRegex(ValueError, 'independent raw context'):
            self.apply(planned, raw_context=None)
        with self.assertRaisesRegex(ValueError, 'version or raw fields'):
            self.apply(self.rehash({**planned, 'version': 1}), raw_context=None)
        self.api.create_commit.assert_not_called()
        self.api.create_commit.side_effect = TimeoutError('uncertain fixture commit')
        with self.assertRaises(TimeoutError):
            self.apply(planned)
        self.api.create_commit.assert_called_once()

    def test_apply_does_not_accept_the_unchanged_parent_as_a_commit(self):
        planned = self.plan()
        self.api.create_commit.return_value = SimpleNamespace(oid=self.revision)
        with self.assertRaisesRegex(RuntimeError, 'inspect before recovery'):
            self.apply(planned)
        self.api.create_commit.assert_called_once()

    def test_apply_rechecks_live_verifier_parent_read_and_ocr_before_write(self):
        planned = self.plan()
        stale = replace(self.fixture.observed, index_members={})
        self.snapshots.side_effect = [self.fixture.observed, stale]
        with self.assertRaisesRegex(ValueError, 'live index member inventory'):
            self.apply(planned)

        def late_drift(change):
            def snapshots():
                yield self.fixture.observed
                change()
                yield self.fixture.observed
            return replace(self.context, observe=snapshots().__next__)

        def change_parent():
            self.parent_files[space.RAW_ACTIVATION] = b'drift'
        with self.assertRaisesRegex(ValueError, 'exact Space parent activation'):
            self.apply(planned, raw_context=late_drift(change_parent))
        self.parent_files[space.RAW_ACTIVATION] = self.fixture.parent_raw

        def change_pointer():
            self.store.pointer += b' '
        with self.assertRaisesRegex(ValueError, 'bucket parent changed during final raw verification'):
            self.apply(planned, raw_context=late_drift(change_pointer))
        self.store.pointer = self.fixture.parent_manifest

        def enable_ocr():
            self.api.get_space_secrets.return_value = {'CCRD_OCR_RELEASE_PATH': object()}
        with self.assertRaisesRegex(ValueError, 'OCR selectors'):
            self.apply(planned, raw_context=late_drift(enable_ocr))
        self.api.create_commit.assert_not_called()

    def test_read_only_recovery_exact_parent_and_candidate_maps(self):
        planned = self.plan()
        self.assertEqual(recovery._parent_map(planned), {path: identity(raw) for path, raw in self.parent_files.items()})
        self.assertEqual(recovery._candidate_map(planned), {path: identity(raw) for path, raw in self.candidate_files.items()})
        diff = Mock(return_value=set(self.candidate_files))
        for rev, state, files in ((self.revision, 'parent', self.parent_files), (CHILD, 'candidate', self.candidate_files)):
            with self.subTest(status=state):
                self.set_active(rev)
                observed = recovery.observe(planned, api=self.api, get=self.get, exact_diff=diff)
                self.assertEqual((observed['status'], observed['revision'], observed['files_verified']), (state, rev, 7))
                self.assertFalse(observed['consumer_content_verified'])
                self.assertEqual(observed['remote_writes'], 0)
                saved = files[space.RAW_ACTIVATION]
                files[space.RAW_ACTIVATION] = saved[:-1] + b' '
                with self.assertRaisesRegex(ValueError, 'path differs: data/raw-release.json'):
                    recovery.observe(planned, api=self.api, get=self.get, exact_diff=diff)
                files[space.RAW_ACTIVATION] = saved
        self.assertEqual(diff.call_count, 2)
        diff.assert_called_with(self.revision, CHILD)
        self.api.create_commit.assert_not_called()

    def test_recovery_refuses_rehashed_noncanonical_or_unpaired_plan_bytes(self):
        planned = self.plan()
        broken = deepcopy(planned)
        broken['raw_binding']['parent_raw_activation_sha256'] = '0' * 64
        with self.assertRaisesRegex(ValueError, 'canonical bound bytes'):
            recovery.observe(self.rehash(broken), api=self.api, get=self.get)
        for bad in (self.fixture.observed.child_raw_activation + b' ',
                    canonical({**json.loads(self.fixture.observed.child_raw_activation),
                               'index_activation': json.loads(self.fixture.parent_index)})):
            broken = deepcopy(planned)
            broken['child_raw_activation_hex'] = bad.hex()
            broken['raw_binding']['child_raw_activation_sha256'] = digest(bad)
            with self.subTest(raw=bad[:100]), self.assertRaises(ValueError):
                recovery.observe(self.rehash(broken), api=self.api, get=self.get)

    def test_recovery_requires_complete_diff_and_matching_runtime_before_pending(self):
        planned = self.plan()
        self.set_active(CHILD, stage='RUNNING_BUILDING')
        paths = set(self.candidate_files)
        legacy = Mock(return_value=True)
        for invalid in (paths | {'app.py'}, paths - {space.RAW_ACTIVATION},
                        {path: '0' * 40 for path in paths}, True):
            with self.subTest(diff=invalid), self.assertRaisesRegex(ValueError, 'exact changed-identity paths'):
                recovery.observe(planned, api=self.api, get=self.get, child_of=legacy, exact_diff=lambda *_: invalid)
        legacy.assert_not_called()
        diff = lambda *_: paths
        for revision in (self.revision, CHILD, None, 'f' * 40):
            self.api.get_space_runtime.return_value.raw = {'sha': revision}
            error = recovery.RuntimePending if revision in {self.revision, CHILD} else ValueError
            with self.subTest(runtime=revision), self.assertRaises(error) as raised:
                recovery.observe(planned, api=self.api, get=self.get, exact_diff=diff)
            self.assertIs(type(raised.exception), error)
        self.api.get_space_runtime.return_value.raw = {'sha': CHILD}
        saved = self.candidate_files[space.RAW_ACTIVATION]
        self.candidate_files[space.RAW_ACTIVATION] = b'wrong'
        with self.assertRaisesRegex(ValueError, 'recovery path differs'):
            recovery.observe(planned, api=self.api, get=self.get, exact_diff=diff)
        self.candidate_files[space.RAW_ACTIVATION] = saved
        self.candidate_files['data/ocr-release.json'] = b'{}'
        with self.assertRaisesRegex(ValueError, 'OCR activation file'):
            recovery.observe(planned, api=self.api, get=self.get, exact_diff=diff)
        del self.candidate_files['data/ocr-release.json']
        self.api.space_info.side_effect = [SimpleNamespace(sha=CHILD), SimpleNamespace(sha=CHILD),
                                           SimpleNamespace(sha=self.revision)]
        with self.assertRaisesRegex(RuntimeError, 'changed during'):
            recovery.observe(planned, api=self.api, get=self.get, exact_diff=diff)
        self.api.create_commit.assert_not_called()


class ExactGitDiffTests(unittest.TestCase):
    def setUp(self):
        self.repo = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.git('init', '--quiet', '--object-format=sha1')
        self.paths = {*space.metadata.PATHS, str(space.source.CORPUS_PATH), space.ACTIVATION, space.RAW_ACTIVATION}
        self.write(self.paths | {'app.py'}, b'parent')
        self.parent = self.commit()
        self.write(self.paths, b'child')
        self.child = self.commit()
        # Exercise the actual Git implementation; intercept just the fixed Space
        # fetch and read the named SHA from this temporary fixture instead.
        original = subprocess.run

        def local_fetch(command, **kwargs):
            if 'fetch' in command:
                self.assertEqual(command[-2], 'https://huggingface.co/spaces/vomebook/Search')
                command = ['git', '-c', 'protocol.file.allow=always', *command[1:-2], self.repo.as_uri(), command[-1]]
            return original(command, **kwargs)

        self.enterContext(patch.object(recovery.subprocess, 'run', side_effect=local_fetch))

    def git(self, *args):
        return subprocess.run(['git', '-C', str(self.repo), '-c', 'user.name=CCRD fixture',
                               '-c', 'user.email=fixture@example.invalid', '-c', 'commit.gpgSign=false',
                               '-c', 'core.hooksPath=/dev/null', *args],
                              check=True, capture_output=True, timeout=30).stdout.decode().strip()

    def write(self, paths, raw):
        for path in paths:
            target = self.repo / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(raw)

    def commit(self):
        self.git('add', '--all')
        self.git('commit', '--quiet', '-m', 'fixture revision')
        rev = self.git('rev-parse', 'HEAD')
        self.git('update-ref', f'refs/heads/exact/{rev}', rev)
        return rev

    def test_real_tree_diff_lists_all_paths_and_requires_exact_single_parent(self):
        self.assertEqual(recovery.exact_diff(self.parent, self.child), self.paths)
        self.write({'app.py'}, b'foreign')
        foreign = self.commit()
        self.assertEqual(recovery.exact_diff(self.child, foreign), {'app.py'})
        with self.assertRaisesRegex(ValueError, 'exact direct child'):
            recovery.exact_diff(self.parent, foreign)
        tree = self.git('rev-parse', 'HEAD^{tree}')
        merge = self.git('commit-tree', tree, '-p', self.parent, '-p', self.child, '-m', 'merge')
        self.git('update-ref', 'refs/heads/merge', merge)
        with self.assertRaisesRegex(ValueError, 'exact direct child'):
            recovery.exact_diff(self.parent, merge)

    def test_tree_diff_omits_an_identical_sidecar_in_the_staged_payload(self):
        self.git('checkout', '--quiet', '--detach', self.parent)
        unchanged = 'data/sidebar/sources/CW.json'
        self.write(self.paths - {unchanged}, b'child')
        self.write({unchanged}, b'parent')
        self.assertEqual(recovery.exact_diff(self.parent, self.commit()), self.paths - {unchanged})

    def test_tree_diff_rejects_mode_changes_and_added_or_deleted_paths(self):
        self.git('update-index', '--chmod=+x', 'app.py')
        self.git('commit', '--quiet', '-m', 'mode change')
        mode = self.git('rev-parse', 'HEAD')
        with self.assertRaisesRegex(ValueError, 'exact replacements'):
            recovery.exact_diff(self.child, mode)
        for action in ('addition', 'deletion'):
            with self.subTest(action=action):
                self.git('reset', '--hard', self.child)
                if action == 'addition':
                    self.write({'new.txt'}, b'foreign')
                else:
                    (self.repo / 'app.py').unlink()
                with self.assertRaisesRegex(ValueError, 'exact replacements'):
                    recovery.exact_diff(self.child, self.commit())


if __name__ == '__main__':
    unittest.main()
