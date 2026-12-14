"""Offline Space-only restore reconciliation using a real raw activation plan."""
from copy import deepcopy
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch
import urllib.error
import urllib.request

from scripts import ccrd_activation_recovery as recovery
from scripts import ccrd_raw_restore as restore
from scripts import ccrd_space_activation as space
from tests import test_ccrd_raw_space_activation as fixture


CANDIDATE = fixture.CHILD
RESTORED = 'f' * 40
FOREIGN = 'b' * 40
UNCHANGED = {'data/initial/sources/CW.json', 'data/sidebar/sources/CW.json'}
OCR = 'data/ocr-release.json'


class RawRestoreTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(urllib.request, 'urlopen', side_effect=AssertionError('no network')))
        self.enterContext(patch.object(recovery.subprocess, 'run', side_effect=AssertionError('no Git')))
        raw = self.raw = fixture.RawSpaceActivationTests()
        self.addCleanup(raw.doCleanups)
        raw.setUp()
        for path in sorted(UNCHANGED):
            raw.keep_sidecar_bytes(path)
        self.plan = raw.plan()
        self.parent = raw.revision
        self.parent_files, self.candidate_files = raw.parent_files, raw.candidate_files
        self.restored_files = dict(self.parent_files)
        files_at = raw.files_at
        raw.files_at = lambda revision: self.restored_files if revision == RESTORED else files_at(revision)
        self.changed = set(self.parent_files) - UNCHANGED
        self.assertEqual({path for path in self.parent_files if self.parent_files[path] == self.candidate_files[path]},
                         UNCHANGED)
        self.api, self.get = raw.api, raw.get
        self.addCleanup(self.api.create_commit.assert_not_called)
        self.api.reset_mock()
        self.get.reset_mock()
        self.diff = Mock(side_effect=self.exact_diff)
        raw.set_active(RESTORED)

    def exact_diff(self, parent, child):
        if (parent, child) not in {(self.parent, CANDIDATE), (CANDIDATE, RESTORED)}:
            raise ValueError('fixture revision is not the exact direct child')
        return self.changed

    def observe(self, *, candidate=CANDIDATE, claimed=True, plan=None):
        return restore.observe(self.plan if plan is None else plan, candidate_revision=candidate, claimed=claimed,
                               api=self.api, get=self.get, exact_diff=self.diff)

    def assert_pinned_reads(self, revision, files):
        self.assertCountEqual(self.get.call_args_list,
                              [call(space._url(revision, path), len(raw)) for path, raw in files.items()])

    def test_read_parent_returns_all_seven_bytes_pinned_to_original_parent(self):
        payload = restore.read_parent(self.plan, get=self.get)
        self.assertEqual(payload, self.parent_files)
        self.assertEqual(len(payload), 7)
        self.assert_pinned_reads(self.parent, payload)
        self.assertEqual(self.api.mock_calls, [])

    def test_exact_parent_candidate_and_restored_child_are_only_observations(self):
        for revision, candidate, claimed, status, diff_parent, files in (
            (self.parent, None, False, 'parent', None, self.parent_files),
            (CANDIDATE, CANDIDATE, False, 'candidate', self.parent, self.candidate_files),
            (CANDIDATE, CANDIDATE, True, 'candidate', self.parent, self.candidate_files),
            (RESTORED, CANDIDATE, True, 'restored-child', CANDIDATE, self.restored_files),
        ):
            with self.subTest(status=status, claimed=claimed):
                self.raw.set_active(revision)
                self.get.reset_mock()
                self.diff.reset_mock()
                result = self.observe(candidate=candidate, claimed=claimed)
                self.assertEqual((result['status'], result['revision'], result['files_verified']), (status, revision, 7))
                self.assertEqual(result['plan_sha256'], self.plan['plan_sha256'])
                self.assertEqual(result['remote_writes'], 0)
                self.assertFalse(result['consumer_content_verified'])
                self.assertFalse(result['external_writers_verified'])
                self.assert_pinned_reads(revision, files)
                if diff_parent is None:
                    self.diff.assert_not_called()
                else:
                    self.diff.assert_called_once_with(diff_parent, revision)

    def test_parent_conflicts_and_unclaimed_or_unrecorded_children_stop_before_diff(self):
        for revision, candidate, claimed in (
            (self.parent, CANDIDATE, False), (self.parent, CANDIDATE, True), (self.parent, None, True),
            (CANDIDATE, None, False), (CANDIDATE, None, True), (RESTORED, CANDIDATE, False), (RESTORED, None, True),
        ):
            self.raw.set_active(revision)
            with self.subTest(revision=revision, candidate=candidate, claimed=claimed), self.assertRaises(ValueError):
                self.observe(candidate=candidate, claimed=claimed)
        self.diff.assert_not_called()
        self.get.assert_not_called()

    def test_malformed_head_candidate_and_claim_are_rejected(self):
        for value in (None, '', 123, 'A' * 40, 'a' * 39, 'a' * 40 + '\n'):
            self.raw.set_active(value)
            with self.subTest(head=value), self.assertRaisesRegex(ValueError, 'current Space revision'):
                self.observe()
        self.raw.set_active(RESTORED)
        for value in ('', False, 'A' * 40, 'x' * 40, self.parent):
            with self.subTest(candidate=value), self.assertRaisesRegex(ValueError, 'recorded candidate revision'):
                self.observe(candidate=value)
        for value in (None, 0, 1, 'true'):
            with self.subTest(claim=value), self.assertRaisesRegex(ValueError, 'claim state'):
                self.observe(claimed=value)
        self.diff.assert_not_called()
        self.get.assert_not_called()

    def test_foreign_ancestor_cannot_be_reconciled(self):
        for revision, candidate, diff_parent in (
            (FOREIGN, FOREIGN, self.parent), (FOREIGN, CANDIDATE, CANDIDATE), (RESTORED, FOREIGN, FOREIGN),
        ):
            self.raw.set_active(revision, stage='BUILDING')
            with self.subTest(revision=revision, candidate=candidate), self.assertRaisesRegex(ValueError, 'direct child'):
                self.observe(candidate=candidate)
            self.diff.assert_called_with(diff_parent, revision)
        self.get.assert_not_called()
        self.api.get_space_runtime.assert_not_called()

    def test_forward_and_inverse_diff_require_exact_changed_identity_subset(self):
        for revision in (CANDIDATE, RESTORED):
            self.raw.set_active(revision, stage='APP_STARTING')
            for invalid in (self.changed | UNCHANGED, self.changed | {'app.py'}, self.changed - {space.RAW_ACTIVATION},
                            self.changed - {'data/search_data.json.gz'}, list(self.changed), True, None):
                self.diff.side_effect = None
                self.diff.return_value = invalid
                with self.subTest(revision=revision, diff=invalid), self.assertRaisesRegex(ValueError, 'tree diff differs'):
                    self.observe()
        self.get.assert_not_called()
        self.api.get_space_runtime.assert_not_called()

    def test_corruption_of_any_candidate_or_restored_file_is_rejected_even_if_starting(self):
        for revision, files in ((CANDIDATE, self.candidate_files), (RESTORED, self.restored_files)):
            self.raw.set_active(revision, stage='RUNNING_BUILDING')
            for path, raw in list(files.items()):
                files[path] = bytes([raw[0] ^ 1]) + raw[1:]
                with self.subTest(revision=revision, path=path), self.assertRaisesRegex(ValueError, 'path differs: ' + path):
                    self.observe()
                files[path] = raw
        self.api.get_space_runtime.assert_not_called()

    def test_missing_or_nonexact_original_parent_payload_is_rejected(self):
        path = next(iter(sorted(UNCHANGED)))
        raw = self.parent_files.pop(path)
        with self.assertRaises(urllib.error.HTTPError) as caught:
            restore.read_parent(self.plan, get=self.get)
        self.assertEqual(caught.exception.code, 404)
        self.raw.set_active(self.parent)
        read_file = self.get.side_effect
        for invalid in (raw[:-1], bytearray(raw), raw + b'\n'):
            self.get.side_effect = lambda url, limit: invalid if url == space._url(self.parent, path) else read_file(url, limit)
            for read in (lambda: restore.read_parent(self.plan, get=self.get),
                         lambda: self.observe(candidate=None, claimed=False)):
                with self.subTest(payload=type(invalid), size=len(invalid)), self.assertRaisesRegex(ValueError, 'path differs'):
                    read()

    def test_bad_or_legacy_plan_is_rejected_before_reads(self):
        legacy = {key: value for key, value in self.plan.items() if key not in space._RAW_FIELDS}
        legacy['version'] = 1
        path = next(iter(sorted(UNCHANGED)))
        missing, invalid_size = deepcopy(self.plan), deepcopy(self.plan)
        del missing['parent_files'][path]
        invalid_size['parent_files'][path]['bytes'] = True
        noncanonical = {**self.plan, 'child_raw_activation_hex': self.plan['child_raw_activation_hex'] + '20'}
        for plan, message in (
            ({**self.plan, 'plan_sha256': '0' * 64}, 'intent hash differs'),
            (self.raw.rehash(legacy), 'requires a raw Space activation plan'),
            (self.raw.rehash(missing), 'parent file inventory'),
            (self.raw.rehash(invalid_size), 'invalid byte identity'),
            (self.raw.rehash(noncanonical), 'canonical bound bytes'),
        ):
            for read in (lambda: restore.read_parent(plan, get=self.get), lambda: self.observe(plan=plan)):
                with self.subTest(error=message), self.assertRaisesRegex(ValueError, message):
                    read()
        self.assertEqual(self.api.mock_calls, [])
        self.get.assert_not_called()
        self.diff.assert_not_called()

    def test_ocr_or_unavailable_ocr_evidence_blocks_pending(self):
        self.raw.set_active(RESTORED, stage='BUILDING')
        for read in (self.api.get_space_variables, self.api.get_space_secrets):
            read.return_value = {'CCRD_OCR_RELEASE_PATH': SimpleNamespace(value='')}
            with self.assertRaisesRegex(ValueError, 'OCR selectors'):
                self.observe()
            read.return_value = None
            with self.assertRaisesRegex(TypeError, 'unavailable'):
                self.observe()
            read.return_value = {}
        self.restored_files[OCR] = b'{}'
        with self.assertRaisesRegex(ValueError, 'OCR activation file'):
            self.observe()
        del self.restored_files[OCR]
        self.api.get_paths_info.side_effect = None
        for listing, error, message in ((None, TypeError, 'unavailable'), ([], ValueError, 'exact index witness')):
            with self.subTest(listing=listing), self.assertRaisesRegex(error, message):
                self.api.get_paths_info.return_value = listing
                self.observe()
        self.api.get_space_runtime.assert_not_called()

    def test_only_exact_restored_child_with_known_starting_stage_can_be_pending(self):
        for stage in ('BUILDING', 'RUNNING_BUILDING', 'APP_STARTING', 'RUNNING_APP_STARTING'):
            for runtime_revision in (CANDIDATE, RESTORED):
                self.api.get_space_runtime.return_value = SimpleNamespace(stage=stage, raw={'sha': runtime_revision})
                self.get.reset_mock()
                with self.subTest(stage=stage, runtime_revision=runtime_revision), self.assertRaises(recovery.RuntimePending):
                    self.observe()
                self.assert_pinned_reads(RESTORED, self.restored_files)
        for head, candidate, claimed, stage, raw in (
            (RESTORED, CANDIDATE, True, 'BUILDING', {'sha': FOREIGN}),
            (RESTORED, CANDIDATE, True, 'BUILDING', {'sha': self.parent}),
            (RESTORED, CANDIDATE, True, 'BUILDING', {}),
            (RESTORED, CANDIDATE, True, 'BUILDING', None),
            (RESTORED, CANDIDATE, True, 'RUNNING', {'sha': CANDIDATE}),
            (RESTORED, CANDIDATE, True, 'BUILD_ERROR', {'sha': RESTORED}),
            (RESTORED, CANDIDATE, True, None, {'sha': RESTORED}),
            (CANDIDATE, CANDIDATE, True, 'BUILDING', {'sha': CANDIDATE}),
            (CANDIDATE, CANDIDATE, False, 'BUILDING', {'sha': CANDIDATE}),
            (self.parent, None, False, 'BUILDING', {'sha': self.parent}),
        ):
            self.raw.set_active(head)
            self.api.get_space_runtime.return_value = SimpleNamespace(stage=stage, raw=raw)
            with self.subTest(head=head, stage=stage, raw=raw), self.assertRaisesRegex(ValueError, 'runtime does not match'):
                self.observe(candidate=candidate, claimed=claimed)

    def test_unavailable_reads_stop_without_retry(self):
        for read in (self.api.space_info, self.diff, self.get, self.api.get_paths_info, self.api.get_space_runtime):
            with self.subTest(read=read):
                saved = read.side_effect
                read.reset_mock()
                read.side_effect = TimeoutError('fixture read unavailable')
                with self.assertRaisesRegex(TimeoutError, 'read unavailable'):
                    self.observe()
                read.assert_called_once()
                read.side_effect = saved

    def test_head_or_runtime_drift_blocks_success_and_pending(self):
        for stage in ('RUNNING', 'APP_STARTING'):
            self.raw.set_active(RESTORED, stage=stage)
            for revisions in ((RESTORED, FOREIGN), (RESTORED, RESTORED, FOREIGN)):
                self.api.space_info.side_effect = [SimpleNamespace(sha=rev) for rev in revisions]
                with self.subTest(stage=stage, revisions=revisions), self.assertRaisesRegex(RuntimeError, 'Space changed'):
                    self.observe()
        self.api.space_info.side_effect = None
        for stage, revision in (('RUNNING', FOREIGN), ('APP_STARTING', RESTORED)):
            self.api.get_space_runtime.side_effect = [SimpleNamespace(stage='RUNNING', raw={'sha': RESTORED}),
                                                      SimpleNamespace(stage=stage, raw={'sha': revision})]
            with self.subTest(stage=stage, revision=revision), self.assertRaisesRegex(RuntimeError, 'runtime changed'):
                self.observe()


if __name__ == '__main__':
    unittest.main()
