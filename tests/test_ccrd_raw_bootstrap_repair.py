"""Settled first-cutover failure and forward repair; synthetic transports only."""
import json
import unittest
from unittest.mock import patch

from scripts import ccrd_raw_bootstrap_repair as repair
from tests import test_ccrd_raw_bootstrap as fixture


FAILED = fixture.CHILD
REPAIR, TREE = '5' * 40, '6' * 40
CHANGES = ('start.sh', 'tests/test_prepare_raw_snapshot.py')


class Hub(fixture.Hub):
    def __init__(self, prepared, events):
        super().__init__(prepared, events)
        self.files[REPAIR] = dict(self.files[FAILED])
        self.repair = dict(parent_revision=FAILED, revision=REPAIR, tree=TREE, files=87)
        self.paths = CHANGES

    def tree_identity(self, revision):
        return self.repair if revision == REPAIR else super().tree_identity(revision)

    def changed_paths(self, revision):
        if revision != REPAIR:
            raise AssertionError('unexpected exact diff check')
        return self.paths

    def promote(self, *, parent_revision, revision):
        if parent_revision != FAILED or revision != REPAIR or self.active != FAILED:
            raise AssertionError('unguarded repair')
        self.events.append('repair-promote')
        self.active = revision
        return revision


class RepairTests(unittest.TestCase):
    def setUp(self):
        self.seed = fixture.BootstrapTests()
        self.addCleanup(self.seed.doCleanups)
        self.seed.setUp()
        self.seed.stage()
        self.p = self.seed.prepared
        self.hub = Hub(self.p, self.seed.events)
        self.hub.active = FAILED
        self.hub.running = ('RUNTIME_ERROR', FAILED)
        self.claims = {}
        self.plan = self.make_plan()
        self.sha = repair.lifecycle.digest(self.plan)
        self.live = dict(approved_original_sha256=self.seed.sha, approved_repair_sha256=self.sha,
                         hub=self.hub, pointer_store=self.seed.pointer, store=self.seed.store,
                         check_writers=lambda: True)
        self.before = list(self.seed.events)

    def claim(self, sha):
        if FAILED in self.claims:
            return False
        self.claims[FAILED] = sha
        return True

    def make_plan(self, **overrides):
        return repair.make_plan(self.p, self.seed.plan, approved_original_sha256=self.seed.sha,
                                **{**self.hub.repair, 'failed_stage': 'RUNTIME_ERROR', 'changed_paths': CHANGES, **overrides})

    def apply(self, plan=None, **kwargs):
        return repair.apply_once(self.p, self.seed.plan, plan or self.plan,
                                 **{**self.live, 'git': self.hub, 'claim_once': self.claim, 'promote': self.hub.promote, **kwargs})

    def observe(self, **kwargs):
        return repair.observe(self.p, self.seed.plan, self.plan,
                              **{**self.live, 'get_consumer': self.seed.get, **kwargs})

    def test_settled_failed_child_exact_forward_repair_and_receipt(self):
        self.assertIsNone(self.observe())
        sent = self.apply()
        self.assertEqual(sent['revision'], REPAIR)
        self.assertFalse(sent['runtime_verified'])
        self.assertFalse(sent['pointer_written'])
        self.hub.running = ('RUNNING_BUILDING', FAILED)
        with self.assertRaises(repair.bootstrap.recovery.RuntimePending):
            self.observe()
        self.hub.running = ('RUNNING', REPAIR)
        raw = self.observe()
        identity = repair.read_receipt(raw, approved_receipt_sha256=repair.lifecycle.digest(raw), prepared=self.p,
                                       original_raw=self.seed.plan, repair_raw=self.plan,
                                       approved_original_sha256=self.seed.sha, approved_repair_sha256=self.sha)
        self.assertEqual(identity['kind'], repair.RECEIPT_KIND)
        self.assertEqual(identity['original_plan_sha256'], self.seed.sha)
        self.assertEqual(identity['changed_paths'], list(CHANGES))
        self.assertEqual(identity['revision'], REPAIR)
        self.assertEqual(identity['pin'], json.loads(self.seed.plan)['pin'])
        writes = [e for e in self.seed.events[len(self.before):] if isinstance(e, tuple) or e in ('create-pin', 'repair-promote')]
        self.assertEqual(writes, ['repair-promote'])
        self.assertEqual(self.seed.pointer.read_for_update(), (self.p.index_manifest, fixture.ETAG))
        with self.assertRaisesRegex(ValueError, 'exact approval'):
            repair.read_receipt(raw, approved_receipt_sha256='f' * 64, prepared=self.p,
                                original_raw=self.seed.plan, repair_raw=self.plan,
                                approved_original_sha256=self.seed.sha, approved_repair_sha256=self.sha)

    def test_unknown_initial_dispatch_or_unattributed_failure_rejected_before_claim(self):
        for self.hub.active, self.hub.running in (
            (fixture.PARENT, ('RUNNING', fixture.PARENT)), (fixture.OTHER, ('RUNTIME_ERROR', fixture.OTHER)),
            (FAILED, ('RUNTIME_ERROR', fixture.PARENT)), (FAILED, ('BUILD_ERROR', None)),
            (FAILED, ('APP_STARTING', FAILED)), (FAILED, ('RUNNING', FAILED)),
        ):
            with self.subTest(active=self.hub.active, runtime=self.hub.running), self.assertRaisesRegex(ValueError, 'settled failure'):
                self.apply()
            self.assertFalse(self.claims)
        self.assertNotIn('repair-promote', self.seed.events)

    def test_drift_in_either_selector_pointer_etag_or_closure_refused(self):
        for revision in (FAILED, REPAIR):
            for path in (repair.bootstrap.space.ACTIVATION, repair.bootstrap.RAW_PATH):
                with self.subTest(revision=revision, path=path):
                    with patch.dict(self.hub.files[revision], {path: b'not the approved pin'}), self.assertRaisesRegex(ValueError, 'activation differs'):
                        self.apply()
        for which, value in (('etag', '"new"'), ('raw', b'foreign')):
            with patch.object(self.seed.pointer, which, value), self.assertRaisesRegex(ValueError, 'pointer bytes or ETag changed'):
                self.apply()
        key = next(iter(self.seed.store.members))
        with patch.dict(self.seed.store.members, {key: None}), self.assertRaisesRegex(ValueError, 'closure incomplete'):
            self.apply()
        with patch.object(self.seed.store, 'root', None), self.assertRaisesRegex(ValueError, 'retained pin'):
            self.apply()
        with patch.object(self.hub, 'ocr_witness', False), self.assertRaisesRegex(ValueError, 'OCR scope'):
            self.apply()
        self.assertFalse(self.claims)

    def test_approved_whitelist_and_verified_diff(self):
        for paths in (('data/raw-release.json',), ('app.py', 'app.py'), ('../app.py',), ('tests/test_bootstrap.py',),
                      ('tests/test_bootstrap.py', 'app.py'), ('app.py', 'tests/subdir/test_corpus.py')):
            with self.subTest(paths=paths), self.assertRaisesRegex(ValueError, 'minimal code allowlist'):
                self.make_plan(changed_paths=paths)
        with self.assertRaisesRegex(ValueError, 'exact approval'):
            self.apply(plan=self.plan + b' ')
        self.hub.paths = (*CHANGES, 'data/search_data.json.gz')
        with self.assertRaisesRegex(ValueError, 'exact diff differs'):
            self.apply()
        self.assertFalse(self.claims)

    def test_coordination_lost_before_or_after_claim(self):
        with self.assertRaisesRegex(ValueError, 'checks refused forward repair'):
            self.apply(check_writers=lambda: False)
        self.assertFalse(self.claims)
        with self.assertRaisesRegex(ValueError, 'checks refused forward repair'):
            self.apply(check_writers=lambda: not self.claims)
        self.assertEqual(self.claims, {FAILED: self.sha})
        with self.assertRaisesRegex(ValueError, 'already claimed'):
            self.apply()
        self.assertNotIn('repair-promote', self.seed.events)

    def test_competing_plan_and_uncertain_claim_are_observation_only(self):
        def lost(sha):
            self.assertTrue(self.claim(sha))
            raise TimeoutError()
        with self.assertRaisesRegex(repair.bootstrap.ObservationRequired, 'claim not confirmed'):
            self.apply(claim_once=lost)
        self.assertIsNone(self.observe())
        other = self.make_plan(tree='7' * 40)
        self.hub.repair['tree'] = '7' * 40
        with self.assertRaisesRegex(ValueError, 'already claimed'):
            self.apply(plan=other, approved_repair_sha256=repair.lifecycle.digest(other))
        self.assertNotIn('repair-promote', self.seed.events)

    def test_unknown_dispatch_committed_but_stale_consumer_not_a_receipt(self):
        def lost(**kwargs):
            self.hub.promote(**kwargs)
            raise TimeoutError()
        with self.assertRaises(repair.bootstrap.ObservationRequired):
            self.apply(promote=lost)
        with self.assertRaisesRegex(ValueError, 'settled failure'):
            self.apply()
        self.assertEqual(self.seed.events.count('repair-promote'), 1)
        self.hub.running = ('RUNNING', FAILED)
        with self.assertRaisesRegex(ValueError, 'runtime is not the approved exact child'):
            self.observe()
        self.hub.running = ('RUNNING', REPAIR)
        def stale(url, limit):
            body = self.seed.get(url, limit)
            return body if '/api/download/' in url else body.replace(self.p.identities.release_sha256.encode(), b'0' * 64)
        with self.assertRaisesRegex(ValueError, 'raw_activation_sha256 differs'):
            self.observe(get_consumer=stale)
        self.assertTrue(self.observe())


if __name__ == '__main__':
    unittest.main()
