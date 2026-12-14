"""Pre-pointer rollback checks actual parent and never replays an uncertain commit."""
import unittest
import urllib.error
import urllib.parse
from types import SimpleNamespace
from unittest.mock import Mock, patch

from scripts import ccrd_lifecycle as lifecycle
from scripts import ccrd_publication_coordinator as coordinator
from scripts import ccrd_rollback as rollback
from scripts import ccrd_space_activation as space
from scripts import ccrd_transaction as tx
from tests.test_ccrd_activation_recovery import RecoveryTests
from tests.test_ccrd_metadata_patch import OLD
from tests.test_ccrd_pointer_transition import PointerMemory
from tests.test_ccrd_space_activation import NEW_REV, REV
from tests.test_ccrd_transaction import MemoryStore


RESTORED = 'f' * 40


class CcrdRollbackTests(RecoveryTests):
    def setUp(self):
        super().setUp()
        self.parent_store = SimpleNamespace(generation=self.manifest_parent_generation(),
                                            read_manifest=Mock(return_value=self.pointer))

    def prepare_journal(self, *, candidate=False):
        self.api.space_info.return_value = SimpleNamespace(sha=REV)
        self.api.get_space_runtime.return_value = SimpleNamespace(stage='RUNNING', raw={'sha': REV})
        plan = self.activation_plan(); self.activation_plan_cache = plan
        journal, pointer = MemoryStore(), PointerMemory(self.pointer)
        coordinator.prepare(journal, parent_pointer=self.pointer, candidate_plan=self.plan_value,
                            description=self.description, activation_plan=plan,
                            pointer_store=pointer, transaction='1' * 32)
        coordinator.start_space(journal)
        if candidate:
            self.api.space_info.return_value = SimpleNamespace(sha=NEW_REV)
            self.api.get_space_runtime.return_value = SimpleNamespace(stage='RUNNING', raw={'sha': NEW_REV})
            activation = {'kind': 'ccrd-space-activation-observation', 'revision': NEW_REV,
                          'generation': self.plan_value['generation'], 'manifest_sha256': self.plan_value['manifest_sha256'],
                          'runtime_observed_twice': True}
            consumed = {'generation': self.plan_value['generation'], 'cw0': self.plan_value['identity']['new_text'],
                        'cw0_bytes_verified': True, 'status_observed_twice': True,
                        'loaded_sources': ['CCRD', 'CW', 'PLA', 'RMRB']}
            coordinator.observe_space(journal, api=self.api, get=self.candidate_get, child_of=lambda *_: True,
                                      observe_activation=lambda *_a, **_k: activation, observe_consumer=lambda *_a: consumed)
        return journal, pointer, plan

    def get(self, url, limit):
        revision = url.split('/resolve/', 1)[1].split('/', 1)[0]
        relative = urllib.parse.unquote(url.split('/resolve/' + revision + '/', 1)[1])
        if relative == 'data/ocr-release.json': raise urllib.error.HTTPError(url, 404, 'missing', {}, None)
        if revision == NEW_REV:
            return self.candidate_get(url, limit)
        if revision in {REV, RESTORED}:
            if relative == space.ACTIVATION: return self.parent_activation
            if relative == str(space.source.CORPUS_PATH): return OLD.encode()
            return (self.parent / relative).read_bytes()
        raise ValueError('unexpected revision')

    def parent_activation_receipt(self, revision):
        return {'kind': 'ccrd-space-activation-observation', 'revision': revision,
                'generation': self.manifest_parent_generation(), 'manifest_sha256': self.pointer_sha,
                'runtime_observed_twice': True}

    def test_existing_parent_is_observed_without_space_or_pointer_write(self):
        journal, pointer, _ = self.prepare_journal()
        started = rollback.start(journal, pointer, api=self.api, get=self.get, parent_store=self.parent_store)
        self.assertEqual(started.record['state'], 'rollback-intent')
        result = rollback.observe(journal, pointer, api=self.api, get=self.get, parent_store=self.parent_store,
                                  observe_activation=lambda *_a, **_k: self.parent_activation_receipt(REV),
                                  observe_consumer=lambda *_a: self.observed)
        self.assertEqual(result['status'], 'parent'); self.assertEqual(tx.load(journal).record['state'], 'rolled-back')
        self.assertEqual(pointer.writes, 0); self.api.create_commit.assert_not_called()

    def test_candidate_rollback_unknown_response_is_not_replayed_and_parent_is_reverified(self):
        journal, pointer, plan = self.prepare_journal(candidate=True)
        args = {'api': self.api, 'get': self.get, 'parent_store': self.parent_store, 'child_of': lambda *_: True}
        rollback.start(journal, pointer, **args)
        def lost(**kwargs):
            self.assertEqual(kwargs['parent_commit'], NEW_REV)
            expected = rollback.recovery._parent_map(plan)
            operations = kwargs['operations']
            self.assertEqual(len(operations), 6)
            self.assertEqual({item.path_in_repo: item.path_or_fileobj for item in operations}, {
                path: self.get(space._url(REV, path), member['bytes']) for path, member in expected.items()})
            self.api.space_info.return_value = SimpleNamespace(sha=RESTORED)
            self.api.get_space_runtime.return_value = SimpleNamespace(stage='RUNNING', raw={'sha': RESTORED})
            raise TimeoutError('commit applied, response lost')
        self.api.create_commit.side_effect = lost
        with self.assertRaises(TimeoutError):
            rollback.apply_once(journal, pointer, **args)
        self.assertEqual(tx.load(journal).record['state'], 'rollback-claimed')
        with self.assertRaisesRegex(ValueError, 'expected state'):
            rollback.apply_once(journal, pointer, **args)
        self.api.create_commit.assert_called_once()
        args.update(child_of=lambda parent, child: (parent, child) == (NEW_REV, RESTORED),
                    observe_activation=lambda *_a, **_k: self.parent_activation_receipt(RESTORED))
        claimed, evidence = tx.load(journal), journal.evidence.copy()

        def consume_then_lose_manifest(*_):
            self.parent_store.read_manifest.return_value = None
            return self.observed

        with self.assertRaisesRegex(ValueError, 'parent immutable manifest is missing or differs'):
            rollback.observe(journal, pointer, observe_consumer=consume_then_lose_manifest, **args)
        self.assertEqual((tx.load(journal), journal.evidence), (claimed, evidence))
        self.parent_store.read_manifest.return_value = self.pointer
        result = rollback.observe(journal, pointer, observe_consumer=lambda *_: self.observed, **args)
        self.assertEqual(result['status'], 'restored-child')
        self.assertEqual(tx.load(journal).record['state'], 'rolled-back')
        self.assertEqual(pointer.raw, self.pointer); self.assertEqual(pointer.writes, 0)
        self.assertEqual(tx.audit(journal, tx.load(journal)), 6)

    def test_published_candidate_pointer_refuses_rollback_start(self):
        journal, pointer, _ = self.prepare_journal(candidate=True)
        pointer.raw = self.target_manifest
        with self.assertRaisesRegex(ValueError, 'pre-publication parent'):
            rollback.start(journal, pointer, api=self.api, get=self.get, child_of=lambda *_: True,
                           parent_store=self.parent_store)
        self.parent_store.read_manifest.assert_not_called()
        self.assertEqual(tx.load(journal).record['state'], 'space-verified')
        self.api.create_commit.assert_not_called()

    def test_unverified_candidate_cannot_start_rollback(self):
        journal, pointer, _ = self.prepare_journal()
        self.api.space_info.return_value = SimpleNamespace(sha=NEW_REV)
        self.api.get_space_runtime.return_value = SimpleNamespace(stage='RUNNING', raw={'sha': NEW_REV})
        with self.assertRaisesRegex(ValueError, 'durably observed'):
            rollback.start(journal, pointer, api=self.api, get=self.get, child_of=lambda *_: True,
                           parent_store=self.parent_store)
        self.assertEqual(tx.load(journal).record['state'], 'space-intent')
        self.api.create_commit.assert_not_called()

    def test_candidate_rollback_does_not_remove_active_ocr_configuration(self):
        journal, pointer, _ = self.prepare_journal(candidate=True)
        self.api.get_space_variables.return_value = {'CCRD_OCR_RELEASE_PATH': SimpleNamespace(value='configured')}
        with self.assertRaisesRegex(ValueError, 'OCR configuration'):
            rollback.start(journal, pointer, api=self.api, get=self.get, child_of=lambda *_: True,
                           parent_store=self.parent_store)
        self.assertEqual(tx.load(journal).record['state'], 'space-verified')
        self.api.create_commit.assert_not_called()

    def test_bad_parent_bytes_or_unclaimed_child_never_complete(self):
        journal, pointer, _ = self.prepare_journal(candidate=True)
        args = {'api': self.api, 'parent_store': self.parent_store, 'child_of': lambda *_: True}
        with self.assertRaisesRegex(ValueError, 'path differs'):
            rollback.start(journal, pointer, get=lambda *_: b'bad', **args)
        self.assertEqual(tx.load(journal).record['state'], 'space-verified')
        rollback.start(journal, pointer, get=self.get, **args)
        with self.assertRaisesRegex(ValueError, 'without a durable write claim'):
            rollback.observe(journal, pointer, get=self.get, **args,
                             observe_activation=lambda *_a, **_k: self.parent_activation_receipt(NEW_REV),
                             observe_consumer=lambda *_a: self.observed)
        self.assertEqual(tx.load(journal).record['state'], 'rollback-intent')
        self.api.create_commit.assert_not_called()

    def test_parent_consumer_or_activation_drift_cannot_complete(self):
        journal, pointer, _ = self.prepare_journal()
        args = {'api': self.api, 'get': self.get, 'parent_store': self.parent_store}
        rollback.start(journal, pointer, **args)
        with self.assertRaisesRegex(ValueError, 'consumer did not verify'):
            rollback.observe(journal, pointer, **args,
                             observe_activation=lambda *_a, **_k: self.parent_activation_receipt(REV),
                             observe_consumer=lambda *_a: {**self.observed, 'cw0_bytes_verified': False})
        values = iter([self.parent_activation_receipt(REV), {**self.parent_activation_receipt(REV), 'revision': '0' * 40}])
        with self.assertRaisesRegex(ValueError, 'activation changed'):
            rollback.observe(journal, pointer, **args,
                             observe_activation=lambda *_a, **_k: next(values), observe_consumer=lambda *_a: self.observed)
        self.assertEqual(tx.load(journal).record['state'], 'rollback-intent')
        self.assertEqual(pointer.writes, 0)
        self.api.create_commit.assert_not_called()

    def test_missing_or_wrong_immutable_manifest_blocks_intent_claim_and_acceptance(self):
        args = {'api': self.api, 'get': self.get, 'parent_store': self.parent_store, 'child_of': lambda *_: True}
        for action in (rollback.start, rollback.apply_once, rollback.observe):
            journal, pointer, _ = self.prepare_journal(candidate=action is rollback.apply_once)
            before = tx.load(journal)
            if action is not rollback.start:
                # Model a pending intent from a previous invocation/implementation.
                before = tx.advance(journal, before, 'rollback-intent')
            extra = {} if action is not rollback.observe else {
                'observe_activation': lambda *_a, **_k: self.parent_activation_receipt(REV),
                'observe_consumer': lambda *_a: self.observed}
            records, evidence, writes = journal.records.copy(), journal.evidence.copy(), journal.writes
            for raw in (None, self.pointer[:-1], self.pointer + b'\n', self.target_manifest, bytearray(self.pointer)):
                self.parent_store.read_manifest.reset_mock()
                self.parent_store.read_manifest.return_value = raw
                with self.subTest(action=action.__name__, raw_type=type(raw).__name__,
                                  length=len(raw) if raw is not None else None), \
                        self.assertRaisesRegex(ValueError, 'parent immutable manifest is missing or differs'):
                    action(journal, pointer, **args, **extra)
                self.parent_store.read_manifest.assert_called_once_with()
                self.assertEqual(tx.load(journal), before)
                self.assertEqual((journal.records, journal.evidence, journal.writes), (records, evidence, writes))
                self.assertEqual(pointer.raw, self.pointer)
                self.assertEqual(pointer.writes, 0)
                self.api.create_commit.assert_not_called()

    def test_restored_selector_cannot_be_replaced_by_current_pointer_alias(self):
        journal, pointer, _ = self.prepare_journal()
        args = {'api': self.api, 'parent_store': self.parent_store}
        current = rollback.start(journal, pointer, get=self.get, **args)
        self.parent_activation = self.parent_activation.replace(
            f'generations/{self.manifest_parent_generation()}/manifest.json'.encode(), b'current.json')
        self.parent_store.read_manifest.reset_mock()
        with self.assertRaisesRegex(ValueError, 'recovery path differs: data/index-release.json'):
            rollback.observe(journal, pointer, get=self.get, **args)
        self.parent_store.read_manifest.assert_not_called()
        self.assertEqual(tx.load(journal), current)
        self.assertFalse(journal.evidence)
        self.assertEqual(pointer.writes, 0)
        self.api.create_commit.assert_not_called()

    def test_reader_for_other_generation_is_rejected_even_with_exact_pointer_bytes(self):
        journal, pointer, _ = self.prepare_journal()
        current = tx.load(journal)
        self.parent_store.generation = self.plan_value['generation']
        with self.assertRaisesRegex(ValueError, 'reader points to a different generation'):
            rollback.start(journal, pointer, api=self.api, get=self.get, parent_store=self.parent_store)
        self.parent_store.read_manifest.assert_not_called()
        self.assertEqual(tx.load(journal), current)
        self.assertEqual(pointer.writes, 0)
        self.api.create_commit.assert_not_called()

    def test_manifest_removed_after_direct_claim_check_refuses_dispatch_and_replay(self):
        journal, pointer, _ = self.prepare_journal(candidate=True)
        args = {'api': self.api, 'get': self.get, 'parent_store': self.parent_store, 'child_of': lambda *_: True}
        rollback.start(journal, pointer, **args)
        self.parent_store.read_manifest.reset_mock()
        check_write_claim = tx.check_write_claim

        def check(*args, **kwargs):
            check_write_claim(*args, **kwargs)
            self.parent_store.read_manifest.return_value = None

        with patch.object(tx, 'check_write_claim', side_effect=check), \
                self.assertRaisesRegex(ValueError, 'parent immutable manifest is missing or differs'):
            rollback.apply_once(journal, pointer, **args)
        self.assertEqual(self.parent_store.read_manifest.call_count, 2)
        claimed = tx.load(journal)
        self.assertEqual(claimed.record['state'], 'rollback-claimed')
        self.parent_store.read_manifest.return_value = self.pointer
        with self.assertRaisesRegex(ValueError, 'expected state'):
            rollback.apply_once(journal, pointer, **args)
        self.assertEqual(tx.load(journal), claimed)
        self.assertEqual(pointer.writes, 0)
        self.api.create_commit.assert_not_called()


if __name__ == '__main__':
    unittest.main()
