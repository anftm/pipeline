"""Finalization is one explicit action bound to the durable transaction."""
import sys
import unittest
import urllib.error
from functools import partial
from io import BytesIO
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock, call, patch

from scripts import ccrd_auto_finalize as subject
from scripts import ccrd_publication_coordinator as coordinator
from scripts import ccrd_transaction as tx
from tests.test_ccrd_auto_activate import AutoActivateTests
from tests.test_ccrd_metadata_patch import NEW
from tests.test_ccrd_pointer_transition import PointerMemory
from tests.test_ccrd_space_activation import NEW_REV, REV
from tests.test_ccrd_transaction import MemoryStore, evidence


RESTORED = 'f' * 40
ACTIONS = {'observe-space': ('coordinator', 'observe_space'), 'start-pointer': ('coordinator', 'start_pointer'),
           'apply-pointer': ('coordinator', 'apply_pointer_once'), 'observe-pointer': ('coordinator', 'observe_pointer'),
           'finish': ('coordinator', 'finish'), 'rollback-start': ('rollback', 'start'),
           'rollback-apply': ('rollback', 'apply_once'), 'rollback-observe': ('rollback', 'observe')}


class AutoFinalizeTests(AutoActivateTests):
    def prepared(self):
        bundle = self.bundle(); journal = MemoryStore(); pointer = PointerMemory(self.pointer)
        plan = self.activation_plan()
        current = coordinator.prepare(journal, parent_pointer=self.pointer, candidate_plan=self.plan_value,
                                      description=self.description, activation_plan=plan,
                                      pointer_store=pointer, transaction='1' * 32)
        return bundle, journal, pointer, current

    def test_exact_transaction_and_bundle_required_before_action(self):
        bundle, journal, pointer, _ = self.prepared()
        with patch.object(subject.coordinator, 'start_pointer') as action:
            with self.assertRaisesRegex(ValueError, 'does not match requested'):
                subject.step('start-pointer', '2' * 32, bundle=bundle, token='fixture', api=self.api,
                             journal=journal, pointer_store=pointer)
            action.assert_not_called()
        with self.assertRaises(ValueError):
            subject.step('unknown', '1' * 32, bundle=bundle, token='fixture', api=self.api,
                         journal=journal, pointer_store=pointer)
        self.assertEqual(pointer.writes, 0)

    def test_finalize_workflow_is_explicit_and_pinned_to_original_stage_run(self):
        import yaml
        from pathlib import Path
        flow = yaml.load((Path(__file__).resolve().parents[1] / '.github/workflows/ccrd-finalize-staged.yml').read_text(),
                         Loader=yaml.BaseLoader)
        self.assertEqual(set(flow['on']), {'workflow_dispatch'})
        self.assertEqual(flow['permissions'], {'contents': 'read', 'actions': 'read'})
        self.assertEqual(flow['concurrency']['group'], 'publish-ccrd-index')
        inputs = flow['on']['workflow_dispatch']['inputs']
        self.assertEqual(inputs['mode']['options'], list(subject.MODES))
        self.assertEqual(inputs['known_writers_coordinated']['default'], 'false')
        commands = '\n'.join(step.get('run', '') for step in flow['jobs']['reconcile']['steps'])
        self.assertIn('scripts/ccrd_stage_provenance.py', commands)
        self.assertIn('--sha "$STAGE_SHA"', commands)
        self.assertIn('/attempts/1/jobs?per_page=100', commands)
        self.assertIn('scripts/ccrd_auto_finalize.py', commands)
        self.assertNotIn('git push', commands)

    def test_space_acceptance_requires_unchanged_parent_pointer(self):
        bundle, journal, pointer, _ = self.prepared()
        pointer.raw = b'foreign'
        with patch.object(subject.coordinator, 'observe_space') as observe:
            with self.assertRaisesRegex(ValueError, 'not the exact parent'):
                subject.step('observe-space', '1' * 32, bundle=bundle, token='fixture', api=self.api,
                             journal=journal, pointer_store=pointer, store_factory=lambda **_k: Mock())
            observe.assert_not_called()
        self.assertEqual(pointer.writes, 0)

    def finalize(self, mode, bundle, journal, pointer):
        return subject.step(mode, '1' * 32, bundle=bundle, token='fixture', api=self.api,
                            journal=journal, pointer_store=pointer, store_factory=self.store_factory,
                            capture=lambda *_: (NEW.encode(), self.capture()))

    def test_each_mode_invokes_only_its_named_action(self):
        bundle, journal, pointer, current = self.prepared()
        for mode, (owner, name) in ACTIONS.items():
            with self.subTest(mode=mode), patch.object(getattr(subject, owner), name) as called:
                called.return_value = current if mode in {'start-pointer', 'finish', 'rollback-start'} else {'status': 'observed'}
                result = self.finalize(mode, bundle, journal, pointer)
                called.assert_called_once(); self.assertEqual(result['mode'], mode)
                self.assertFalse(result['external_writers_verified'])
        self.assertEqual(self.store_requests, [self.manifest_parent_generation() if mode.startswith('rollback-')
                                               else self.plan_value['generation'] for mode in ACTIONS])
        self.assertEqual(pointer.writes, 0)

    def test_all_modes_refuse_raw_even_if_consumer_can_look_ready(self):
        bundle, journal, pointer, current = self.prepared()
        self.hub.cutover()
        self.assertEqual(set(ACTIONS), set(subject.MODES))
        for mode, (owner, name) in ACTIONS.items():
            with self.subTest(mode=mode), patch.object(getattr(subject, owner), name) as action:
                with self.assertRaisesRegex(RuntimeError, 'raw activation path exists'):
                    self.finalize(mode, bundle, journal, pointer)
                action.assert_not_called()
        self.assertEqual(journal.head, current.head_raw); self.assertEqual(pointer.writes, 0)
        self.assertEqual(self.store_requests, [])
        self.api.create_commit.assert_not_called()

    def test_rollback_modes_do_not_resume_a_prepared_transaction(self):
        bundle, journal, pointer, current = self.prepared()
        before = self.journal_snapshot(journal)
        with patch.object(self.parent_store, 'read_manifest') as read:
            for mode in ('rollback-start', 'rollback-apply', 'rollback-observe'):
                with self.subTest(mode=mode), self.assertRaisesRegex(ValueError, 'expected state'):
                    self.finalize(mode, bundle, journal, pointer)
            read.assert_not_called()
        self.assertEqual(self.journal_snapshot(journal), before)
        self.assertEqual(current.record['state'], 'prepared')
        self.api.create_commit.assert_not_called()
        self.assertEqual(pointer.writes, 0)

    def action_journal(self, mode, planned, transaction='1' * 32):
        """Build an audited, eligible legacy journal without dispatching effects."""
        journal = MemoryStore()
        current = coordinator.prepare(journal, parent_pointer=self.pointer, candidate_plan=self.plan_value,
                                      description=self.description, activation_plan=planned,
                                      pointer_store=PointerMemory(self.pointer), transaction=transaction)
        current = tx.advance(journal, current, 'space-intent')
        if mode in {'observe-space', 'rollback-start'}:
            return journal
        if mode == 'rollback-observe':
            tx.advance(journal, current, 'rollback-intent')
            return journal
        current = tx.advance(journal, current, 'space-verified', space_revision=NEW_REV,
                             evidence=evidence(revision=NEW_REV, generation=self.plan_value['generation'],
                                               manifest_sha256=self.plan_value['manifest_sha256'],
                                               space_plan_sha256=planned['plan_sha256']))
        if mode == 'start-pointer':
            return journal
        if mode == 'rollback-apply':
            tx.advance(journal, current, 'rollback-intent')
            return journal
        current = tx.advance(journal, current, 'pointer-intent')
        if mode == 'finish':
            tx.advance(journal, current, 'pointer-verified')
        return journal

    def action_inputs(self, mode, planned):
        self.activation_plan_cache = planned
        revision = REV if mode in {'rollback-start', 'rollback-observe'} else NEW_REV
        self.hub.revision = revision
        self.api.space_info.return_value = SimpleNamespace(sha=revision)
        self.api.get_space_runtime.return_value = SimpleNamespace(stage='RUNNING', raw={'sha': revision})
        pointer = PointerMemory(self.target_manifest if mode in {'observe-pointer', 'finish'} else self.pointer)
        live = self.pointer_args()
        live = {key: live[key] for key in ('observe_activation', 'observe_consumer')}

        def get(url, limit):
            if url.endswith('/data/ocr-release.json'):
                raise urllib.error.HTTPError(url, 404, 'fixture OCR absent', {}, None)
            return (self.candidate_get if f'/resolve/{NEW_REV}/' in url else self.get)(url, limit)

        if mode in {'observe-space', 'rollback-start', 'rollback-apply', 'rollback-observe'}:
            reads = {'get': get, 'child_of': lambda *_: True}
            if mode == 'observe-space':
                reads.update(live)
            elif mode == 'rollback-observe':
                reads.update(observe_activation=lambda *_a, **_k: {
                    'kind': 'ccrd-space-activation-observation', 'revision': REV,
                    'generation': self.manifest_parent_generation(), 'manifest_sha256': self.pointer_sha,
                    'runtime_observed_twice': True}, observe_consumer=lambda *_a: self.observed)
        elif mode in {'apply-pointer', 'observe-pointer', 'finish'}:
            reads = live
        else:
            reads = {}
        return pointer, reads

    @staticmethod
    def journal_snapshot(journal):
        return (tx.load(journal), journal.intents.copy(), journal.records.copy(), journal.evidence.copy(), journal.writes)

    def test_each_mode_refuses_reloaded_eligible_head_or_etag_drift(self):
        bundle, planned = self.bundle(), self.activation_plan()
        eligible_claims = {'observe-space': 'space', 'observe-pointer': 'pointer',
                           'rollback-start': 'space', 'rollback-observe': 'rollback'}
        for mode, (owner, name) in ACTIONS.items():
            drifts = ('transaction', 'etag', 'claim') if mode in eligible_claims else ('transaction', 'etag')
            for drift in drifts:
                journal = self.action_journal(mode, planned)
                pointer, reads = self.action_inputs(mode, planned)
                helper_owner = getattr(subject, owner)
                helper = partial(getattr(helper_owner, name), **reads)
                admitted = tx.load(journal)
                external = []

                def replace_before_helper(*args, **kwargs):
                    if drift == 'etag':
                        journal.etag = '"external-etag"'
                    elif drift == 'claim':
                        tx.claim_write(journal, admitted, operation=eligible_claims[mode])
                    else:
                        replacement = self.action_journal(mode, planned, transaction='2' * 32)
                        journal.intents.update(replacement.intents)
                        journal.records.update(replacement.records)
                        journal.evidence.update(replacement.evidence)
                        journal.head, journal.etag = replacement.head, replacement.etag
                    external.append(self.journal_snapshot(journal))
                    self.assertNotEqual(external[0][0], admitted)
                    tx.audit(journal, external[0][0])
                    return helper(*args, **kwargs)

                with self.subTest(mode=mode, drift=drift), \
                        patch.object(helper_owner, name, side_effect=replace_before_helper), \
                        self.assertRaisesRegex(ValueError, 'admitted journal Current changed'):
                    self.finalize(mode, bundle, journal, pointer)
                self.assertEqual(self.journal_snapshot(journal), external[0])
                self.assertEqual(pointer.writes, 0)
                self.api.create_commit.assert_not_called()

    def test_exact_action_readback_is_pinned_even_for_lost_head_response(self):
        bundle, planned = self.bundle(), self.activation_plan()
        journal = self.action_journal('start-pointer', planned)
        pointer, _ = self.action_inputs('start-pointer', planned)
        journal.lose_head = True
        result = self.finalize('start-pointer', bundle, journal, pointer)
        self.assertEqual(result['state'], 'pointer-intent')
        self.assertEqual(result['sequence'], tx.load(journal).record['sequence'])
        self.assertEqual(pointer.writes, 0)
        self.api.create_commit.assert_not_called()

    def test_same_transaction_foreign_successor_or_etag_cannot_be_reported_as_our_action(self):
        bundle, planned = self.bundle(), self.activation_plan()
        for drift in ('head', 'etag'):
            journal = self.action_journal('start-pointer', planned)
            pointer, _ = self.action_inputs('start-pointer', planned)
            start_pointer = coordinator.start_pointer
            external = []

            def start(store):
                result = start_pointer(store)
                if drift == 'head':
                    tx.claim_write(journal, result, operation='pointer')
                else:
                    journal.etag = '"external-etag"'
                external.append(self.journal_snapshot(journal))
                return result

            with self.subTest(drift=drift), patch.object(coordinator, 'start_pointer', side_effect=start), \
                    self.assertRaisesRegex(ValueError, 'admitted journal Current changed'):
                self.finalize('start-pointer', bundle, journal, pointer)
            self.assertEqual(self.journal_snapshot(journal), external[0])
            self.assertEqual(pointer.writes, 0)
        self.api.create_commit.assert_not_called()

    def test_observing_uncertain_space_effect_cannot_record_evidence_after_cutover(self):
        bundle, journal, pointer, current = self.prepared()
        current = tx.advance(journal, current, 'space-intent')
        claimed = tx.claim_write(journal, current, operation='space')
        self.activation_plan_cache = coordinator._intent(journal, claimed)['activation_plan']
        self.hub.revision = NEW_REV
        self.api.space_info.return_value = SimpleNamespace(sha=NEW_REV)
        self.api.get_space_runtime.return_value = SimpleNamespace(stage='RUNNING', raw={'sha': NEW_REV})
        live = self.pointer_args()

        def consumer(*args):
            self.hub.cutover()
            return live['observe_consumer'](*args)

        observe = partial(coordinator.observe_space, get=self.candidate_get, child_of=lambda *_: True,
                          observe_activation=live['observe_activation'], observe_consumer=consumer)
        with patch.object(coordinator, 'observe_space', side_effect=observe), \
                self.assertRaisesRegex(RuntimeError, 'raw activation path exists'):
            self.finalize('observe-space', bundle, journal, pointer)
        self.assertFalse(journal.evidence)
        self.assertEqual(journal.head, claimed.head_raw); self.assertEqual(pointer.writes, 0)
        self.api.create_commit.assert_not_called()

    def test_pointer_cas_rechecks_after_claim_and_cannot_report_success_on_refusal(self):
        bundle = self.bundle()
        for external_write in (False, True):
            self.hub.revision, self.hub.raw = NEW_REV, False
            # ready_for_pointer plans at the original Space parent first.
            self.api.space_info.return_value = SimpleNamespace(sha=REV)
            self.api.get_space_runtime.return_value = SimpleNamespace(stage='RUNNING', raw={'sha': REV})
            journal = self.ready_for_pointer()
            pointer = PointerMemory(self.pointer)
            live = self.pointer_args()
            apply = partial(coordinator.apply_pointer_once, observe_activation=live['observe_activation'],
                            observe_consumer=live['observe_consumer'])
            read_for_update = pointer.read_for_update

            def read():
                raw, etag = read_for_update()
                if not self.hub.raw and tx.load(journal).record['state'] == 'pointer-claimed':
                    self.hub.cutover()
                    if external_write:
                        # A matching readback is not evidence our denied CAS ran.
                        pointer.raw = self.target_manifest
                return raw, etag

            with self.subTest(external_write=external_write), patch.object(pointer, 'read_for_update', side_effect=read), \
                    patch.object(coordinator, 'apply_pointer_once', side_effect=apply), \
                    self.assertRaisesRegex(RuntimeError, 'raw activation path exists'):
                self.finalize('apply-pointer', bundle, journal, pointer)
            self.assertEqual(tx.load(journal).record['state'], 'pointer-claimed')
            self.assertEqual(pointer.writes, 0)

    def test_rollback_manifest_loss_during_live_guard_stops_each_journal_write(self):
        bundle, planned = self.bundle(), self.activation_plan()
        guard = subject.legacy.require_index_only_space
        modes = {'rollback-start': 'start', 'rollback-apply': 'apply_once', 'rollback-observe': 'observe'}
        for mode, name in modes.items():
            operation = getattr(subject.rollback, name)
            order = ('evidence', 'record', 'head') if mode == 'rollback-observe' else ('record', 'head')
            for pos, kind in enumerate(order):
                journal = self.action_journal(mode, planned)
                pointer, reads = self.action_inputs(mode, planned)
                previous = tx.load(journal)
                self.parent_store.raw_manifest = self.pointer
                guards = []

                def check_space(*args, **kwargs):
                    revision = guard(*args, **kwargs)
                    if kwargs.get('expected_revision') is not None:
                        guards.append(revision)
                        if len(guards) == pos + 1:
                            self.parent_store.raw_manifest = None
                    return revision

                with self.subTest(mode=mode, refused=kind), \
                        patch.object(subject.legacy, 'require_index_only_space', side_effect=check_space), \
                        patch.object(subject.rollback, name, side_effect=partial(operation, **reads)), \
                        patch.object(journal, 'put_evidence', wraps=journal.put_evidence) as evidence_put, \
                        patch.object(journal, 'put_record', wraps=journal.put_record) as record_put, \
                        patch.object(journal, 'put_head', wraps=journal.put_head) as head_put, \
                        self.assertRaisesRegex(ValueError, 'parent immutable manifest is missing or differs'):
                    self.finalize(mode, bundle, journal, pointer)
                self.assertEqual(len(guards), pos + 1)
                for label, put in (('evidence', evidence_put), ('record', record_put), ('head', head_put)):
                    self.assertEqual(put.call_count, int(label in order[:pos]), label)
                self.assertEqual(tx.load(journal), previous)
                tx.audit(journal, previous)
                self.assertEqual((pointer.raw, pointer.writes), (self.pointer, 0))
                self.api.create_commit.assert_not_called()

    def test_rollback_observe_refuses_manifest_drift_during_transition_audit(self):
        bundle, planned = self.bundle(), self.activation_plan()
        journal = self.action_journal('rollback-observe', planned)
        pointer, reads = self.action_inputs('rollback-observe', planned)
        before = self.journal_snapshot(journal)
        exact_active = tx._active

        def audit_then_drift(*args, **kwargs):
            current = exact_active(*args, **kwargs)
            self.parent_store.raw_manifest = self.pointer + b'\n'
            return current

        with patch.object(tx, '_active', side_effect=audit_then_drift), \
                patch.object(subject.rollback, 'observe', side_effect=partial(subject.rollback.observe, **reads)), \
                self.assertRaisesRegex(ValueError, 'parent immutable manifest is missing or differs'):
            self.finalize('rollback-observe', bundle, journal, pointer)
        self.assertEqual(self.journal_snapshot(journal), before)
        self.assertEqual((pointer.raw, pointer.writes), (self.pointer, 0))
        self.api.create_commit.assert_not_called()

    def test_rollback_dispatch_rejects_claim_drift_after_helper_check(self):
        bundle, planned = self.bundle(), self.activation_plan()
        journal = self.action_journal('rollback-apply', planned)
        pointer, reads = self.action_inputs('rollback-apply', planned)
        check_claim = tx.check_write_claim
        external = []

        def check(*args, **kwargs):
            check_claim(*args, **kwargs)
            journal.etag = '"external-etag"'
            external.append(self.journal_snapshot(journal))

        with patch.object(tx, 'check_write_claim', side_effect=check), \
                patch.object(subject.rollback, 'apply_once', side_effect=partial(subject.rollback.apply_once, **reads)), \
                self.assertRaisesRegex(ValueError, 'admitted journal Current changed'):
            self.finalize('rollback-apply', bundle, journal, pointer)
        self.assertEqual(self.journal_snapshot(journal), external[0])
        self.assertEqual(tx.load(journal).record['state'], 'rollback-claimed')
        self.api.create_commit.assert_not_called()
        self.assertEqual(pointer.writes, 0)

    def test_rollback_dispatch_rechecks_manifest_after_space_guard_and_owned_claim(self):
        bundle, planned = self.bundle(), self.activation_plan()
        operation = subject.rollback.apply_once
        guard = subject.legacy.require_index_only_space
        check_dispatch = coordinator._AdmittedJournal.check_dispatch
        for boundary in ('space-guard', 'owned-claim'):
            journal = self.action_journal('rollback-apply', planned)
            pointer, reads = self.action_inputs('rollback-apply', planned)
            self.parent_store.raw_manifest = self.pointer
            trace = []

            def check_space(*args, **kwargs):
                revision = guard(*args, **kwargs)
                if tx.load(journal).record['state'] == 'rollback-claimed':
                    trace.append('space-guard')
                    if boundary == 'space-guard':
                        self.parent_store.raw_manifest = None
                return revision

            def check_owned(admitted, action):
                check_dispatch(admitted, action)
                trace.append('owned-claim')
                if boundary == 'owned-claim':
                    self.parent_store.raw_manifest = None

            def read_manifest():
                trace.append('manifest')
                return self.parent_store.raw_manifest

            with self.subTest(boundary=boundary), \
                    patch.object(subject.legacy, 'require_index_only_space', side_effect=check_space), \
                    patch.object(coordinator._AdmittedJournal, 'check_dispatch', autospec=True, side_effect=check_owned), \
                    patch.object(self.parent_store, 'read_manifest', side_effect=read_manifest), \
                    patch.object(subject.rollback, 'apply_once', side_effect=partial(operation, **reads)), \
                    self.assertRaisesRegex(ValueError, 'parent immutable manifest is missing or differs'):
                self.finalize('rollback-apply', bundle, journal, pointer)
            self.assertEqual(trace[-4:], ['manifest', 'space-guard', 'owned-claim', 'manifest'])
            claimed = self.journal_snapshot(journal)
            self.assertEqual(claimed[0].record['state'], 'rollback-claimed')
            self.parent_store.raw_manifest = self.pointer
            with self.assertRaisesRegex(ValueError, 'expected state'):
                self.finalize('rollback-apply', bundle, journal, pointer)
            self.assertEqual(self.journal_snapshot(journal), claimed)
            self.api.create_commit.assert_not_called()
            self.assertEqual(pointer.writes, 0)

    def test_rollback_default_s3_reader_uses_only_exact_parent_key(self):
        bundle, planned = self.bundle(), self.activation_plan()
        # Exercise the real generation adapter without SDK dependencies or credentials.
        class ClientError(Exception):
            def __init__(self, code):
                super().__init__(code)
                self.response = {'Error': {'Code': code}}

        modules = {'botocore': ModuleType('botocore'),
                   'botocore.config': SimpleNamespace(Config=Mock()),
                   'botocore.exceptions': SimpleNamespace(ClientError=ClientError)}
        bucket = Mock()
        bucket._location.return_value = ('vomebook', 'ccrd-index')
        client = bucket._client.return_value
        parent_key = f'generations/{self.manifest_parent_generation()}/manifest.json'
        bodies = []
        operation = subject.rollback.apply_once
        for failure in ('NoSuchKey', 'AccessDenied', None):
            journal = self.action_journal('rollback-apply', planned)
            pointer, reads = self.action_inputs('rollback-apply', planned)
            current = self.journal_snapshot(journal)
            client.reset_mock()

            def get_object(*, Bucket, Key):
                self.assertEqual((Bucket, Key), ('ccrd-index', parent_key))
                if failure:
                    raise ClientError(failure)
                body = BytesIO(self.pointer)
                bodies.append(body)
                return {'ContentLength': len(self.pointer), 'Body': body}

            def commit(**kwargs):
                self.assertEqual((kwargs['revision'], kwargs['parent_commit']), ('main', NEW_REV))
                self.assertEqual(len(kwargs['operations']), 6)
                self.assertEqual(client.mock_calls, [call.get_object(Bucket='ccrd-index', Key=parent_key)] * 5)
                self.hub.revision = RESTORED
                self.api.space_info.return_value = SimpleNamespace(sha=RESTORED)
                return SimpleNamespace(oid=RESTORED)

            client.get_object.side_effect = get_object
            self.api.create_commit.side_effect = commit
            with self.subTest(failure=failure), patch.dict(sys.modules, modules), \
                    patch.object(subject.objects, 'S3BucketStore', return_value=bucket) as backend, \
                    patch.object(subject.rollback, 'apply_once', side_effect=partial(operation, **reads)):
                step = partial(subject.step, 'rollback-apply', '1' * 32, bundle=bundle, token='fixture',
                               api=self.api, journal=journal, pointer_store=pointer)
                if failure is None:
                    result = step()
                    self.assertEqual((result['state'], result['result']['revision']), ('rollback-claimed', RESTORED))
                    self.api.create_commit.assert_called_once()
                else:
                    with self.assertRaisesRegex(ClientError if failure == 'AccessDenied' else ValueError,
                                                'AccessDenied' if failure == 'AccessDenied' else 'immutable manifest'):
                        step()
                    self.assertEqual(self.journal_snapshot(journal), current)
                    self.api.create_commit.assert_not_called()
                backend.assert_called_once_with()
            self.assertEqual(client.mock_calls, [call.get_object(Bucket='ccrd-index', Key=parent_key)]
                             * (5 if failure is None else 1))
            self.assertEqual(pointer.writes, 0)
        self.assertTrue(all(body.closed for body in bodies))

    def test_pointer_dispatch_requires_exact_claim_even_after_pointer_read(self):
        bundle, planned = self.bundle(), self.activation_plan()
        for external_write in (False, True):
            journal = self.action_journal('apply-pointer', planned)
            pointer, reads = self.action_inputs('apply-pointer', planned)
            apply = partial(coordinator.apply_pointer_once, **reads)
            read_for_update = pointer.read_for_update
            external = []

            def read():
                raw, etag = read_for_update()
                if not external and tx.load(journal).record['state'] == 'pointer-claimed':
                    journal.etag = '"external-etag"'
                    external.append(self.journal_snapshot(journal))
                    if external_write:
                        pointer.raw = self.target_manifest
                return raw, etag

            with self.subTest(external_write=external_write), patch.object(pointer, 'read_for_update', side_effect=read), \
                    patch.object(coordinator, 'apply_pointer_once', side_effect=apply), \
                    self.assertRaisesRegex(ValueError, 'admitted journal Current changed'):
                self.finalize('apply-pointer', bundle, journal, pointer)
            self.assertEqual(self.journal_snapshot(journal), external[0])
            self.assertEqual(pointer.writes, 0)
        self.api.create_commit.assert_not_called()

    def test_pre_cutover_pointer_lost_response_can_be_reconciled_without_replay(self):
        bundle, journal, pointer = self.bundle(), self.ready_for_pointer(), PointerMemory(self.pointer)
        self.hub.revision = NEW_REV
        pointer.lost = True
        live = self.pointer_args()
        evidence_reads = {key: live[key] for key in ('observe_activation', 'observe_consumer')}
        with patch.object(coordinator, 'apply_pointer_once',
                          side_effect=partial(coordinator.apply_pointer_once, **evidence_reads)), \
                patch.object(coordinator, 'observe_pointer',
                             side_effect=partial(coordinator.observe_pointer, **evidence_reads)), \
                patch.object(coordinator, 'finish', side_effect=partial(coordinator.finish, **evidence_reads)):
            applied = self.finalize('apply-pointer', bundle, journal, pointer)
            self.assertEqual(applied['result']['status'], 'written-response-unknown')
            self.assertEqual(applied['state'], 'pointer-claimed')
            observed = self.finalize('observe-pointer', bundle, journal, pointer)
            self.assertEqual(observed['state'], 'pointer-verified')
            self.assertEqual(self.finalize('finish', bundle, journal, pointer)['state'], 'complete')
        self.assertEqual(pointer.writes, 1)
        self.api.create_commit.assert_not_called()

    def test_rollback_commit_rechecks_after_claim(self):
        bundle, journal, pointer = self.bundle(), self.ready_for_pointer(), PointerMemory(self.pointer)
        self.hub.revision = NEW_REV
        tx.advance(journal, tx.load(journal), 'rollback-intent')
        put_head = journal.put_head

        def write_head(raw, etag):
            put_head(raw, etag)
            if tx.load(journal).record['state'] == 'rollback-claimed':
                self.hub.cutover()

        def get(url, limit):
            if url.endswith('/data/ocr-release.json'):
                raise urllib.error.HTTPError(url, 404, 'fixture OCR absent', {}, None)
            return (self.candidate_get if f'/resolve/{NEW_REV}/' in url else self.get)(url, limit)

        with patch.object(journal, 'put_head', side_effect=write_head), \
                patch.object(subject.rollback, 'apply_once', side_effect=partial(subject.rollback.apply_once,
                                                                                get=get, child_of=lambda *_: True)), \
                self.assertRaisesRegex(RuntimeError, 'raw activation path exists'):
            self.finalize('rollback-apply', bundle, journal, pointer)
        self.assertEqual(tx.load(journal).record['state'], 'rollback-claimed')
        self.api.create_commit.assert_not_called(); self.assertEqual(pointer.writes, 0)


if __name__ == '__main__':
    unittest.main()
