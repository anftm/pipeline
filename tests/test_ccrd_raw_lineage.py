"""Raw CW:0 lineage proofs using exact synthetic bytes and read-only fakes."""
from dataclasses import replace
import json
import unittest
from unittest.mock import Mock, patch

from scripts import ccrd_activation_inspection as activation
from scripts import ccrd_raw_binding as binding
from scripts import ccrd_raw_bootstrap as bootstrap
from scripts import ccrd_raw_lineage as lineage
from scripts import ccrd_raw_release as release
from scripts import ccrd_transaction as journal
from tests import ccrd_raw_intent_fixtures as intents
from tests import test_ccrd_raw_binding as bindings
from tests import test_ccrd_transaction as legacy

canonical, digest, ETAG = intents.canonical, intents.digest, intents.ETAG
PUBLISHED_ETAG = '"published"'


class Live:
    def __init__(self, stage, *, pointer_etag=ETAG):
        obs = stage.observed
        self.revision = obs.parent_space_revision
        self.state = (self.revision, 'RUNNING', self.revision)
        self.files = {activation.ACTIVATION: obs.parent_index_activation, bootstrap.RAW_PATH: obs.parent_raw_activation}
        self.manifest_key = json.loads(obs.parent_index_activation)['path']
        self.pin_key = binding.decode(stage.binding_raw)['parent_pin']['path']
        self.objects = {self.manifest_key: obs.parent_index_manifest, self.pin_key: obs.parent_pin}
        self.pointer = (obs.parent_index_manifest, pointer_etag)
        self.reads = lineage.Reads(lambda: self.state, self.space_file, lambda: self.pointer, self.immutable)

    def space_file(self, revision, path, limit):
        assert revision == self.revision and len(self.files[path]) <= limit
        return self.files[path]

    def immutable(self, path, limit):
        raw = self.objects.get(path)
        assert raw is None or len(raw) <= limit
        return raw


class LegacyReads:
    """Expose no write methods even though the test fixture uses a memory journal."""

    def __init__(self, store):
        self.read_head = store.read_head
        self.read_record = store.read_record
        self.read_intent = store.read_intent
        self.read_evidence = store.read_evidence


def legacy_head(state, *, historical=False):
    store = legacy.MemoryStore()
    head = journal.begin(store, **intents.record_identity(legacy.INTENT), durable_intent=legacy.INTENT, transaction=legacy.T)
    if historical:
        record = {k: v for k, v in head.record.items() if k not in {'write_claim', 'previous_transaction'}}
        head = intents.checkpoint({**record, 'version': 1})
        store.records[journal._record_key(legacy.T, head.head['record'])] = head.record_raw
        store.head, store.etag = head.head_raw, head.etag
    head = journal.advance(store, head, 'space-intent')
    if state == 'space-claimed':
        return store, journal.claim_write(store, head, operation='space')
    if state == 'rolled-back':
        head = journal.advance(store, head, 'rollback-intent')
        return store, journal.advance(store, head, 'rolled-back', space_revision=legacy.R,
                                      evidence=legacy.rollback_evidence())
    head = journal.advance(store, head, 'space-verified', space_revision=legacy.CHILD, evidence=legacy.evidence())
    for step in ('pointer-intent', 'pointer-verified', 'complete'):
        head = journal.advance(store, head, step)
        if step == state:
            break
    return store, head


def proposed(stage, *, transaction, previous=None, pointer_etag=ETAG, bootstrap_receipt_sha256=None):
    intent = intents.raw_intent(json.loads(stage.binding_raw), stage.approved_description, stage.observed,
                                pointer_etag=pointer_etag, bootstrap_receipt_sha256=bootstrap_receipt_sha256)
    return intents.prepared(intent, transaction=transaction, previous=previous), intent


class RawLineageTests(unittest.TestCase):
    def setUp(self):
        self.seed = bindings.BindingTests()
        self.addCleanup(self.seed.doCleanups)
        self.seed.setUp()
        s = self.seed
        self.stage = self.make_stage(s.value, s.approved, s.observed)
        self.live = Live(self.stage)
        self.prepared = bootstrap.prepare(
            index_activation=s.parent_index, index_manifest=s.parent_manifest, raw_activation=s.parent_raw,
            archive=s.raw_objects['archive'], manifest=s.raw_objects['manifest'], base_metadata=s.raw_objects['base_metadata'],
            trusted_index_activation_sha256=digest(s.parent_index), trusted_index_manifest_sha256=digest(s.parent_manifest),
            approved_bootstrap_activation_sha256=digest(s.parent_raw), **s.anchor)
        self.plan = bootstrap.make_plan(self.prepared, parent_revision='9' * 40, revision=self.live.revision,
                                        tree='8' * 40, files=42, pointer_etag=ETAG)
        self.receipt = canonical({**json.loads(self.plan), 'kind': bootstrap.RECEIPT_KIND, 'plan_sha256': digest(self.plan)})
        self.empty_journal = legacy.MemoryStore()

    def make_stage(self, value, description, observation):
        raw = canonical(value)
        return lineage.Stage(raw, digest(raw), description, digest(description), observed=observation, **self.seed.anchor)

    def first(self, stage=None, **overrides):
        return lineage.verify_first(stage or self.stage, **{
            'reads': self.live.reads, 'prepared': self.prepared, 'plan_raw': self.plan,
            'approved_plan_sha256': digest(self.plan), 'receipt_raw': self.receipt,
            'approved_receipt_sha256': digest(self.receipt), 'journal_store': LegacyReads(self.empty_journal), **overrides})

    def successor(self, complete=True, *, pointer_etag=PUBLISHED_ETAG):
        record, intent = proposed(self.stage, transaction=legacy.T, pointer_etag=self.live.pointer[1],
                                  bootstrap_receipt_sha256=digest(self.receipt))
        # The injected reader/trust source authenticates history and evidence;
        # these fixtures model that boundary, not a raw journal auditor.
        current = intents.terminal(record, space_revision='b' * 40, rollback_revision=None if complete else 'c' * 40,
                                   pointer_etag=pointer_etag)
        return current, intent, self.make_stage(*intents.terminal_step(self.seed, current))

    def following(self, stage, current, prior_intent, **overrides):
        live = Live(stage, pointer_etag=current.record.get('pointer_etag', ETAG))
        record, intent = proposed(stage, transaction=intents.NEXT, previous=current, pointer_etag=live.pointer[1])
        return lineage.verify_next(stage, **{'reads': live.reads, 'checkpoint': current, 'prior_intent': prior_intent,
                                             'next_record': canonical(record), 'next_intent': intent,
                                             'read_current': lambda: current, **overrides})

    def test_first_binds_receipt_live_dual_activation_manifest_pin_and_absent_journal(self):
        with patch.object(binding, 'verify', wraps=binding.verify) as verify:
            proof = self.first()
        verify.assert_called_once()
        self.assertEqual(proof.pin_path, json.loads(self.receipt)['pin']['path'])
        self.assertEqual(proof.space_revision, json.loads(self.receipt)['revision'])
        self.assertEqual(proof.binding_sha256, self.stage.approved_binding_sha256)
        self.assertEqual((proof.pointer_etag, proof.journal_head_raw, proof.journal_etag), (ETAG, None, None))
        self.assertEqual(proof.child.release_sha256, self.seed.value['child_raw_activation_sha256'])
        self.assertEqual(self.empty_journal.writes, 0)

    def test_legacy_intent_terminal_is_journal_neutral_and_not_a_raw_checkpoint(self):
        for state, historical in (('complete', False), ('rolled-back', True)):
            with self.subTest(state=state, historical=historical):
                store, current = legacy_head(state, historical=historical)
                writes = store.writes
                proof = self.first(journal_store=LegacyReads(store), legacy_terminal=current)
                self.assertEqual((proof.journal_head_raw, proof.journal_etag), (current.head_raw, current.etag))
                for field in ('space_revision', 'rollback_revision', 'parent_space_revision'):
                    self.assertNotEqual(proof.space_revision, current.record[field])
                self.assertEqual(store.writes, writes)
                message = 'claim-aware record' if historical else 'durable intent schema'
                with self.assertRaisesRegex(ValueError, message):
                    self.following(self.stage, current, legacy.INTENT)

    def test_first_cannot_rebootstrap_over_a_raw_terminal(self):
        current, intent, _ = self.successor(False)
        store = self.empty_journal
        store.head, store.etag = current.head_raw, current.etag
        store.records[journal._record_key(legacy.T, current.head['record'])] = current.record_raw
        store.intents[journal._intent_key(legacy.T, digest(intent))] = intent
        with self.assertRaisesRegex(ValueError, 'durable intent schema'):
            self.first(legacy_terminal=current)

    def test_legacy_terminal_must_be_trusted_exact_and_complete(self):
        store, current = legacy_head('complete')
        reads = LegacyReads(store)
        for expected in (None, replace(current, etag='"other"'), replace(current, record_raw=b'foreign record')):
            with self.subTest(expected=type(expected)), self.assertRaisesRegex(ValueError, 'trusted checkpoint'):
                self.first(journal_store=reads, legacy_terminal=expected)
        evidence = store.evidence.copy()
        store.evidence.clear()
        with self.assertRaisesRegex(ValueError, 'evidence is missing'):
            self.first(journal_store=reads, legacy_terminal=current)
        store.evidence.update(evidence)
        del store.records[next(iter(store.records))]
        with self.assertRaisesRegex(ValueError, 'history is missing'):
            self.first(journal_store=reads, legacy_terminal=current)
        for state in ('space-claimed', 'pointer-verified'):
            incomplete, head = legacy_head(state)
            with self.subTest(state=state), self.assertRaisesRegex(ValueError, 'not terminal or still has a write claim'):
                self.first(journal_store=LegacyReads(incomplete), legacy_terminal=head)

    def test_absent_journal_cannot_be_unreadable_or_appear_midproof(self):
        reads = LegacyReads(self.empty_journal)
        reads.read_head = Mock(return_value=(None, '"not-absent"'))
        with self.assertRaisesRegex(ValueError, 'missing CCRD head has an ETag'):
            self.first(journal_store=reads)
        reads.read_head = Mock(side_effect=TimeoutError)
        with self.assertRaises(TimeoutError):
            self.first(journal_store=reads)
        store, _ = legacy_head('complete')
        reads = LegacyReads(store)
        reads.read_head = Mock(side_effect=[(None, None), store.read_head()])
        with self.assertRaisesRegex(ValueError, 'trusted checkpoint'):
            self.first(journal_store=reads)

    def test_bootstrap_receipt_and_plan_are_separate_approvals(self):
        for field in ('approved_receipt_sha256', 'approved_plan_sha256'):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, 'approval|approved plan'):
                self.first(**{field: '0' * 64})
        changed = canonical({**json.loads(self.receipt), 'revision': '4' * 40})
        with self.assertRaisesRegex(ValueError, 'receipt differs'):
            self.first(receipt_raw=changed, approved_receipt_sha256=digest(changed))
        for field, message in (('approved_binding_sha256', 'raw binding'),
                               ('approved_description_sha256', 'candidate description')):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, message):
                self.first(replace(self.stage, **{field: '0' * 64}))

    def test_first_rejects_a_v1_successor_pin_even_in_an_approved_receipt(self):
        current, before, stage = self.successor()
        self.following(stage, current, before)  # v1 pin is valid as a subsequent parent
        obs = stage.observed
        prepared = bootstrap.prepare(
            index_activation=obs.parent_index_activation, index_manifest=obs.parent_index_manifest,
            raw_activation=obs.parent_raw_activation, archive=obs.base_archive, manifest=obs.base_manifest,
            base_metadata=obs.base_metadata, overlay=obs.parent_overlay, **self.seed.anchor,
            trusted_index_activation_sha256=digest(obs.parent_index_activation),
            trusted_index_manifest_sha256=digest(obs.parent_index_manifest),
            approved_bootstrap_activation_sha256=digest(obs.parent_raw_activation))
        live = Live(stage)
        wrong = replace(prepared, pin_path=live.pin_key, pin_bytes=obs.parent_pin)
        plan = bootstrap.make_plan(wrong, parent_revision=self.live.revision, revision=live.revision,
                                   tree='8' * 40, files=42, pointer_etag=ETAG)
        receipt = canonical({**json.loads(plan), 'kind': bootstrap.RECEIPT_KIND, 'plan_sha256': digest(plan)})
        with self.assertRaisesRegex(ValueError, 'requires a v2 bootstrap pin'):
            self.first(stage, reads=live.reads, prepared=wrong, plan_raw=plan, approved_plan_sha256=digest(plan),
                       receipt_raw=receipt, approved_receipt_sha256=digest(receipt))

    def test_reapproved_same_index_bootstrap_parent_cannot_replace_receipt_pin(self):
        s = self.seed
        explicit = release.make_release(index_activation=s.parent_index, index_manifest=s.parent_manifest,
                                        overlay=s.base, **s.raw_objects)
        candidate = self.make_stage(*s.step(s.parent_manifest, explicit, s.bootstrap_pin(explicit),
                                            s.base, s.new, self.live.revision, s.base))
        self.assertEqual(candidate.observed.parent_index_manifest, self.stage.observed.parent_index_manifest)
        with self.assertRaisesRegex(ValueError, 'approved bootstrap receipt'):
            self.first(candidate, reads=Live(candidate).reads)
        # Leave revision and raw activation unchanged; the exact ref alone
        # must still match the independently approved receipt before any reads.
        value = {**s.value, 'parent_pin': bindings.pin_ref(b'substitute pin')}
        with self.assertRaisesRegex(ValueError, 'approved bootstrap receipt'):
            self.first(self.make_stage(value, s.approved, s.observed))

    def test_foreign_space_head_and_each_activation_reject_even_if_pointer_matches(self):
        for state in (('9' * 40, 'RUNNING', self.live.revision), (self.live.revision, 'RUNNING', '9' * 40),
                      (self.live.revision, 'RUNNING_BUILDING', self.live.revision)):
            with self.subTest(state=state), self.assertRaisesRegex(ValueError, 'live Space HEAD or runtime'):
                self.first(reads=replace(self.live.reads, space_state=lambda: state))
        for path in (activation.ACTIVATION, bootstrap.RAW_PATH):
            with self.subTest(path=path):
                original = self.live.files[path]
                self.live.files[path] += b' '
                with self.assertRaisesRegex(ValueError, 'Space (index|raw) activation'):
                    self.first()
                self.live.files[path] = original
        state = Mock(side_effect=[self.live.state, ('9' * 40, 'RUNNING', self.live.revision)])
        with self.assertRaisesRegex(ValueError, 'live Space HEAD or runtime'):
            self.first(reads=replace(self.live.reads, space_state=state))

    def test_first_pointer_requires_approved_strong_etag_and_exact_manifest_bytes(self):
        raw = self.prepared.index_manifest
        for pair, message in (((raw, '"replaced"'), 'pointer ETag'), ((raw, 'W/"weak"'), 'strong S3 ETag'),
                              ((raw + b' ', ETAG), 'current.json pointer')):
            with self.subTest(pair=message), self.assertRaisesRegex(ValueError, message):
                self.first(reads=replace(self.live.reads, pointer=lambda: pair))
        for key, message in ((self.live.manifest_key, 'immutable manifest'), (self.live.pin_key, 'retained pin')):
            with self.subTest(key=message):
                original = self.live.objects.pop(key)
                with self.assertRaisesRegex(ValueError, message):
                    self.first()
                self.live.objects[key] = original

    def test_next_proves_the_completed_child_or_restored_parent_at_its_new_revision(self):
        for complete in (True, False):
            with self.subTest(complete=complete):
                current, before, stage = self.successor(complete)
                proof = self.following(stage, current, before)
                prior = self.stage.observed
                self.assertEqual(proof.parent.release_sha256,
                                 digest(prior.child_raw_activation if complete else prior.parent_raw_activation))
                self.assertEqual(proof.pin_path, bindings.pin_ref(prior.child_pin if complete else prior.parent_pin)['path'])
                self.assertEqual(proof.space_revision, current.record['space_revision' if complete else 'rollback_revision'])
                self.assertEqual(proof.pointer_etag, PUBLISHED_ETAG if complete else ETAG)
                self.assertEqual((proof.journal_head_raw, proof.journal_etag), (current.head_raw, current.etag))

    def test_next_does_not_accept_a_different_valid_pin_for_the_same_terminal_index(self):
        current, before, stage = self.successor()
        alt = bindings.alternate_pin(stage.observed.parent_pin)
        changed = {**json.loads(stage.binding_raw), 'parent_pin': bindings.pin_ref(alt)}
        swap = self.make_stage(changed, stage.approved_description, replace(stage.observed, parent_pin=alt))
        # A whole self-consistent and reapproved binding is not a lineage anchor.
        binding.verify(swap.binding_raw, approved_binding_sha256=swap.approved_binding_sha256,
                       approved_description=swap.approved_description, approved_description_sha256=swap.approved_description_sha256,
                       observed=swap.observed, **self.seed.anchor)
        with self.assertRaisesRegex(ValueError, 'exact terminal parent'):
            self.following(swap, current, before)

    def test_next_needs_exact_authenticated_head_record_and_etag_both_times(self):
        current, before, stage = self.successor()
        for returned in (None, replace(current, etag='"changed"'), replace(current, head_raw=b'foreign HEAD'),
                         replace(current, record_raw=b'foreign record')):
            with self.subTest(returned=type(returned)), self.assertRaisesRegex(ValueError, 'trusted checkpoint'):
                self.following(stage, current, before, read_current=Mock(side_effect=[current, returned]))
        altered = canonical({**json.loads(before), 'parent_pointer_etag': '"other"'})
        with self.assertRaisesRegex(ValueError, 'exact journal identity'):
            self.following(stage, current, altered)

    def test_next_rejects_unfinished_or_missing_terminal_evidence(self):
        current, before, stage = self.successor()
        record = {key: value for key, value in current.record.items() if key != 'pointer_etag'}
        claimed = intents.checkpoint({**record, 'state': 'pointer-claimed', 'sequence': 5,
                                      'write_claim': {'operation': 'pointer', 'id': '4' * 32}})
        with self.assertRaisesRegex(ValueError, 'terminal parent'):
            self.following(stage, claimed, before)
        incomplete = intents.checkpoint({**current.record, 'evidence_sha256': None})
        with self.assertRaisesRegex(ValueError, 'lacks Space activation evidence'):
            self.following(stage, incomplete, before)
        current, before, stage = self.successor(False)
        incomplete = intents.checkpoint({**current.record, 'rollback_evidence_sha256': None})
        with self.assertRaisesRegex(ValueError, 'rollback evidence is missing'):
            self.following(stage, incomplete, before)
        live = Live(stage)
        old_revision = self.stage.observed.parent_space_revision
        live.state = (old_revision, 'RUNNING', old_revision)
        with self.assertRaisesRegex(ValueError, 'live Space HEAD or runtime'):
            self.following(stage, current, before, reads=live.reads)

    def test_next_requires_exact_proposed_intent_not_just_the_terminal_parent(self):
        current, before, stage = self.successor()
        _, intent = proposed(stage, transaction=intents.NEXT, previous=current, pointer_etag=PUBLISHED_ETAG)
        alt = bindings.alternate_pin(stage.observed.child_pin)
        bound = {**json.loads(stage.binding_raw), 'child_pin': bindings.pin_ref(alt)}
        altered = intents.replace_binding(intent, bound)
        record = intents.prepared(altered, transaction=intents.NEXT, previous=current)
        with self.assertRaisesRegex(ValueError, 'staged binding differs'):
            self.following(stage, current, before, next_record=canonical(record), next_intent=altered)

    def test_next_requires_the_proposed_etag_even_for_stable_terminal_pointer_bytes(self):
        etag = '"published"'
        current, before, stage = self.successor(pointer_etag=etag)
        self.assertNotEqual(etag, json.loads(before)['parent_pointer_etag'])
        self.assertEqual(self.following(stage, current, before).pointer_etag, etag)
        # Same exact pointer bytes on every read, but not the reviewed ETag.
        with self.assertRaisesRegex(ValueError, 'pointer ETag'):
            self.following(stage, current, before, reads=Live(stage).reads)

    def test_next_requires_the_exact_approved_description_digest(self):
        current, before, stage = self.successor()
        _, intent = proposed(stage, transaction=intents.NEXT, previous=current, pointer_etag=PUBLISHED_ETAG)
        value = json.loads(intent)
        alternate = json.loads(bindings.alternate_pin(stage.observed.child_pin))
        self.assertEqual(alternate['candidate_identity'], value['activation_plan']['candidate_description_sha256'])
        self.assertNotEqual(alternate['description_sha256'], value['description_sha256'])
        altered = canonical({**value, 'description_sha256': alternate['description_sha256']})
        record = intents.prepared(altered, transaction=intents.NEXT, previous=current)
        with self.assertRaisesRegex(ValueError, 'description'):
            self.following(stage, current, before, next_record=canonical(record), next_intent=altered)

    def test_pointer_etag_and_immutable_manifest_drift_stop_the_proof(self):
        current, before, stage = self.successor()
        for first, live in ((True, self.live), (False, Live(stage, pointer_etag=PUBLISHED_ETAG))):
            def verify(reads):
                return self.first(reads=reads) if first else self.following(stage, current, before, reads=reads)

            pointer = Mock(side_effect=[live.pointer, (live.pointer[0], '"drift"')])
            with self.subTest(first=first), self.assertRaisesRegex(ValueError, 'pointer ETag'):
                verify(replace(live.reads, pointer=pointer))
            for key, message in ((live.manifest_key, 'immutable manifest'), (live.pin_key, 'retained pin')):
                manifest, pin = live.objects[live.manifest_key], live.objects[live.pin_key]
                later = [manifest + b' ' if key == live.manifest_key else manifest,
                         None if key == live.pin_key else pin]
                immutable = Mock(side_effect=[manifest, pin, *later])
                with self.subTest(first=first, key=message), self.assertRaisesRegex(ValueError, message):
                    verify(replace(live.reads, immutable=immutable))


if __name__ == '__main__':
    unittest.main()
