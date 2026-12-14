"""Raw journal writes and reopen/reconciliation against an isolated object store.

The SQLite-backed fixture models durable individual object creates and head CAS,
not S3/Hub behavior or an independent writer/GC fence. No synthetic terminal
record is installed: all linked records are written by the journal primitives.
"""
from contextlib import closing
from dataclasses import replace
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from scripts import ccrd_lifecycle as lifecycle
from scripts import ccrd_transaction as tx
from tests import ccrd_raw_intent_fixtures as fixtures
from tests import test_ccrd_raw_binding as bindings
from tests import test_ccrd_raw_transaction_intent as schemas

canonical, digest = lifecycle.canonical, lifecycle.digest
FIRST, SECOND, THIRD = '1' * 32, '2' * 32, '3' * 32
CHILD, RESTORED = 'e' * 40, 'c' * 40
BOOTSTRAP = 'a' * 64  # A test receipt digest, not a live approval.
PUBLISHED = '"published"'


class RestartStore:
    """A new handle has no in-memory journal state; every object is on disk."""
    def __init__(self, path):
        self.path = path
        self.events = []
        self.fault = None
        with closing(sqlite3.connect(path)) as db, db:
            db.execute('CREATE TABLE IF NOT EXISTS objects (key TEXT PRIMARY KEY, raw BLOB NOT NULL, '
                       'revision INTEGER NOT NULL)')

    def get(self, key):
        self.events.append(('read', key))
        with closing(sqlite3.connect(self.path)) as db:
            row = db.execute('SELECT raw, revision FROM objects WHERE key = ?', (key,)).fetchone()
        return (None, None) if row is None else (row[0], f'"{row[1]}"')

    def put(self, key, raw, *, label, expected_etag=None):
        self.events.append(('put', key))
        if self.fault == (label, 'before'):
            raise TimeoutError('fixture response lost before ' + label)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT revision FROM objects WHERE key = ?', (key,)).fetchone()
            actual = None if row is None else f'"{row[0]}"'
            if actual != expected_etag:
                raise ValueError('fixture conditional write disagrees with current ETag')
            if row is None:
                db.execute('INSERT INTO objects VALUES (?, ?, 1)', (key, raw))
            else:
                db.execute('UPDATE objects SET raw = ?, revision = revision + 1 WHERE key = ?', (raw, key))
        if self.fault == (label, 'after'):
            raise TimeoutError('fixture response lost after ' + label)
        if self.fault == (label, 'ambiguous'):
            return False  # Even this falsy non-None return is not an acknowledgement.

    def read_head(self): return self.get(tx.HEAD)
    def put_head(self, raw, expected_etag): return self.put(tx.HEAD, raw, label='head', expected_etag=expected_etag)
    def read_record(self, key): return self.get(key)[0]
    def read_intent(self, key): return self.get(key)[0]
    def read_evidence(self, key): return self.get(key)[0]
    def put_record(self, key, raw): return self.put(key, raw, label='record')
    def put_intent(self, key, raw): return self.put(key, raw, label='intent')
    def put_evidence(self, key, raw): return self.put(key, raw, label='evidence')

    def remove(self, key):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute('DELETE FROM objects WHERE key = ?', (key,))

    @property
    def writes(self):
        return [key for event, key in self.events if event == 'put']


def raw_evidence(intent, revision, *, rollback=False, candidate_revision=None):
    """Mock observations with exact identities; live observers are tested separately."""
    value = json.loads(intent)
    side = tx.raw_side(value, 'parent' if rollback else 'child')
    plan = value['activation_plan']
    activation = {'kind': 'ccrd-space-activation-observation', 'revision': revision,
                  'generation': side['generation'], 'manifest_sha256': side['index_manifest_sha256'],
                  'activation_sha256': side['index_activation_sha256'], 'runtime_observed_twice': True}
    consumer = {key: item for key, item in side.items() if key != 'index_activation_sha256'}
    consumer.update(kind='ccrd-raw-consumer-observation', source='space-activation',
                    status_observed_twice=True, cw0_bytes_verified=True, ocr_generation=None, ocr_aliases=[],
                    loaded_sources=['CCRD', 'CW', 'PLA', 'RMRB'], base_sources=['CCRD', 'CW', 'PLA', 'RMRB'])
    recovery = {'revision': revision, 'parent_revision': plan['parent_revision'],
                'plan_sha256': plan['plan_sha256'], 'files_verified': 7}
    if rollback:
        recovery.update(kind='ccrd-raw-restore-observation', status='restored-child' if candidate_revision else 'parent',
                        candidate_revision=candidate_revision, version=1)
        result = {'kind': 'ccrd-rollback-evidence', 'parent_sha256': plan['parent_pointer_sha256'],
                  'candidate_generation': plan['candidate_generation'], 'pointer_etag': value['parent_pointer_etag'],
                  'consumer_parent_verified': True, 'activation_parent_verified': True, 'pointer_parent_verified': True}
    else:
        recovery.update(kind='ccrd-space-recovery-observation', status='candidate', version=2)
        result = {'kind': 'ccrd-activation-evidence', 'generation': side['generation'],
                  'manifest_sha256': side['index_manifest_sha256'], 'consumer_verified': True, 'activation_verified': True}
    return canonical({**result, 'revision': revision, 'space_plan_sha256': plan['plan_sha256'],
                      'activation': activation, 'consumer': consumer, 'recovery': recovery})


class RawJournalRestartTests(unittest.TestCase):
    def setUp(self):
        self.seed = bindings.BindingTests()
        self.addCleanup(self.seed.doCleanups)
        self.seed.setUp()
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.store = RestartStore(self.root / 'journal.sqlite3')
        self.intent = fixtures.raw_intent(self.seed.value, self.seed.approved, self.seed.observed,
                                          bootstrap_receipt_sha256=BOOTSTRAP)
        self.guards = []

    def guard(self):
        self.guards.append(len(self.store.writes))
        self.store.events.append(('guard', None))

    def reopen(self):
        self.store = RestartStore(self.store.path)
        return tx.load_raw(self.store)

    def begin(self, *, previous=None, intent=None, transaction=FIRST, guard=None):
        intent = self.intent if intent is None else intent
        draft = tx.raw_draft(intent, transaction=transaction, previous=previous)
        return tx.begin_raw(self.store, previous=previous, proposed_record=draft, intent=intent,
                            before_write=self.guard if guard is None else guard)

    def advance(self, current, state, **kwargs):
        return tx.advance_raw(self.store, current, state, before_write=self.guard, **kwargs)

    def claim(self, current, operation):
        return tx.claim_raw_write(self.store, current, operation=operation, before_write=self.guard)

    def space_claim(self):
        return self.claim(self.advance(self.begin(), 'space-intent'), 'space')

    def space_verified(self):
        current = self.space_claim()
        return self.advance(current, 'space-verified', space_revision=CHILD,
                            evidence=raw_evidence(self.intent, CHILD))

    def complete(self):
        current = self.advance(self.space_verified(), 'pointer-intent')
        claim = self.claim(current, 'pointer')
        tx.check_raw_write_claim(self.store, claim, operation='pointer')
        self.assertEqual(self.reopen(), claim)
        with self.assertRaisesRegex(ValueError, 'unavailable or already claimed'):
            self.claim(claim, 'pointer')
        self.assertFalse(self.store.writes)
        verified = self.advance(claim, 'pointer-verified', pointer_etag=PUBLISHED)
        return self.advance(verified, 'complete')

    def rolled_back(self, *, restore):
        if restore:
            current = self.space_verified()
            # A pointer intent alone is not a pointer claim.
            current = self.advance(current, 'pointer-intent')
        else:
            current = self.advance(self.begin(), 'space-intent')
        intent = self.advance(current, 'rollback-intent')
        revision = RESTORED if restore else self.seed.observed.parent_space_revision
        if restore:
            intent = self.claim(intent, 'rollback')
            tx.check_raw_write_claim(self.store, intent, operation='rollback')
        return self.advance(intent, 'rolled-back', space_revision=revision,
                            evidence=raw_evidence(self.intent, revision, rollback=True,
                                                  candidate_revision=CHILD if restore else None))

    def next_intent(self, terminal):
        bound, description, observed = fixtures.terminal_step(self.seed, terminal)
        return fixtures.raw_intent(bound, description, observed, bootstrap_receipt_sha256=None,
                                  pointer_etag=PUBLISHED if terminal.record['state'] == 'complete' else fixtures.ETAG)

    def test_complete_history_is_persisted_and_reopens_without_writes(self):
        self.assertIsNone(self.reopen())
        terminal = self.complete()
        self.assertEqual(terminal.record['pointer_etag'], PUBLISHED)
        self.assertEqual(self.reopen(), terminal)
        self.assertEqual(tx.audit_raw(self.store, terminal), 8)
        self.assertFalse(self.store.writes)
        for reader in (tx.load, lambda s: tx.audit(s, terminal)):
            with self.assertRaises(ValueError): reader(self.store)
        with self.assertRaises(ValueError): tx.advance(self.store, terminal, 'rollback-intent')
        self.assertFalse(self.store.writes)
        next_intent = self.next_intent(terminal)
        c = self.begin(previous=terminal, intent=next_intent, transaction=SECOND)
        self.assertEqual(c.record['previous_transaction'], {key: terminal.head[key] for key in ('transaction', 'record', 'sequence')})
        self.assertEqual(self.reopen(), c)
        self.assertEqual(tx.audit_raw(self.store, c), 9)

    def test_first_raw_link_can_follow_a_written_v1_intent_terminal(self):
        raw = schemas.index_only(self.intent)
        predecessor = tx.begin(self.store, durable_intent=raw, transaction=THIRD, **fixtures.record_identity(raw))
        predecessor = tx.advance(self.store, predecessor, 'space-intent')
        predecessor = tx.advance(self.store, predecessor, 'rollback-intent')
        plan = json.loads(raw)['activation_plan']
        revision = plan['parent_revision']
        evidence = canonical({'kind': 'ccrd-rollback-evidence', 'revision': revision,
                              'parent_sha256': plan['parent_pointer_sha256'], 'candidate_generation': plan['candidate_generation'],
                              'space_plan_sha256': plan['plan_sha256'], 'consumer_parent_verified': True,
                              'activation_parent_verified': True, 'pointer_parent_verified': True})
        predecessor = tx.advance(self.store, predecessor, 'rolled-back', space_revision=revision, evidence=evidence)
        self.store = RestartStore(self.store.path)
        self.assertEqual(tx.load(self.store), predecessor)
        self.assertEqual(tx.audit(self.store, predecessor), 4)
        current = self.begin(previous=predecessor)
        self.assertEqual(self.reopen(), current)
        self.assertEqual(tx.audit_raw(self.store, current), 5)
        with self.assertRaises(ValueError): tx.load(self.store)

    def test_both_pre_pointer_restore_cases_link_from_the_written_raw_terminal(self):
        for restore in (False, True):
            with self.subTest(restore=restore):
                self.store = RestartStore(self.root / f'restore-{restore}.sqlite3')
                terminal = self.rolled_back(restore=restore)
                original_pin = self.seed.value['parent_pin']
                self.assertEqual(self.reopen(), terminal)
                count = terminal.record['sequence'] + 1
                self.assertEqual(tx.audit_raw(self.store, terminal), count)
                next_intent = self.next_intent(terminal)
                next_value = json.loads(next_intent)
                self.assertEqual(next_value['raw_binding']['parent_pin'], original_pin)
                self.assertIsNone(next_value['bootstrap_receipt_sha256'])
                self.assertEqual(next_value['raw_binding']['parent_space_revision'], terminal.record['rollback_revision'])
                with self.assertRaises(ValueError): self.begin(previous=terminal, intent=next_intent, transaction=FIRST)
                self.assertFalse(self.store.writes)
                current = self.begin(previous=terminal, intent=next_intent, transaction=SECOND)
                self.assertEqual(self.reopen(), current)
                self.assertEqual(tx.audit_raw(self.store, current), count + 1)

    def test_raw_successor_rejects_same_index_other_pin_and_pointer_etag(self):
        terminal = self.complete()
        second = self.next_intent(terminal)
        value = json.loads(second)
        other_pin = bindings.pin_ref(bindings.alternate_pin(self.seed.observed.child_pin))
        changed = fixtures.replace_binding(second, {**value['raw_binding'], 'parent_pin': other_pin})
        for bad in (changed, canonical({**value, 'parent_pointer_etag': '"not-the-completed-etag"'}),
                    canonical({**value, 'bootstrap_receipt_sha256': BOOTSTRAP})):
            with self.subTest(bad_sha=digest(bad)), self.assertRaises(ValueError):
                self.begin(previous=terminal, intent=bad, transaction=SECOND)
        self.assertEqual(self.reopen(), terminal)
        self.assertFalse(self.store.writes)

    def test_each_write_is_guarded_and_stale_current_has_no_writes(self):
        prepared = self.begin()
        self.assertEqual(self.guards, [0, 1, 2])  # intent, record, head
        for index, event in enumerate(self.store.events):
            if event[0] == 'put':
                self.assertEqual(self.store.events[index - 2][0], 'guard')
                self.assertEqual(self.store.events[index - 1], ('read', tx.HEAD))
        self.reopen()
        stale = replace(prepared, record={**prepared.record, 'space_revision': CHILD})
        for current in (stale, replace(prepared, etag='"foreign"'), replace(prepared, record_raw=b'foreign')):
            with self.assertRaisesRegex(ValueError, 'head changed'):
                self.advance(current, 'space-intent')
        with self.assertRaisesRegex(ValueError, 'guard refused'):
            tx.advance_raw(self.store, prepared, 'space-intent', before_write=lambda: False)
        self.assertFalse(self.store.writes)
        actual = self.advance(prepared, 'space-intent')
        self.store = RestartStore(self.store.path)
        with self.assertRaisesRegex(ValueError, 'head changed'):
            self.advance(prepared, 'space-intent')
        self.assertFalse(self.store.writes)
        # Same head bytes but a new ETag at the final write boundary.
        def drift():
            remote = RestartStore(self.store.path)
            remote.put_head(actual.head_raw, actual.etag)
        with self.assertRaisesRegex(ValueError, 'head/ETag changed'):
            tx.claim_raw_write(self.store, actual, operation='space', before_write=drift)
        self.assertFalse(self.store.writes)

    def test_claimed_space_pointer_and_restore_are_not_new_write_opportunities(self):
        claim = self.space_claim()
        tx.check_raw_write_claim(self.store, claim, operation='space')
        self.assertEqual(self.reopen(), claim)
        for operation in ('space', 'rollback', 'pointer'):
            with self.assertRaises(ValueError): self.claim(claim, operation)
        with self.assertRaises(ValueError): self.advance(claim, 'rollback-intent')
        with self.assertRaises(ValueError): tx.check_write_claim(self.store, claim, operation='space')
        self.assertFalse(self.store.writes)
        current = self.advance(claim, 'space-verified', evidence=raw_evidence(self.intent, CHILD), space_revision=CHILD)
        current = self.advance(current, 'rollback-intent')
        claim = self.claim(current, 'rollback')
        self.assertEqual(self.reopen(), claim)
        with self.assertRaises(ValueError): self.claim(claim, 'rollback')
        with self.assertRaises(ValueError): tx.check_raw_write_claim(self.store, claim, operation='space')
        self.assertFalse(self.store.writes)

    def test_invalid_transitions_and_evidence_do_not_create_orphan_records(self):
        current = self.advance(self.begin(), 'space-intent')
        self.reopen()
        with self.assertRaises(ValueError):
            self.advance(current, 'space-verified', space_revision=CHILD, evidence=raw_evidence(self.intent, CHILD))
        with self.assertRaises(ValueError): self.advance(current, 'space-claimed')
        self.assertFalse(self.store.writes)
        current = self.claim(current, 'space')
        self.reopen()
        evidence = json.loads(raw_evidence(self.intent, CHILD))
        for field, bad in [('recovery', {**evidence['recovery'], 'files_verified': 6}),
                           ('recovery', {**evidence['recovery'], 'plan_sha256': '0' * 64}),
                           ('consumer', {**evidence['consumer'], 'raw_activation_sha256': '0' * 64}),
                           ('activation', {**evidence['activation'], 'revision': RESTORED})]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.advance(current, 'space-verified', space_revision=CHILD, evidence=canonical({**evidence, field: bad}))
        self.assertFalse(self.store.writes)
        current = self.advance(current, 'space-verified', space_revision=CHILD, evidence=canonical(evidence))
        current = self.advance(current, 'pointer-intent')
        self.reopen()
        with self.assertRaises(ValueError): self.advance(current, 'pointer-verified', pointer_etag=PUBLISHED)
        self.assertFalse(self.store.writes)
        claimed = self.claim(current, 'pointer')
        self.reopen()
        for etag in (None, fixtures.ETAG, 'W/"updated"'):
            with self.subTest(etag=etag), self.assertRaises(ValueError):
                self.advance(claimed, 'pointer-verified', pointer_etag=etag)
        with self.assertRaises(ValueError): self.advance(claimed, 'rollback-intent')
        self.assertFalse(self.store.writes)

    def test_restore_requires_the_exact_case_revision_and_parent_etag(self):
        current = self.advance(self.space_verified(), 'rollback-intent')
        evidence = raw_evidence(self.intent, RESTORED, rollback=True, candidate_revision=CHILD)
        self.reopen()
        with self.assertRaises(ValueError):
            self.advance(current, 'rolled-back', space_revision=RESTORED, evidence=evidence)
        self.assertFalse(self.store.writes)
        current = self.claim(current, 'rollback')
        self.reopen()
        data = json.loads(evidence)
        for bad in ({**data, 'pointer_etag': PUBLISHED}, {**data, 'recovery': {**data['recovery'], 'status': 'parent'}},
                    {**data, 'recovery': {**data['recovery'], 'candidate_revision': None}}):
            with self.assertRaises(ValueError):
                self.advance(current, 'rolled-back', space_revision=RESTORED, evidence=canonical(bad))
        for revision in (CHILD, self.seed.observed.parent_space_revision):
            with self.assertRaises(ValueError):
                self.advance(current, 'rolled-back', space_revision=revision,
                             evidence=raw_evidence(self.intent, revision, rollback=True, candidate_revision=CHILD))
        self.assertFalse(self.store.writes)

    def assert_fault_stops(self, operation, *, expected_labels, previous, label, mode, next_state):
        self.store.events.clear()
        self.store.fault = (label, mode)
        if mode == 'ambiguous':
            with self.assertRaisesRegex(RuntimeError, 'PUT acknowledgement is unconfirmed'):
                operation()
        else:
            with self.assertRaisesRegex(TimeoutError, f'response lost {mode} {label}'):
                operation()
        attempted = self.store.writes
        labels = ['head' if key == tx.HEAD else key.split('/')[-2].removesuffix('s') for key in attempted]
        # records -> record, intents -> intent, evidence -> evidence.
        self.assertEqual(labels, expected_labels[:expected_labels.index(label) + 1])
        self.assertEqual(len(attempted), len(set(attempted)))
        self.assertEqual(self.store.events[self.store.events.index(('put', attempted[-1])) + 1:],
                         [('read', attempted[-1])])
        actual = self.reopen()
        if label == 'head' and mode != 'before':
            self.assertEqual(actual.record['state'], next_state)
        else:
            self.assertEqual(actual, previous)
        if actual is not None:
            tx.audit_raw(self.store, actual)
        self.assertFalse(self.store.writes)
        return actual

    def test_unknown_begin_responses_stop_even_if_exact_readback_matches(self):
        for label in ('intent', 'record', 'head'):
            for mode in ('before', 'after', 'ambiguous'):
                with self.subTest(label=label, mode=mode):
                    self.store = RestartStore(self.root / f'begin-{label}-{mode}.sqlite3')
                    self.assert_fault_stops(self.begin, expected_labels=['intent', 'record', 'head'], previous=None,
                                            label=label, mode=mode, next_state='prepared')

    def test_unknown_claim_responses_are_reconciled_only_and_never_reclaimed(self):
        for label in ('record', 'head'):
            for mode in ('before', 'after', 'ambiguous'):
                with self.subTest(label=label, mode=mode):
                    self.store = RestartStore(self.root / f'claim-{label}-{mode}.sqlite3')
                    previous = self.advance(self.begin(), 'space-intent')
                    actual = self.assert_fault_stops(lambda: self.claim(previous, 'space'), expected_labels=['record', 'head'],
                                                     previous=previous, label=label, mode=mode, next_state='space-claimed')
                    # Seeing the old head is not permission to retry an unresolved CAS.
                    if actual.record['state'] == 'space-claimed':
                        with self.assertRaises(ValueError): self.claim(actual, 'space')
                        with self.assertRaises(ValueError): self.claim(previous, 'space')
                    self.assertFalse(self.store.writes)

    def test_unknown_evidence_and_transition_responses_do_not_continue(self):
        for label in ('evidence', 'record', 'head'):
            for mode in ('before', 'after', 'ambiguous'):
                with self.subTest(label=label, mode=mode):
                    self.store = RestartStore(self.root / f'evidence-{label}-{mode}.sqlite3')
                    previous = self.space_claim()
                    raw = raw_evidence(self.intent, CHILD)
                    self.assert_fault_stops(lambda: self.advance(previous, 'space-verified', space_revision=CHILD, evidence=raw),
                                            expected_labels=['evidence', 'record', 'head'], previous=previous,
                                            label=label, mode=mode, next_state='space-verified')

    def test_unknown_head_preserves_dispatch_error_when_exact_observation_fails(self):
        previous = self.advance(self.begin(), 'space-intent')
        self.store.events.clear()
        self.store.fault = ('head', 'after')
        get = self.store.get

        def fail_exact_read(key):
            if self.store.events[-1:] == [('put', tx.HEAD)]:
                self.store.events.append(('read', key))
                raise OSError('fixture observation unavailable')
            return get(key)

        with patch.object(self.store, 'get', side_effect=fail_exact_read), \
                self.assertRaisesRegex(TimeoutError, 'response lost after head'):
            self.claim(previous, 'space')
        self.assertEqual(self.store.events[-2:], [('put', tx.HEAD), ('read', tx.HEAD)])
        self.assertEqual(len(self.store.writes), 2)
        self.assertEqual(self.reopen().record['state'], 'space-claimed')
        self.assertFalse(self.store.writes)

    def test_positive_head_ack_with_unchanged_etag_is_not_a_claim_receipt(self):
        previous = self.advance(self.begin(), 'space-intent')
        self.store.events.clear()
        read_head = self.store.read_head

        def stale_tag():
            raw, _etag = read_head()
            return raw, previous.etag

        with patch.object(self.store, 'read_head', side_effect=stale_tag), \
                self.assertRaisesRegex(RuntimeError, 'head ETag did not change after PUT'):
            self.claim(previous, 'space')
        self.assertEqual(len(self.store.writes), 2)
        self.assertEqual(self.store.writes[-1], tx.HEAD)
        actual = self.reopen()
        self.assertNotEqual(actual.etag, previous.etag)
        self.assertEqual(actual.record['state'], 'space-claimed')
        self.assertFalse(self.store.writes)

    def test_linked_history_evidence_and_parent_child_retention_survive_restart(self):
        terminal = self.complete()
        key = tx._intent_key(FIRST, terminal.record['durable_intent_sha256'])
        references = lifecycle.references(json.loads(self.store.read_intent(key)), key)
        paths = {ref['path'] for ref in references}
        expected = {ref['path'] for raw in (self.seed.parent_manifest, self.seed.observed.child_index_manifest)
                    for ref in lifecycle.references(json.loads(raw), 'current.json')}
        expected.update(self.seed.value[side + '_pin']['path'] for side in ('parent', 'child'))
        self.assertLessEqual(expected, paths)
        current = self.begin(previous=terminal, transaction=SECOND, intent=self.next_intent(terminal))
        self.assertEqual(self.reopen(), current)
        self.store.remove(tx._evidence_key(FIRST, terminal.record['evidence_sha256']))
        with self.assertRaisesRegex(ValueError, 'evidence is missing'):
            tx.audit_raw(self.store, current)
        with self.assertRaises(ValueError): self.advance(current, 'space-intent')
        self.assertFalse(self.store.writes)


if __name__ == '__main__':
    unittest.main()
