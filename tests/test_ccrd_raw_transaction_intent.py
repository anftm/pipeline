"""Offline raw intent/checkpoint checks; legacy writers stay index-only."""
from dataclasses import replace
import json
import unittest

from scripts import ccrd_lifecycle as lifecycle
from scripts import ccrd_raw_binding as binding
from scripts import ccrd_raw_release as release
from scripts import ccrd_transaction as tx
from tests import test_ccrd_raw_binding as bindings
from tests import test_ccrd_transaction as legacy
from tests.ccrd_raw_intent_fixtures import (
    ETAG, NEXT, canonical, checkpoint, digest, prepared, raw_intent, record_identity, rehash_intent,
    replace_binding, terminal, terminal_step,
)

RESTORED = 'c' * 40
PUBLISHED_ETAG = '"published"'


def index_only(raw):
    """The v1 projection retains exactly the same index manifest roots."""
    value = json.loads(raw)
    plan = value['activation_plan']
    plan['version'] = 1
    for field in (binding.FIELD, 'parent_raw_activation_hex', 'child_raw_activation_hex'):
        del plan[field]
    return rehash_intent({'version': 1, **{key: value[key] for key in
                           ('kind', 'parent_pointer_hex', 'candidate_manifest_hex', 'activation_plan')}})


class RawIntentTests(unittest.TestCase):
    def setUp(self):
        self.seed = bindings.BindingTests()
        self.addCleanup(self.seed.doCleanups)
        self.seed.setUp()
        s = self.seed
        self.raw = raw_intent(s.value, s.approved, s.observed, bootstrap_receipt_sha256=digest(b'synthetic receipt'))
        self.record = prepared(self.raw, transaction=legacy.T)

    def terminal(self, complete=True):
        # Structural checkpoint for the decoder/link tests, not an evidence audit.
        return terminal(self.record, space_revision=legacy.CHILD, rollback_revision=None if complete else RESTORED,
                        pointer_etag=PUBLISHED_ETAG)

    def successor(self, current):
        etag = current.record.get('pointer_etag', ETAG)
        raw = raw_intent(*terminal_step(self.seed, current), pointer_etag=etag, bootstrap_receipt_sha256=None)
        return prepared(raw, transaction=NEXT, previous=current), raw

    def test_new_raw_intent_is_exact_and_neither_parser_accepts_the_other_version(self):
        raw, record = self.raw, self.record
        value = json.loads(raw)
        self.assertEqual(tx.decode_raw_intent(raw, record), value)
        self.assertEqual(value['description_sha256'], digest(self.seed.approved))
        self.assertNotEqual(value['description_sha256'], value['activation_plan']['candidate_description_sha256'])
        self.assertEqual(tx.validate_raw_checkpoint(checkpoint(record), raw), value)
        with self.assertRaisesRegex(ValueError, 'strong S3 ETag'):
            tx.validate_raw_checkpoint(replace(checkpoint(record), etag='W/"weak"'), raw)
        with self.assertRaisesRegex(ValueError, 'exact journal identity'):
            tx.decode_raw_intent(raw, {**record, 'durable_intent_sha256': digest(legacy.INTENT)})
        with self.assertRaisesRegex(ValueError, 'schema'):
            tx.decode_raw_intent(legacy.INTENT, prepared(legacy.INTENT, transaction=legacy.T))
        with self.assertRaisesRegex(ValueError, 'schema'):
            tx._intent(raw, record)
        downgraded = canonical({**json.loads(index_only(raw)), 'activation_plan': value['activation_plan']})
        with self.assertRaisesRegex(ValueError, 'index-only intent cannot contain raw activation'):
            tx._intent(downgraded, prepared(downgraded, transaction=legacy.T))
        for version in (True, 3):
            altered = canonical({**value, 'version': version})
            with self.subTest(version=version), self.assertRaisesRegex(ValueError, 'schema'):
                tx.decode_raw_intent(altered, prepared(altered, transaction=legacy.T))
        bound = {**value[binding.FIELD], 'parent_space_revision': legacy.CHILD}
        altered = replace_binding(raw, bound)
        with self.assertRaisesRegex(ValueError, 'exact journal identity'):
            tx.decode_raw_intent(altered, prepared(altered, transaction=legacy.T))
        for bad_raw in (raw.rstrip(b'\n'), raw.replace(b'"version":2', b'"version":2,"version":2', 1),
                        b' ' * (tx.MAX_BYTES + 1)):
            with self.subTest(length=len(bad_raw)), self.assertRaises(ValueError):
                tx.decode_raw_intent(bad_raw, {**record, 'durable_intent_sha256': digest(bad_raw)})

    def test_raw_intent_requires_exact_binding_etag_and_digest_fields(self):
        value = json.loads(self.raw)
        for field in (binding.FIELD, 'parent_pointer_etag', 'description_sha256', 'bootstrap_receipt_sha256'):
            raw = canonical({key: val for key, val in value.items() if key != field})
            with self.subTest(missing=field), self.assertRaisesRegex(ValueError, 'schema'):
                tx.decode_raw_intent(raw, prepared(raw, transaction=legacy.T))
        for field, invalid, message in (('parent_pointer_etag', 'W/"weak"', 'strong S3 ETag'),
                                        ('description_sha256', False, 'SHA-256'),
                                        ('bootstrap_receipt_sha256', '0' * 63, 'SHA-256')):
            raw = canonical({**value, field: invalid})
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, message):
                tx.decode_raw_intent(raw, prepared(raw, transaction=legacy.T))
        raw = canonical({**value, binding.FIELD: {**value[binding.FIELD],
                         'child_pin': bindings.pin_ref(b'different exact ref')}})
        with self.assertRaisesRegex(ValueError, 'Space activation plan binding differ'):
            tx.decode_raw_intent(raw, prepared(raw, transaction=legacy.T))

    def test_both_plan_file_maps_must_match_their_manifest_identities(self):
        plan = json.loads(self.raw)['activation_plan']
        for side in ('parent', 'candidate'):
            for path in (*self.seed.planner.patch.PATHS, release.CW0):
                with self.subTest(side=side, path=path):
                    value = json.loads(self.raw)
                    altered = value['activation_plan']
                    if side == 'parent':
                        entry = altered['parent_files'][path]
                    else:
                        entry = altered['new_text'] if path == release.CW0 else altered['candidate_metadata'][path]
                    # Still a well-formed and fully populated file map. Neither
                    # a new plan digest nor a new record identifies these bytes.
                    entry.update(bindings.identity(b'different fixture contents'))
                    raw = rehash_intent(value)
                    with self.assertRaisesRegex(ValueError, 'raw plan file differs from its index manifest'):
                        tx.decode_raw_intent(raw, prepared(raw, transaction=legacy.T))
        for field, path in (('parent_files', release.CW0), ('candidate_metadata', next(iter(plan['candidate_metadata'])))):
            value = json.loads(self.raw)
            del value['activation_plan'][field][path]
            raw = rehash_intent(value)
            with self.subTest(inventory=field), self.assertRaisesRegex(ValueError, 'file inventory differs'):
                tx.decode_raw_intent(raw, prepared(raw, transaction=legacy.T))

    def test_legacy_writers_cannot_initialise_or_resume_the_raw_intent(self):
        raw = self.raw
        store = legacy.MemoryStore()
        with self.assertRaisesRegex(ValueError, 'schema'):
            tx.begin(store, **record_identity(raw), durable_intent=raw, transaction=legacy.T)
        self.assertEqual((store.head, store.intents, store.records), (None, {}, {}))
        current = checkpoint(self.record)
        store.head, store.etag = current.head_raw, current.etag
        store.intents[tx._intent_key(legacy.T, digest(raw))] = raw
        store.records[tx._record_key(legacy.T, current.head['record'])] = current.record_raw
        with self.assertRaisesRegex(ValueError, 'schema'):
            tx.load(store)
        with self.assertRaisesRegex(ValueError, 'schema'):
            tx.advance(store, current, 'space-intent')
        self.assertEqual(store.writes, 0)

    def test_retention_adds_both_exact_runtime_pin_refs_without_replacing_legacy_roots(self):
        raw = self.raw
        old = index_only(raw)
        old_key = tx._intent_key(legacy.T, digest(old))
        old_refs = lifecycle.references(json.loads(old), old_key)
        value = json.loads(raw)[binding.FIELD]
        key = tx._intent_key(legacy.T, digest(raw))
        refs = lifecycle.references(json.loads(raw), key)
        pins = [{'bucket': lifecycle.BUCKET, **value[field], 'role': 'runtime'} for field in ('parent_pin', 'child_pin')]
        self.assertEqual(refs, [*old_refs, *pins])
        with self.assertRaisesRegex(ValueError, 'content address'):
            lifecycle.references(json.loads(raw), old_key)
        for child in ({**value['child_pin'], 'bytes': True}, value['parent_pin'],
                      {**value['child_pin'], 'role': 'review'}, {**value['child_pin'], 'path': 'current.json'}):
            with self.subTest(child=child):
                # Retention has no separate record. Keep the exact intent
                # envelope and content address, and invalidate only the pin.
                bad = replace_binding(raw, {**value, 'child_pin': child})
                with self.assertRaisesRegex(ValueError, 'retention roots') as error:
                    lifecycle.references(json.loads(bad), tx._intent_key(legacy.T, digest(bad)))
                self.assertRegex(str(error.exception.__cause__), 'immutable pin reference|distinct successor')
        # A declared pin that is not listed remains a missing graph edge;
        # schema validation alone does not prove presence or approval.
        from scripts import reader_gc_graph as graph
        from tests.test_reader_gc_graph import MemoryStore as GraphStore
        walker = graph.ReferenceGraph(GraphStore())
        walker.set_inventory(lifecycle.BUCKET, {key})
        walker.walk(json.loads(raw), lifecycle.BUCKET, key)
        for ref in pins:
            qualified = (ref['bucket'], ref['path'])
            self.assertEqual(walker.expected_resources[qualified], ref)
            self.assertIn(qualified, walker.deferred)

    def test_exact_complete_and_rollback_checkpoint_are_distinct(self):
        before = self.raw
        for complete in (True, False):
            with self.subTest(complete=complete):
                current = self.terminal(complete)
                record, raw = self.successor(current)
                self.assertEqual(tx.validate_raw_successor(current, before, canonical(record), raw), json.loads(raw))
                wrong_side = 'parent' if complete else 'child'
                old = json.loads(before)[binding.FIELD]
                bound = json.loads(raw)[binding.FIELD]
                for pin in (old[f'{wrong_side}_pin'], bindings.pin_ref(b'same-index substituted pin')):
                    altered = replace_binding(raw, {**bound, 'parent_pin': pin})
                    changed = prepared(altered, transaction=NEXT, previous=current)
                    with self.assertRaisesRegex(ValueError, 'exact terminal parent'):
                        tx.validate_raw_successor(current, before, canonical(changed), altered)
                # Substitute raw activation bytes without changing the index
                # pairing. A new archive ref preserves the activation schema.
                value = json.loads(raw)
                plan = value['activation_plan']
                different = json.loads(bytes.fromhex(plan['parent_raw_activation_hex']))
                different['archive'] = bindings.pinned.raw_ref(b'different base archive', 'archives', 'zip')
                other = canonical(different)
                plan['parent_raw_activation_hex'] = other.hex()
                value[binding.FIELD] = plan[binding.FIELD] = {**bound, 'parent_raw_activation_sha256': digest(other)}
                altered = rehash_intent(value)
                changed = prepared(altered, transaction=NEXT, previous=current)
                with self.assertRaisesRegex(ValueError, 'exact terminal parent'):
                    tx.validate_raw_successor(current, before, canonical(changed), altered)
                alternate = checkpoint({**current.record,
                                        ('space_revision' if complete else 'rollback_revision'): '9' * 40})
                # Relink the record to the alternate head, but do not change
                # the proposed Space revision; it came from the observation.
                changed = prepared(raw, transaction=NEXT, previous=alternate)
                with self.assertRaisesRegex(ValueError, 'exact terminal parent'):
                    tx.validate_raw_successor(alternate, before, canonical(changed), raw)

    def test_successor_cannot_reuse_receipt_or_change_terminal_pointer_etag(self):
        for complete, field, value in ((True, 'bootstrap_receipt_sha256', digest(b'second receipt')),
                                       (True, 'parent_pointer_etag', ETAG),
                                       (False, 'parent_pointer_etag', PUBLISHED_ETAG)):
            with self.subTest(complete=complete, field=field):
                current = self.terminal(complete)
                _, raw = self.successor(current)
                altered = canonical({**json.loads(raw), field: value})
                record = prepared(altered, transaction=NEXT, previous=current)
                self.assertEqual(tx.decode_raw_intent(altered, record), json.loads(altered))
                with self.assertRaisesRegex(ValueError, 'exact terminal parent'):
                    tx.validate_raw_successor(current, self.raw, canonical(record), altered)

    def test_checkpoint_and_predecessor_bytes_are_not_substitutable(self):
        current, before = self.terminal(), self.raw
        record, raw = self.successor(current)
        reference = record['previous_transaction']
        for field, value in [('record', '0' * 64), ('sequence', current.record['sequence'] - 1),
                             ('transaction', '3' * 32)]:
            changed = {**record, 'previous_transaction': {**reference, field: value}}
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, 'terminal parent'):
                tx.validate_raw_successor(current, before, canonical(changed), raw)
        with self.assertRaisesRegex(ValueError, 'exact record'):
            tx.validate_raw_successor(replace(current, head={**current.head, 'record': '0' * 64}),
                                      before, canonical(record), raw)
        # Change the predecessor bytes without changing its plan identity,
        # so rejection specifically relies on the journaled intent digest.
        altered = canonical({**json.loads(before), 'description_sha256': digest(b'other description')})
        self.assertEqual(tx.decode_raw_intent(altered, prepared(altered, transaction=legacy.T)), json.loads(altered))
        with self.assertRaisesRegex(ValueError, 'exact journal identity'):
            tx.validate_raw_successor(current, altered, canonical(record), raw)

    def test_pre_cutover_history_is_readable_but_is_not_a_bootstrap_checkpoint(self):
        intent = index_only(self.raw)
        move = record_identity(intent)
        store = legacy.MemoryStore()
        current = tx.begin(store, **move, durable_intent=intent, transaction=legacy.T)
        current = tx.advance(store, current, 'space-intent')
        current = tx.advance(store, current, 'space-verified', space_revision=legacy.CHILD,
                             evidence=legacy.evidence(generation=move['candidate_generation'],
                                                      manifest_sha256=move['candidate_manifest_sha256'],
                                                      space_plan_sha256=move['activation_plan_sha256']))
        for state in ('pointer-intent', 'pointer-verified', 'complete'):
            current = tx.advance(store, current, state)
        self.assertEqual(tx.load(store), current)
        self.assertEqual(tx.audit(store, current), 6)
        record, raw = self.successor(current)
        with self.assertRaisesRegex(ValueError, 'schema'):
            tx.validate_raw_successor(current, intent, canonical(record), raw)


if __name__ == '__main__':
    unittest.main()
