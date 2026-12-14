"""Raw journal + observers + one-shot adapters in an offline publication rehearsal.

SQLite models durable single-object writes. The in-memory Space and HTTP
fixtures model revisions, full replacement diffs, and bytes, not Hub/S3
semantics, public readiness, credential scope, or writer/GC exclusion.
"""
from dataclasses import replace
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest

from scripts import ccrd_raw_bootstrap as bootstrap
from scripts import ccrd_raw_publication_coordinator as publish
from scripts import ccrd_transaction as tx
from tests import ccrd_raw_intent_fixtures as intents
from tests import test_ccrd_raw_consumer_inspection as http
from tests import test_ccrd_raw_space_activation as fixtures
from tests.test_ccrd_raw_binding import alternate_pin, pin_ref
from tests.test_ccrd_raw_journal_restart import RestartStore

canonical, digest, identity = fixtures.canonical, fixtures.digest, fixtures.identity
CHILD, RESTORED = fixtures.CHILD, 'c' * 40
FIRST, NEXT, OTHER = '1' * 32, '2' * 32, 'f' * 40
POINTER = 'current.json'
UNCHANGED = 'data/sidebar/sources/CW.json'


class Pointer:
    def __init__(self, store):
        self.store = store
        self.ambiguous_ack = False
        self.attempts = []

    def read_for_update(self):
        return self.store.get(POINTER)

    def compare_and_swap(self, *, raw, expected_etag):
        self.attempts.append((raw, expected_etag))
        self.store.put(POINTER, raw, label='pointer', expected_etag=expected_etag)
        if self.ambiguous_ack:
            return {'ack': 'fixture ambiguous'}
        return None


class Rehearsal:
    def __init__(self, test, *, unchanged=False):
        self.fixture = f = fixtures.RawSpaceActivationTests()
        test.addCleanup(f.doCleanups)
        f.setUp()
        if unchanged:
            f.keep_sidecar_bytes(UNCHANGED)
        self.seed = s = f.fixture
        self.path = Path(test.enterContext(tempfile.TemporaryDirectory())) / 'objects.sqlite3'
        self.store = RestartStore(self.path)
        self.pointer = Pointer(self.store)
        self.store.put(POINTER, s.parent_manifest, label='setup')
        self.parent_etag = self.pointer.read_for_update()[1]
        self.revision = self.parent = f.revision
        self.stage = 'RUNNING'
        self.runtime_revision = None  # Follow HEAD unless a test models drift.
        self.files = {self.parent: dict(f.parent_files)}
        self.parents = {}
        self.ocr = {}
        self.commits = []
        self.mode = 'success'
        self.consumer_calls = []
        self.consumer_override = None
        self.inspect_calls = []
        self.admissions = []
        self.permit = lambda *_args, **_kwargs: True  # Synthetic external admission only.
        self.description = canonical(f.description)
        self.capture = json.loads(self.description)['source_observation']
        self.objects = dict(s.objects)
        self.plan = f.plan()
        self.install(f.observed, canonical(self.plan['raw_binding']))
        self.prepared = bootstrap.prepare(
            index_activation=s.parent_index, index_manifest=s.parent_manifest, raw_activation=s.parent_raw,
            archive=s.raw_objects['archive'], manifest=s.raw_objects['manifest'], base_metadata=s.raw_objects['base_metadata'],
            trusted_index_activation_sha256=digest(s.parent_index), trusted_index_manifest_sha256=digest(s.parent_manifest),
            approved_bootstrap_activation_sha256=digest(s.parent_raw), **s.anchor)
        self.bootstrap_plan = bootstrap.make_plan(self.prepared, parent_revision='9' * 40, revision=self.parent,
                                                  tree='8' * 40, files=42, pointer_etag=self.parent_etag)
        # Synthetic prior bootstrap acceptance; subsequent admission/observers
        # still read all exact fixture roots and live files, including CW:0.
        self.receipt = bootstrap._receipt(json.loads(self.bootstrap_plan), digest(self.bootstrap_plan))
        self.anchor = publish.BootstrapAnchor(self.prepared, self.bootstrap_plan, digest(self.bootstrap_plan),
                                              self.receipt, digest(self.receipt))
        self.intent = publish.make_intent(space_plan=self.plan, parent_manifest=s.parent_manifest,
                                          candidate_manifest=f.observed.child_index_manifest,
                                          description=self.description, pointer_etag=self.parent_etag,
                                          bootstrap_receipt_sha256=digest(self.receipt))
        self.candidate = f.observed.child_index_manifest
        self.approvals = self.approve(FIRST)

    def approve(self, transaction):
        trust = self.seed.anchor
        return publish.Approvals(transaction, digest(self.bound), digest(self.description), digest(self.intent),
                                 trust['trusted_base_manifest_sha256'], trust['base_cw0']['bytes'], trust['base_cw0']['sha256'])

    def install(self, obs, bound):
        self.bound = bound
        pins = json.loads(bound)
        for side in ('parent', 'child'):
            self.objects[pins[f'{side}_pin']['path']] = getattr(obs, f'{side}_pin')
            index = json.loads(getattr(obs, f'{side}_index_activation'))
            self.objects[index['path']] = getattr(obs, f'{side}_index_manifest')
            selected = json.loads(getattr(obs, f'{side}_raw_activation'))
            for field in ('archive', 'manifest', 'base_metadata', 'overlay'):
                if selected[field] is not None:
                    value = getattr(obs, f'{side}_overlay' if field == 'overlay' else f'base_{field.removeprefix("base_")}')
                    self.objects[selected[field]['path']] = value

    def coordinator(self, **overrides):
        reads = publish.Reads(self, self.space_file, self.immutable, self.inspect, self.diff, self.public,
                              lambda: dict(self.capture))
        params = dict(binding_raw=self.bound, description=self.description, intent=self.intent, approvals=self.approvals,
                      reads=reads, journal=self.store, pointer=self.pointer, admit=self.admit, commit_space_once=self.commit)
        return publish.Coordinator(**(params | overrides))

    def admit(self, action, current, **boundary):
        self.admissions.append((action, current, boundary))
        return self.permit(action, current, **boundary)

    def space_info(self, name, *, timeout):
        assert (name, timeout) == ('vomebook/Search', 20)
        return SimpleNamespace(sha=self.revision)

    def get_space_runtime(self, name):
        assert name == 'vomebook/Search'
        return SimpleNamespace(stage=self.stage, raw={'sha': self.runtime_revision or self.revision})

    def get_space_variables(self, name):
        assert name == 'vomebook/Search'
        return {}

    def get_space_secrets(self, name):
        assert name == 'vomebook/Search'
        return self.ocr

    def get_paths_info(self, name, paths, *, repo_type, revision):
        assert (name, repo_type, paths) == ('vomebook/Search', 'space', ['data/index-release.json', 'data/ocr-release.json'])
        return [SimpleNamespace(path=path, blob_id='7' * 40) for path in paths if path in self.files[revision]]

    def space_file(self, revision, path, limit):
        raw = self.files[revision][path]
        if len(raw) > limit:
            raise ValueError('fixture Space read exceeds limit')
        return raw

    def immutable(self, key, limit):
        value = self.objects.get(key)
        if value is not None and len(value) > limit:
            raise ValueError('fixture immutable read exceeds limit')
        return value

    def inspect(self, key):
        self.inspect_calls.append(key)
        return identity(self.objects[key]) if key in self.objects else None

    def public(self, url, limit):
        self.consumer_calls.append(url)
        files = self.files[self.revision]
        if url == http.check.BASE + '/api/download/CW:0':
            raw = files[publish.release.CW0]
        else:
            assert url == http.check.BASE + '/api/index-status'
            index = json.loads(files['data/index-release.json'])
            raw_activation = files['data/raw-release.json']
            report = http.report()
            report['bucket'].update(generation=json.loads(self.immutable(index['path'], publish.release.MAX_INDEX))['generation'],
                                    index_manifest_sha256=index['sha256'], raw_activation_sha256=digest(raw_activation),
                                    base_metadata_sha256=json.loads(raw_activation)['base_metadata']['sha256'])
            if self.consumer_override is not None:
                self.consumer_override(report)
            raw = http.wire(report)
        assert len(raw) <= limit
        return raw

    def diff(self, parent, child):
        if self.parents.get(child) != parent:
            raise ValueError('fixture revision does not have the exact sole parent')
        return {path for path in self.files[parent].keys() | self.files[child].keys()
                if self.files[parent].get(path) != self.files[child].get(path)}

    def commit(self, *, parent_revision, changes):
        self.commits.append((parent_revision, changes.copy()))
        assert parent_revision == self.revision
        assert changes.keys() == self.fixture.parent_files.keys()
        if self.mode == 'lost-before':
            raise TimeoutError('fixture dispatch unconfirmed before commit')
        new_revision = CHILD if parent_revision == self.parent else RESTORED
        self.parents[new_revision] = parent_revision
        self.files[new_revision] = self.files[parent_revision] | changes
        self.revision = new_revision
        if self.mode == 'lost-after':
            raise TimeoutError('fixture commit completed, response lost')
        return new_revision if self.mode == 'success' else parent_revision

    def restart(self):
        self.store = RestartStore(self.path)
        self.pointer.store = self.store
        return self.coordinator(), tx.load_raw(self.store)

    def space_intent(self, c):
        prepared = c.prepare(previous=None, bootstrap_anchor=self.anchor)
        return c.start_space(prepared)

    def dispatch_space(self, c, current):
        return c.dispatch_space(current, candidate_root=self.fixture.root, new_text=self.seed.new)

    def space_verified(self, c):
        sent = self.dispatch_space(c, self.space_intent(c))
        return c.record_space(sent.checkpoint, revision=sent.revision)

    def successor(self, terminal, *, change_pin=False, change_etag=False):
        complete = terminal.record['state'] == 'complete'
        base = self.fixture.observed
        if complete:
            present = alternate_pin(base.child_pin) if change_pin else base.child_pin
            step = self.seed.step(base.child_index_manifest, base.child_raw_activation, present, self.seed.new,
                                  self.seed.base, self.revision, base.child_overlay)
        else:
            step = self.seed.step(base.parent_index_manifest, base.parent_raw_activation, base.parent_pin, self.seed.base,
                                  b'new text after restore\n', self.revision, base.parent_overlay)
        value, self.description, obs = step
        self.capture = json.loads(self.description)['source_observation']
        self.objects.update(self.seed.objects)
        self.install(obs, canonical(value))
        self.intent = intents.raw_intent(value, self.description, obs, bootstrap_receipt_sha256=None,
                                         pointer_etag='"wrong"' if change_etag else self.pointer.read_for_update()[1])
        self.approvals = self.approve(NEXT)
        return self.coordinator()


class RawPublicationCoordinatorTests(unittest.TestCase):
    def world(self, **options):
        return Rehearsal(self, **options)

    def assert_no_remote_steps(self, w):
        self.assertFalse(w.commits)
        self.assertFalse(w.pointer.attempts)

    def test_complete_and_start_successor_from_exact_written_terminal(self):
        w = self.world()
        c = w.coordinator()
        self.assertEqual(w.intent, intents.raw_intent(json.loads(w.bound), w.description, w.fixture.observed,
                                                     bootstrap_receipt_sha256=digest(w.receipt), pointer_etag=w.parent_etag))
        verified = w.space_verified(c)
        pending = c.start_pointer(verified)
        self.assertEqual(c.inspect_pointer(pending), {'status': 'parent', 'etag': w.parent_etag})
        claim = c.dispatch_pointer(pending)
        self.assertEqual(claim.record['state'], 'pointer-claimed')
        c, current = w.restart()
        self.assertEqual(current, claim)
        pointer = c.inspect_pointer(current)
        self.assertEqual(pointer, {'status': 'candidate', 'etag': '"2"'})
        self.assertFalse(w.store.writes)
        accepted = c.record_pointer(current, etag=pointer['etag'])
        selected = c.complete(accepted)
        self.assertEqual(selected.record['pointer_etag'], '"2"')
        self.assertEqual(selected.record['state'], 'complete')
        self.assertEqual(w.commits, [(w.parent, w.fixture.candidate_files)])
        self.assertEqual(w.pointer.attempts, [(w.candidate, w.parent_etag)])
        self.assertEqual(w.pointer.read_for_update(), (w.candidate, '"2"'))
        self.assertEqual(tx.audit_raw(w.store, selected), 8)
        proof = w.store.read_evidence(tx._evidence_key(FIRST, selected.record['evidence_sha256']))
        self.assertEqual(json.loads(proof)['recovery']['files_verified'], 7)
        self.assertTrue(json.loads(proof)['consumer']['cw0_bytes_verified'])
        self.assertTrue(w.inspect_calls)
        self.assertTrue(w.consumer_calls)
        self.assertEqual(w.admissions[-1][2]['pointer_etag'], '"2"')
        with self.assertRaisesRegex(ValueError, 'state'):
            c.start_restore(selected)
        next_c = w.successor(selected)
        ready = next_c.prepare(previous=selected)
        self.assertEqual(ready.record['transaction'], NEXT)
        self.assertEqual(ready.record['previous_transaction']['record'], selected.head['record'])
        self.assertEqual(tx.audit_raw(w.store, ready), 9)

    def test_seven_payload_restore_preserves_unchanged_sidecar_and_original_pointer(self):
        w = self.world(unchanged=True)
        c = w.coordinator()
        current = c.start_pointer(w.space_verified(c))
        self.assertNotIn(UNCHANGED, w.diff(w.parent, CHILD))
        rollback = c.start_restore(current)
        sent = c.dispatch_restore(rollback)
        self.assertEqual(sent.checkpoint.record['state'], 'rollback-claimed')
        self.assertEqual(sent.revision, RESTORED)
        self.assertEqual(w.commits, [(w.parent, w.fixture.candidate_files), (CHILD, w.fixture.parent_files)])
        self.assertNotIn(UNCHANGED, w.diff(CHILD, RESTORED))
        c, current = w.restart()
        self.assertEqual(c.inspect_restore(current)['status'], 'restored-child')
        self.assertFalse(w.store.writes)
        selected = c.record_restore(current, revision=RESTORED)
        self.assertEqual(selected.record['state'], 'rolled-back')
        self.assertFalse(w.pointer.attempts)
        self.assertEqual(w.pointer.read_for_update(), (w.seed.parent_manifest, w.parent_etag))
        proof = w.store.read_evidence(tx._evidence_key(FIRST, selected.record['rollback_evidence_sha256']))
        restored = json.loads(proof)
        self.assertEqual((restored['recovery']['files_verified'], restored['recovery']['candidate_revision']), (7, CHILD))
        self.assertEqual(restored['pointer_etag'], w.parent_etag)
        self.assertEqual(tx.audit_raw(w.store, selected), 8)
        next_c = w.successor(selected)
        self.assertEqual(tx.audit_raw(w.store, next_c.prepare(previous=selected)), 9)

    def test_restore_of_unattempted_space_does_not_claim_or_dispatch(self):
        w = self.world()
        c = w.coordinator()
        planned = c.start_restore(w.space_intent(c))
        c, current = w.restart()
        self.assertEqual(current, planned)
        self.assertEqual(c.inspect_restore(current)['status'], 'parent')
        with self.assertRaisesRegex(ValueError, 'needs no commit'):
            c.dispatch_restore(current)
        self.assertFalse(w.store.writes)
        rolled = c.record_restore(current, revision=w.parent)
        self.assert_no_remote_steps(w)
        self.assertEqual(rolled.record['rollback_revision'], w.parent)
        self.assertEqual(tx.audit_raw(w.store, rolled), 4)

    def test_space_lost_or_ambiguous_response_requires_independent_acceptance(self):
        for mode in ('lost-before', 'lost-after', 'ambiguous'):
            with self.subTest(mode=mode):
                w = self.world()
                c = w.coordinator()
                planned = w.space_intent(c)
                w.mode = mode
                with self.assertRaisesRegex(publish.ObservationRequired, 'Space dispatch not confirmed'):
                    w.dispatch_space(c, planned)
                current = tx.load_raw(w.store)
                self.assertEqual(current.record['state'], 'space-claimed')
                status = 'parent' if mode == 'lost-before' else 'candidate'
                self.assertEqual(c.inspect_space(current)['status'], status)
                with self.assertRaisesRegex(publish.ObservationRequired, 'write action stopped'):
                    c.record_space(current, revision=CHILD)
                c, recovered = w.restart()
                self.assertEqual(current, recovered)
                for op in (lambda: w.dispatch_space(c, recovered), lambda: c.start_restore(recovered)):
                    with self.assertRaisesRegex(ValueError, 'state'):
                        op()
                self.assertFalse(w.store.writes)
                self.assertEqual(len(w.commits), 1)
                self.assertFalse(w.pointer.attempts)
                if status == 'parent':
                    with self.assertRaisesRegex(ValueError, 'admitted phase'):
                        c.record_space(recovered, revision=CHILD)
                    self.assertFalse(w.store.writes)
                else:
                    self.assertEqual(c.record_space(recovered, revision=CHILD).record['state'], 'space-verified')

    def test_pointer_unknown_never_rolls_back_even_when_parent_is_visible(self):
        for mode in ('before', 'after', 'ambiguous'):
            with self.subTest(mode=mode):
                w = self.world()
                c = w.coordinator()
                planned = c.start_pointer(w.space_verified(c))
                if mode == 'ambiguous':
                    w.pointer.ambiguous_ack = True
                else:
                    w.store.fault = ('pointer', mode)
                with self.assertRaisesRegex(publish.ObservationRequired, 'pointer dispatch not confirmed'):
                    c.dispatch_pointer(planned)
                current = tx.load_raw(w.store)
                self.assertEqual(current.record['state'], 'pointer-claimed')
                observed = c.inspect_pointer(current)
                self.assertEqual(observed['status'], 'parent' if mode == 'before' else 'candidate')
                if mode != 'before':
                    with self.assertRaisesRegex(publish.ObservationRequired, 'write action stopped'):
                        c.record_pointer(current, etag=observed['etag'])
                c, current = w.restart()
                for op in (c.start_restore, c.dispatch_pointer):
                    with self.assertRaisesRegex(ValueError, 'state'):
                        op(current)
                self.assertFalse(w.store.writes)
                self.assertEqual(w.pointer.attempts, [(w.candidate, w.parent_etag)])
                if mode == 'before':
                    with self.assertRaisesRegex(ValueError, 'pointer bytes or ETag'):
                        c.record_pointer(current, etag='"2"')
                    self.assertFalse(w.store.writes)
                else:
                    self.assertEqual(c.record_pointer(current, etag=observed['etag']).record['state'], 'pointer-verified')

    def test_restore_loss_is_read_only_until_a_settled_exact_child_is_admitted(self):
        for mode in ('lost-before', 'lost-after'):
            with self.subTest(mode=mode):
                w = self.world()
                c = w.coordinator()
                planned = c.start_restore(w.space_verified(c))
                w.mode = mode
                with self.assertRaisesRegex(publish.ObservationRequired, 'Space dispatch not confirmed'):
                    c.dispatch_restore(planned)
                current = tx.load_raw(w.store)
                self.assertEqual(current.record['state'], 'rollback-claimed')
                self.assertEqual(c.inspect_restore(current)['status'], 'candidate' if mode == 'lost-before' else 'restored-child')
                with self.assertRaisesRegex(publish.ObservationRequired, 'write action stopped'):
                    c.record_restore(current, revision=RESTORED)
                c, current = w.restart()
                with self.assertRaisesRegex(ValueError, 'state'):
                    c.dispatch_restore(current)
                self.assertFalse(w.store.writes)
                self.assertFalse(w.pointer.attempts)
                if mode == 'lost-after':
                    with self.assertRaisesRegex(ValueError, 'admission refused'):
                        w.permit = lambda *_a, **_k: False
                        c.record_restore(current, revision=RESTORED)
                    self.assertFalse(w.store.writes)
                    w.permit = lambda *_a, **_k: True
                    self.assertEqual(c.record_restore(current, revision=RESTORED).record['state'], 'rolled-back')
                else:
                    with self.assertRaisesRegex(ValueError, 'restore case differs'):
                        c.record_restore(current, revision=RESTORED)
                    self.assertFalse(w.store.writes)
                self.assertEqual(len(w.commits), 2)

    def test_unconfirmed_journal_claim_cannot_dispatch_or_be_used_by_same_coordinator(self):
        for mode in ('before', 'after'):
            with self.subTest(mode=mode):
                w = self.world()
                c = w.coordinator()
                planned = w.space_intent(c)
                w.store.events.clear()
                w.store.fault = ('head', mode)
                with self.assertRaisesRegex(TimeoutError, 'response lost'):
                    w.dispatch_space(c, planned)
                self.assertEqual(len(w.store.writes), 2)
                self.assertEqual(w.store.writes[-1], tx.HEAD)
                self.assert_no_remote_steps(w)
                actual = tx.load_raw(w.store)
                self.assertEqual(actual.record['state'], 'space-intent' if mode == 'before' else 'space-claimed')
                self.assertEqual(c.inspect_space(actual)['status'], 'parent')
                w.store.events.clear()
                with self.assertRaisesRegex(publish.ObservationRequired, 'write action stopped'):
                    if mode == 'before':
                        w.dispatch_space(c, actual)
                    else:
                        c.record_space(actual, revision=CHILD)
                self.assertFalse(w.store.writes)

    def test_root_closure_exact_approvals_and_pointer_etag_are_not_inferred(self):
        w = self.world()
        for k in ('binding_sha256', 'description_sha256', 'intent_sha256'):
            with self.subTest(approval=k), self.assertRaisesRegex(ValueError, 'approved identity'):
                w.coordinator(approvals=replace(w.approvals, **{k: '3' * 64}))
        c = w.coordinator()
        with self.assertRaisesRegex(ValueError, 'independently approved bootstrap receipt'):
            c.prepare(previous=None)
        objects = dict(w.objects)
        w.store.events.clear()
        keys = [w.plan['activation']['path'], json.loads(w.bound)['child_pin']['path'], *list(w.fixture.observed.index_members)[:1]]
        for key in keys:
            with self.subTest(absent=key), self.assertRaisesRegex(ValueError, 'missing or differs'):
                del w.objects[key]
                c.prepare(previous=None, bootstrap_anchor=w.anchor)
            w.objects = dict(objects)
        child_key = json.loads(w.bound)['child_pin']['path']
        w.objects[child_key] = alternate_pin(w.objects[child_key])
        with self.assertRaisesRegex(ValueError, 'missing or differs'):
            c.prepare(previous=None, bootstrap_anchor=w.anchor)
        w.objects = dict(objects)
        w.store.put(POINTER, w.seed.parent_manifest, label='drift', expected_etag=w.parent_etag)
        w.store.events.clear()
        with self.assertRaisesRegex(ValueError, 'ETag'):
            c.prepare(previous=None, bootstrap_anchor=w.anchor)
        self.assertFalse(w.store.writes)
        self.assert_no_remote_steps(w)

    def test_admitted_current_and_final_write_boundary_bind_exact_checkpoint(self):
        w = self.world()
        c = w.coordinator()
        planned = w.space_intent(c)
        w.store.events.clear()
        for stale in (replace(planned, record_raw=b'forged'), replace(planned, etag='"other"')):
            with self.assertRaisesRegex(ValueError, 'admitted journal'):
                w.dispatch_space(c, stale)
        self.assertFalse(w.store.writes)

        def refuse_after_claim(action, current, *, approvals, revision, pointer_etag):
            self.assertEqual((action, approvals, revision, pointer_etag), ('dispatch-space', w.approvals, w.parent, w.parent_etag))
            return current.record['state'] != 'space-claimed'

        w.permit = refuse_after_claim
        with self.assertRaisesRegex(ValueError, 'admission refused'):
            w.dispatch_space(c, planned)
        self.assert_no_remote_steps(w)
        current = tx.load_raw(w.store)
        self.assertEqual(current.record['state'], 'space-claimed')
        self.assertEqual(w.store.writes[-1], tx.HEAD)
        w.store.put_head(current.head_raw, current.etag)
        w.store.events.clear()
        with self.assertRaisesRegex(ValueError, 'admitted journal'):
            c.inspect_space(current)
        self.assertFalse(w.store.writes)

    def test_candidate_must_be_exact_running_seven_paths_diff_and_public_consumer(self):
        w = self.world(unchanged=True)
        c = w.coordinator()
        sent = w.dispatch_space(c, w.space_intent(c))
        claimed = sent.checkpoint
        w.store.events.clear()
        with self.assertRaisesRegex(ValueError, 'admitted phase'):
            c.record_space(claimed, revision=OTHER)
        w.stage = 'BUILDING'
        w.runtime_revision = w.parent
        with self.assertRaises(publish.recovery.RuntimePending):
            c.record_space(claimed, revision=CHILD)
        w.stage = 'RUNNING'
        with self.assertRaisesRegex(ValueError, 'runtime'):
            c.record_space(claimed, revision=CHILD)
        w.runtime_revision = None
        w.ocr['CCRD_OCR_RELEASE_SHA256'] = None
        with self.assertRaisesRegex(ValueError, 'OCR selectors'):
            c.record_space(claimed, revision=CHILD)
        w.ocr.clear()
        w.files[CHILD]['app.py'] = b'foreign path'
        with self.assertRaisesRegex(ValueError, 'tree diff'):
            c.record_space(claimed, revision=CHILD)
        del w.files[CHILD]['app.py']
        w.parents[CHILD] = OTHER
        with self.assertRaisesRegex(ValueError, 'sole parent'):
            c.record_space(claimed, revision=CHILD)
        w.parents[CHILD] = w.parent
        w.consumer_override = lambda report: report['bucket'].update(raw_activation_sha256='f' * 64)
        with self.assertRaisesRegex(ValueError, 'raw_activation_sha256'):
            c.record_space(claimed, revision=CHILD)
        w.consumer_override = None
        self.assertFalse(w.store.writes)
        self.assertFalse(w.pointer.attempts)
        verified = c.record_space(claimed, revision=CHILD)
        w.capture['source_stable'] = False
        w.store.events.clear()
        with self.assertRaisesRegex(ValueError, 'source does not match'):
            c.start_pointer(verified)
        self.assertFalse(w.store.writes)

    def test_pointer_etag_drift_blocks_acceptance_and_restore(self):
        w = self.world()
        c = w.coordinator()
        planned = c.start_pointer(w.space_verified(c))
        claim = c.dispatch_pointer(planned)
        accepted_tag = c.inspect_pointer(claim)['etag']
        w.store.put(POINTER, w.candidate, label='drift', expected_etag=accepted_tag)
        w.store.events.clear()
        with self.assertRaisesRegex(ValueError, 'pointer bytes or ETag'):
            c.record_pointer(claim, etag=accepted_tag)
        with self.assertRaisesRegex(ValueError, 'state'):
            c.start_restore(claim)
        self.assertFalse(w.store.writes)

    def test_existing_terminal_cannot_be_relabelled_to_another_valid_pin_or_etag(self):
        w = self.world()
        c = w.coordinator()
        claimed = c.dispatch_pointer(c.start_pointer(w.space_verified(c)))
        terminal = c.complete(c.record_pointer(claimed, etag=c.inspect_pointer(claimed)['etag']))
        w.store.events.clear()
        for options in ({'change_pin': True}, {'change_etag': True}):
            with self.subTest(options=options):
                candidate = w.successor(terminal, **options)
                with self.assertRaisesRegex(ValueError, 'exact terminal parent'):
                    candidate.prepare(previous=terminal)
                self.assertFalse(w.store.writes)


if __name__ == '__main__':
    unittest.main()
