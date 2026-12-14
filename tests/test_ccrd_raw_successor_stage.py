"""Offline pin-first CW:0 staging tests using actual parsers and raw transport."""
from dataclasses import replace
import json
from pathlib import Path
import tempfile
import unittest

from scripts import ccrd_raw_release as release
from scripts import ccrd_raw_stage_store as transport
from scripts import ccrd_raw_successor_stage as subject
from tests import test_ccrd_raw_binding as fixtures

canonical, digest, identity = fixtures.canonical, fixtures.digest, fixtures.identity


class IndexStore:
    """Local guarded index fake; archive writes are not authorized by this interface."""
    def __init__(self, generation, pointer, client):
        self.generation, self.pointer, self.client = generation, pointer, client
        self.manifest_key = f'generations/{generation}/manifest.json'
        self.before_put = lambda key: None

    def parent_pointer(self):
        self.client.log.append(('GetObject', 'current.json'))
        return self.pointer

    def read_manifest(self):
        self.client.log.append(('GetObject', self.manifest_key))
        return self.client.objects.get(self.manifest_key)

    def create_member_once(self, key, path, expected, *, before_create):
        snapshot = path.read_bytes()
        if identity(snapshot) != expected:
            raise ValueError('synthetic local body no longer matches')
        self._put(key, snapshot, before_create)

    def create_manifest_once(self, raw, *, before_create):
        self._put(self.manifest_key, raw, before_create)

    def _put(self, key, raw, before_create):
        self.before_put(key)
        before_create()
        self.client.log.append(('PutObject', key))
        if key in self.client.objects:
            raise RuntimeError('synthetic conditional conflict')
        if self.client.on_put is not None:
            return self.client.on_put(key, raw)
        self.client.objects[key] = raw


class SuccessorStageTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.BindingTests()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        self.fixture = fixture
        # The planner fixture provides the unused optional ijson import when absent.
        from tests.test_ccrd_raw_stage_store import Backend
        self.backend_factory = Backend
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.binding_file = self.root / 'raw-binding.json'
        self.configure(fixture.value, fixture.approved, fixture.observed)

    def configure(self, bound, description, obs, journal=None, *, pointer_etag='"pointer"'):
        self.obs = obs
        plan = self.fixture.planner.make(obs.parent_index_manifest, json.loads(description))
        self.entries = [item['target'] for item in plan['objects'] if item['kind'] != 'archive']
        self.archives = [item for item in plan['objects'] if item['kind'] == 'archive']
        self.parent_key = bound['parent_pin']['path']
        self.child_key = bound['child_pin']['path']
        self.parent = subject.Parent(obs.parent_space_revision, self.parent_key, obs.parent_pin,
                                     obs.parent_index_manifest, pointer_etag, journal,
                                     obs.parent_index_activation, obs.parent_raw_activation)
        self.candidate = subject.Candidate(canonical(bound), description, canonical(plan), obs.child_raw_activation,
                                           obs.child_index_activation, obs.child_index_manifest, obs.base_archive,
                                           obs.base_manifest, obs.base_metadata, obs.parent_overlay, obs.child_overlay)
        base = self.fixture.anchor['base_cw0']
        self.approvals = subject.Approvals(digest(self.candidate.binding), digest(description), digest(self.candidate.plan),
                                           self.fixture.anchor['trusted_base_manifest_sha256'], base['bytes'], base['sha256'])
        self.barrier = subject.Barrier(self.parent, self.approvals, True)
        self.backend = self.backend_factory()
        self.client = self.backend.client
        self.index = IndexStore(plan['generation'], self.parent.pointer, self.client)
        self.overlay_key = (release.decode_release(obs.child_raw_activation)['overlay'] or {}).get('path')
        self.parent_manifest_key = json.loads(obs.parent_index_activation)['path']
        refs = fixtures.lifecycle.references(json.loads(self.parent.pointer), 'current.json')
        self.client.objects.update({ref['path']: self.fixture.objects[ref['path']] for ref in refs})
        self.client.objects.update({self.parent_key: self.parent.pin_bytes, self.parent_manifest_key: self.parent.pointer})
        # Default scope can ONLY verify already existing exact archive copies.
        # The separately approved operation is exercised against real adapters.
        self.client.objects.update({entry['target']: self.fixture.objects[entry['source_path']]
                                    for entry in self.archives})
        raw = release.decode_release(self.parent.raw_activation)
        for key, data in [('archive', obs.base_archive), ('manifest', obs.base_manifest),
                          ('base_metadata', obs.base_metadata), ('overlay', obs.parent_overlay)]:
            if raw[key] is not None:
                self.client.objects[raw[key]['path']] = data
        self.archive_key = raw['archive']['path']

        self.parent_root, self.candidate_root = self.root / 'parent', self.root / 'candidate'
        self.cw_file = self.root / 'candidate-CW.sqlite3'
        prefix = f"generations/{plan['identity']['parent_generation']}/"
        for entry in plan['objects']:
            directory = self.parent_root if entry['source'] == 'parent' else self.candidate_root
            path = self.cw_file if entry['kind'] == 'CW database' else directory / entry['source_path'][len(prefix):]
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(self.fixture.objects[entry['target']])
        self.source = json.loads(description)['source_observation']
        self.consumer = {'generation': plan['identity']['parent_generation'], 'cw0': json.loads(description)['old_text'],
                         'cw0_bytes_verified': True, 'status_observed_twice': True,
                         'loaded_sources': ['CCRD', 'CW', 'RMRB', 'PLA']}
        self.claims = set()

    def claim(self, digest_value):
        self.client.log.append(('claim', digest_value))
        if digest_value in self.claims:
            return False
        self.claims.add(digest_value)
        return True

    def prove(self):
        self.client.log.append(('barrier', None))
        return self.barrier

    def run_stage(self, **changes):
        return subject.stage(**{**self.args(), 'claim_once': self.claim, 'parent_root': self.parent_root,
                                'candidate_root': self.candidate_root, 'candidate_cw': self.cw_file,
                                'capture': lambda: self.source, 'observe_consumer': lambda: self.consumer, **changes})

    def args(self):
        return {'candidate': self.candidate, 'parent': self.parent, 'approvals': self.approvals,
                'prove_parent': self.prove, 'index_store': self.index, 'binding_file': self.binding_file,
                'raw_store_factory': lambda **kwargs: transport.S3Store(store=self.backend, **kwargs)}

    def puts(self):
        return [key for operation, key in self.client.log if operation == 'PutObject']

    def journal_anchor(self, *, state='complete', raw_binding=None, revision='b' * 40,
                       observed=None, pointer_etag='"pointer"'):
        # Use the real record/intent schema. The proof callback stands in for
        # authenticating the history and terminal evidence of this checkpoint.
        obs = self.fixture.observed if observed is None else observed
        prior, child = obs.parent_index_manifest, obs.child_index_manifest
        old = json.loads(prior)
        plan = {'kind': 'ccrd-space-activation-plan', 'space': 'vomebook/Search',
                'parent_revision': obs.parent_space_revision, 'parent_generation': old['generation'],
                'parent_pointer_sha256': digest(prior), 'candidate_generation': json.loads(child)['generation'],
                'candidate_manifest_sha256': digest(child), 'parent_activation_hex': obs.parent_index_activation.hex(),
                'parent_activation_sha256': digest(obs.parent_index_activation)}
        intent = {'version': 1, 'kind': 'ccrd-cw0-durable-intent', 'activation_plan': plan,
                  'parent_pointer_hex': prior.hex(), 'candidate_manifest_hex': child.hex()}
        if raw_binding is not None:
            desc = json.loads(self.fixture.approved)
            paths = self.fixture.planner.patch.PATHS
            prefix = f"generations/{old['generation']}/"
            parent_files = {item['path'][len(prefix):]: {k: item[k] for k in ('bytes', 'sha256')}
                            for item in old['metadata'] if item['path'].removeprefix(prefix) in paths}
            parent_files[release.CW0] = {k: old['source_overrides'][release.CW0][k] for k in ('bytes', 'sha256')}
            plan.update(version=2, raw_binding=raw_binding, parent_files=parent_files,
                        activation=json.loads(obs.child_index_activation), new_text=desc['new_text'],
                        candidate_metadata={path: desc['metadata'][path] for path in paths},
                        candidate_description_sha256=desc['candidate_identity'],
                        parent_raw_activation_hex=obs.parent_raw_activation.hex(),
                        child_raw_activation_hex=obs.child_raw_activation.hex(), remote_writes=0, publication_ready=False)
            intent.update(version=2, raw_binding=raw_binding, parent_pointer_etag=pointer_etag,
                          description_sha256=digest(self.fixture.approved), bootstrap_receipt_sha256='1' * 64)
        plan['plan_sha256'] = digest(canonical(plan))
        durable = canonical(intent)
        complete, rolled_back = state == 'complete', state == 'rolled-back'
        record = {'version': 3, 'kind': 'ccrd-cw0-transaction-record', 'transaction': 'e' * 32,
                  'sequence': 7 if complete else 6 if rolled_back else 1, 'prior': 'a' * 64, 'state': state,
                  'previous_transaction': None, 'write_claim': None,
                  'parent_sha256': digest(prior), 'candidate_generation': plan['candidate_generation'],
                  'candidate_manifest_sha256': digest(child), 'activation_plan_sha256': plan['plan_sha256'],
                  'durable_intent_sha256': digest(durable), 'parent_space_revision': obs.parent_space_revision,
                  'space_revision': revision if complete else 'b' * 40 if rolled_back else None,
                  'evidence_sha256': 'e' * 64 if complete or rolled_back else None,
                  'rollback_revision': revision if rolled_back else None,
                  'rollback_evidence_sha256': 'f' * 64 if rolled_back else None}
        if complete and raw_binding is not None:
            record['pointer_etag'] = '"published"'
        raw = canonical(record)
        head = canonical({'version': 1, 'kind': 'ccrd-cw0-transaction-head', 'record': digest(raw),
                          'transaction': record['transaction'], 'sequence': record['sequence']})
        return subject.JournalAnchor(head, raw, '"journal"', durable)

    def test_exact_pin_first_and_full_readback_output_then_repeat_without_put(self):
        with self.assertRaisesRegex(ValueError, 'child staging pin'):
            subject.observe(**self.args())
        self.assertFalse(self.binding_file.exists())
        result = self.run_stage()
        self.assertEqual(self.puts(), [self.child_key, self.overlay_key, *self.entries, self.index.manifest_key])
        last_write = -1
        for key in self.puts():
            write = self.client.log.index(('PutObject', key))
            before = self.client.log[last_write + 1:write]
            self.assertIn(('barrier', None), before)
            self.assertIn(('GetObject', self.parent_key), before)
            if key != self.child_key:
                self.assertIn(('GetObject', self.child_key), before)
            last_write = write
        # After the last PUT the closure is read again, including objects that
        # were already preserved, rather than trusting the pin's declarations.
        after = self.client.log[last_write + 1:]
        for key in {self.parent_key, self.child_key, self.parent_manifest_key, self.index.manifest_key,
                    self.archive_key, self.overlay_key, *self.obs.index_members}:
            self.assertIn(('GetObject', key), after)
        self.assertEqual(result.raw_binding_file, self.binding_file)
        self.assertEqual(result.raw_binding_sha256, self.approvals.binding_sha256)
        self.assertEqual(result.raw_binding_file.read_bytes(), self.candidate.binding)
        self.assertEqual(result.observation, self.obs)
        self.fixture.verify(observed=result.observation)
        before = self.puts()
        self.assertEqual(self.run_stage(claim_once=lambda _: self.fail('read-only repeat must not claim')), result)
        self.assertEqual(subject.observe(**self.args()), result)
        self.assertEqual(self.puts(), before)

    def test_external_approval_and_plan_reproduction_precede_any_write(self):
        for field in ('binding_sha256', 'description_sha256', 'plan_sha256', 'base_manifest_sha256', 'base_cw0_sha256'):
            with self.subTest(approval=field), self.assertRaises(ValueError):
                self.run_stage(approvals=replace(self.approvals, **{field: '0' * 64}))
        for field in ('binding', 'description', 'plan'):
            raw = getattr(self.candidate, field) + b' '
            with self.subTest(canonical=field), self.assertRaises(ValueError):
                self.run_stage(candidate=replace(self.candidate, **{field: raw}),
                               approvals=replace(self.approvals, **{f'{field}_sha256': digest(raw)}))
        alternate = canonical(json.loads(self.candidate.plan) | {'scope': 'different approved plan'})
        with self.assertRaisesRegex(ValueError, 'plan is not reproducible'):
            self.run_stage(candidate=replace(self.candidate, plan=alternate),
                           approvals=replace(self.approvals, plan_sha256=digest(alternate)))
        with self.assertRaisesRegex(ValueError, 'reproduced child pin'):
            alternate = canonical(json.loads(self.candidate.binding) |
                                  {'child_pin': fixtures.pin_ref(fixtures.alternate_pin(self.obs.child_pin))})
            self.run_stage(candidate=replace(self.candidate, binding=alternate),
                           approvals=replace(self.approvals, binding_sha256=digest(alternate)))
        with self.assertRaises(ValueError):
            self.run_stage(candidate=replace(self.candidate, index_manifest=self.candidate.index_manifest + b'\n'))
        self.assertFalse(self.puts())
        self.assertFalse(self.binding_file.exists())

    def test_parent_pin_and_overlay_require_exact_bytes(self):
        alternate = canonical(json.loads(self.candidate.binding) | {'parent_pin': fixtures.pin_ref(b'foreign pin')})
        with self.assertRaisesRegex(ValueError, 'independently anchored parent'):
            self.run_stage(candidate=replace(self.candidate, binding=alternate),
                           approvals=replace(self.approvals, binding_sha256=digest(alternate)))
        self.client.objects.pop(self.parent_key)
        with self.assertRaisesRegex(ValueError, 'parent pin missing'):
            self.run_stage()
        self.client.objects[self.parent_key] = b'X' * len(self.obs.parent_pin)
        with self.assertRaisesRegex(ValueError, 'pin readback differs'):
            self.run_stage()
        self.client.objects[self.parent_key] = self.obs.parent_pin
        for value in (None, b'X' * len(self.obs.child_overlay), self.obs.child_overlay + b' '):
            with self.subTest(local_overlay=value), self.assertRaisesRegex(ValueError, 'overlay'):
                self.run_stage(candidate=replace(self.candidate, child_overlay=value))
        self.client.objects[self.overlay_key] = b'X' * len(self.obs.child_overlay)
        with self.assertRaisesRegex(ValueError, 'stored member differs'):
            self.run_stage()
        self.assertFalse(self.puts())
        self.assertFalse(self.binding_file.exists())

    def test_preserved_members_and_local_inputs_are_not_repaired(self):
        parent_index = json.loads(self.parent.pointer)
        for key in (self.archive_key, self.parent_manifest_key, parent_index['archives'][0]['path'],
                    parent_index['databases']['CW']['path'], parent_index['databases']['RMRB']['path']):
            with self.subTest(absent=key), self.assertRaisesRegex(ValueError, 'stored member missing'):
                prior = self.client.objects.pop(key)
                try:
                    self.run_stage()
                finally:
                    self.client.objects[key] = prior
        self.cw_file.write_bytes(b'local corruption')
        with self.assertRaisesRegex(ValueError, 'local file differs'):
            self.run_stage()
        self.assertFalse(self.puts())
        self.assertFalse(self.claims)

    def test_absent_and_drifting_pointer_or_journal_fail_closed(self):
        for pointer in (None, self.parent.pointer + b' '):
            self.index.pointer = pointer
            with self.assertRaisesRegex(ValueError, 'live parent pointer'):
                self.run_stage()
        self.index.pointer = self.parent.pointer
        for pretend in (None, {'ready': True}, replace(self.barrier, writers_and_gc_coordinated=False)):
            with self.subTest(pretend=pretend), self.assertRaisesRegex(ValueError, 'fresh authoritative'):
                self.run_stage(prove_parent=lambda: pretend)
        for change in (dict(space_revision='b' * 40), dict(pointer_etag='"changed"'), dict(journal=self.journal_anchor())):
            with self.subTest(change=list(change)), self.assertRaisesRegex(ValueError, 'idle journal changed'):
                self.run_stage(prove_parent=lambda: replace(self.barrier, parent=replace(self.parent, **change)))
        terminal = self.journal_anchor()
        parent = replace(self.parent, journal=terminal)
        for live in (self.parent, replace(self.parent, journal=replace(terminal, etag='"another"'))):
            with self.assertRaisesRegex(ValueError, 'idle journal changed'):
                self.run_stage(parent=parent, prove_parent=lambda: replace(self.barrier, parent=live))
        busy = replace(self.parent, journal=self.journal_anchor(state='space-intent'))
        with self.assertRaisesRegex(ValueError, 'not exact and idle'):
            self.run_stage(parent=busy, prove_parent=lambda: replace(self.barrier, parent=busy))
        self.assertFalse(self.puts())

    def test_raw_rollback_to_bootstrap_requires_the_exact_terminal_side(self):
        fixture = self.fixture
        restored = 'c' * 40
        anchor = self.journal_anchor(state='rolled-back', raw_binding=fixture.value, revision=restored)
        # The first raw publication rolled back before pointer advance. The
        # pin and pointer are still bootstrap bytes, but the Space revision is
        # the rollback commit, not the one from the original bootstrap receipt.
        value, description, obs = fixture.step(fixture.parent_manifest, fixture.parent_raw, fixture.parent_pin,
                                               fixture.base, b'CW:0 after rollback\n', restored)
        self.configure(value, description, obs, journal=anchor)
        absent = replace(self.parent, journal=None)
        with self.assertRaisesRegex(ValueError, 'idle journal changed'):
            self.run_stage(parent=absent)
        with self.assertRaisesRegex(ValueError, 'idle journal changed'):
            self.run_stage(prove_parent=lambda: replace(self.barrier, parent=absent))

        def reject(foreign, message='active raw parent'):
            wrong = replace(self.parent, journal=foreign)
            with self.assertRaisesRegex(ValueError, message):
                self.run_stage(parent=wrong, prove_parent=lambda: replace(self.barrier, parent=wrong))
            self.assertFalse(self.puts())
            self.assertFalse(self.claims)
            self.assertFalse(self.binding_file.exists())

        reject(self.journal_anchor(state='rolled-back', raw_binding=fixture.value, revision=fixture.observed.parent_space_revision))
        reject(self.journal_anchor(raw_binding=fixture.value, revision=restored))  # Complete selects the child pointer.
        reject(self.journal_anchor(state='rolled-back', raw_binding=fixture.value, revision=restored, pointer_etag='"changed"'))
        reject(self.journal_anchor(state='rolled-back', revision=restored, raw_binding={
            **fixture.value, 'parent_pin': fixtures.pin_ref(b'foreign retained pin')}))
        alternate = release.make_release(index_activation=fixture.parent_index, index_manifest=fixture.parent_manifest,
                                         overlay=fixture.base, **fixture.raw_objects)
        reject(self.journal_anchor(state='rolled-back', revision=restored,
                                   raw_binding={**fixture.value, 'parent_raw_activation_sha256': digest(alternate)},
                                   observed=replace(fixture.observed, parent_raw_activation=alternate)))
        reject(replace(anchor, intent=canonical({**json.loads(anchor.intent), 'description_sha256': '0' * 64})),
               'terminal journal intent changed')
        self.assertEqual(self.run_stage().observation, obs)
        self.assertEqual(self.puts(), [self.child_key, self.overlay_key, *self.entries, self.index.manifest_key])

    def test_completed_raw_terminal_can_stage_a_return_to_base(self):
        fixture = self.fixture
        first = self.run_stage().observation
        retained = self.client.objects.copy()
        revision = 'b' * 40
        anchor = self.journal_anchor(raw_binding=fixture.value, revision=revision)
        self.binding_file = self.root / 'next-raw-binding.json'
        self.configure(*fixture.step(first.child_index_manifest, first.child_raw_activation, first.child_pin,
                                     fixture.new, fixture.base, revision, first.child_overlay),
                       journal=anchor, pointer_etag='"published"')
        self.client.objects.update(retained)
        with self.assertRaisesRegex(ValueError, 'requires an exact terminal journal'):
            self.run_stage(parent=replace(self.parent, journal=None))
        with self.assertRaisesRegex(ValueError, 'active raw parent'):
            self.run_stage(parent=replace(self.parent, pointer_etag='"different"'))
        self.assertFalse(self.puts())
        result = self.run_stage()
        self.assertEqual(result.observation, self.obs)
        self.assertIsNone(result.observation.child_overlay)
        self.assertEqual(self.puts(), [self.child_key, *self.entries, self.index.manifest_key])

    def test_barrier_and_pin_checked_after_index_body_preparation(self):
        next_journal = self.journal_anchor()
        for drift_at in (self.entries[0], self.index.manifest_key):
            with self.subTest(drift_at=drift_at):
                self.configure(self.fixture.value, self.fixture.approved, self.fixture.observed)

                def drift(key):
                    if key == drift_at:
                        self.barrier = replace(self.barrier, parent=replace(self.parent, journal=next_journal))

                self.index.before_put = drift
                with self.assertRaisesRegex(ValueError, 'idle journal changed'):
                    self.run_stage()
                self.assertEqual(self.puts(), [self.child_key, self.overlay_key] +
                                 (self.entries if drift_at == self.index.manifest_key else []))
                self.assertFalse(self.binding_file.exists())
        self.configure(self.fixture.value, self.fixture.approved, self.fixture.observed)
        self.index.before_put = lambda key: self.client.objects.pop(self.child_key)
        with self.assertRaisesRegex(ValueError, 'child staging pin missing'):
            self.run_stage()
        self.assertEqual(self.puts(), [self.child_key, self.overlay_key])

    def test_source_checked_at_index_send_boundary(self):
        def drift(key):
            if key == self.entries[0]:
                self.source = {**self.source, 'revision': 'f' * 40}

        self.index.before_put = drift
        with self.assertRaisesRegex(ValueError, 'live CCRD source does not match'):
            self.run_stage()
        self.assertEqual(self.puts(), [self.child_key, self.overlay_key])
        self.assertFalse(self.binding_file.exists())

    def test_approval_rechecked_between_pin_and_overlay(self):
        def prove():
            if self.puts():
                return replace(self.barrier, approvals=replace(self.approvals, description_sha256='0' * 64))
            return self.prove()
        with self.assertRaisesRegex(ValueError, 'approvals changed'):
            self.run_stage(prove_parent=prove)
        self.assertEqual(self.puts(), [self.child_key])
        self.assertFalse(self.binding_file.exists())

    def test_unconfirmed_put_stops_and_repeat_cannot_send_again(self):
        for fail_at in (self.child_key, self.overlay_key, self.entries[1], self.index.manifest_key):
            with self.subTest(fail_at=fail_at):
                self.configure(self.fixture.value, self.fixture.approved, self.fixture.observed)

                def lost(key, raw):
                    if key == fail_at:
                        raise TimeoutError('synthetic lost write, absent on inspection')
                    self.client.objects[key] = raw
                    return {'ResponseMetadata': {'HTTPStatusCode': 200, 'RetryAttempts': 0}}

                self.client.on_put = lost
                order = [self.child_key, self.overlay_key, *self.entries, self.index.manifest_key]
                with self.assertRaises(transport.WriteOutcomeUnknown) as caught:
                    self.run_stage()
                self.assertEqual(caught.exception.key, fail_at)
                self.assertFalse(caught.exception.exact_readback)
                self.assertEqual(self.puts(), order[:order.index(fail_at) + 1])
                before = self.puts()
                with self.assertRaises(ValueError):
                    subject.observe(**self.args())
                # Fresh raw adapters, but the earlier claim is durable in the
                # caller's fake. Neither absence nor a partial stage clears it.
                with self.assertRaisesRegex(ValueError, 'already claimed'):
                    self.run_stage()
                self.assertEqual(self.puts(), before)
                self.assertFalse(self.binding_file.exists())

    def test_lost_responses_with_exact_readback_must_stop(self):
        for fail_at in (self.child_key, self.overlay_key, self.entries[0], self.index.manifest_key):
            with self.subTest(fail_at=fail_at):
                self.configure(self.fixture.value, self.fixture.approved, self.fixture.observed)
                order = [self.child_key, self.overlay_key, *self.entries, self.index.manifest_key]

                def lost_after_write(key, raw):
                    self.client.objects[key] = raw
                    if key == fail_at:
                        raise TimeoutError('synthetic response lost after commit')
                    return {'ResponseMetadata': {'HTTPStatusCode': 200, 'RetryAttempts': 0}}

                self.client.on_put = lost_after_write
                with self.assertRaises(transport.WriteOutcomeUnknown) as caught:
                    self.run_stage()
                self.assertEqual(caught.exception.key, fail_at)
                self.assertTrue(caught.exception.exact_readback)
                self.assertEqual(self.puts(), order[:order.index(fail_at) + 1])
                pos = self.client.log.index(('PutObject', fail_at))
                self.assertEqual(self.client.log[pos + 1:], [('GetObject', fail_at)])
                self.assertFalse(self.binding_file.exists())
                if fail_at == self.index.manifest_key:
                    self.assertEqual(subject.observe(**self.args()).observation, self.obs)
                else:
                    with self.assertRaises(ValueError):
                        subject.observe(**self.args())
                    with self.assertRaisesRegex(ValueError, 'already claimed'):
                        self.run_stage()
                self.assertEqual(self.puts(), order[:order.index(fail_at) + 1])

    def test_missing_or_conflicting_archive_targets_stop_before_claim_or_root(self):
        self.assertIsNone(self.approvals.archive_copy_sha256)
        for entry in self.archives:
            key = entry['target']
            prior = self.client.objects.pop(key)
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, 'missing archive-copy target'):
                self.run_stage()
            self.client.objects[key] = b'x' * len(prior)
            with self.assertRaisesRegex(ValueError, 'stored member differs'):
                self.run_stage()
            self.client.objects[key] = prior
        self.assertEqual(self.puts(), [])
        self.assertFalse(self.claims)
        self.assertFalse(self.binding_file.exists())

    def test_final_closure_reread_detects_post_manifest_drift(self):
        for key in (self.parent_key, self.parent_manifest_key, self.archive_key, self.overlay_key, self.entries[0]):
            with self.subTest(lost_during_readback=key):
                self.configure(self.fixture.value, self.fixture.approved, self.fixture.observed)

                def write_then_lose(target, raw):
                    self.client.objects[target] = raw
                    if target == self.index.manifest_key:
                        self.client.objects.pop(key)
                    return {'ResponseMetadata': {'HTTPStatusCode': 200, 'RetryAttempts': 0}}

                self.client.on_put = write_then_lose
                with self.assertRaisesRegex(ValueError, 'pin missing|stored member missing'):
                    self.run_stage()
                self.assertEqual(self.puts()[-1], self.index.manifest_key)
                self.assertFalse(self.binding_file.exists())

    def test_legacy_index_writer_does_not_silently_pass_preflight(self):
        from scripts import ccrd_stage_objects as legacy
        with self.assertRaisesRegex(ValueError, 'guarded single-PUT methods'):
            self.run_stage(index_store=legacy.S3Store(generation=self.index.generation, store=self.backend))
        self.assertFalse(self.puts())
        self.assertFalse(self.claims)

    def test_foreign_output_is_never_replaced(self):
        self.binding_file.write_bytes(b'foreign output')
        with self.assertRaisesRegex(ValueError, 'binding file differs'):
            self.run_stage()
        self.assertEqual(self.binding_file.read_bytes(), b'foreign output')
        self.assertFalse(self.puts())


if __name__ == '__main__':
    unittest.main()
