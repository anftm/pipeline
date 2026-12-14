"""Pin-first staging, strict journal/pointer transport and dual-pin dispatch.

Dedicated fake SDK clients share one bucket. Their event hooks exercise the
adapters' signed-send guards; nothing is sent to S3 or Hub. Only the staging
claim uses local SQLite. Space, HTTP and external admission are test doubles.
"""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import json
from types import SimpleNamespace
import unittest

from scripts import ccrd_consumer_inspection as consumer
from scripts import ccrd_lifecycle as lifecycle
from scripts import ccrd_raw_index_store as index_store
from scripts import ccrd_raw_publication_store as journal_store
from scripts import ccrd_raw_stage_store as raw_store
from scripts import ccrd_raw_successor_stage as stage
from scripts import ccrd_space_activation as space
from scripts import ccrd_transaction as tx
from scripts import reader_gc_graph as graph
from tests import test_ccrd_raw_publication_coordinator as fixture
from tests import test_ccrd_raw_publication_store as sdk
from tests.test_ccrd_raw_journal_restart import RestartStore
from tests.test_reader_gc_graph import MemoryStore


class Composed(fixture.Rehearsal):
    def __init__(self, test, *, archives_present=True, approve_copies=False):
        super().__init__(test, unchanged=True)
        p = self.fixture.observed
        self.trace = []
        self.fault = None
        self.bucket = {ref['path']: (self.objects[ref['path']], '"seed"') for ref in
                       lifecycle.references(json.loads(p.parent_pin), json.loads(self.bound)['parent_pin']['path'])}
        self.bucket[self.parent_key] = p.parent_pin, '"seed"'
        self.bucket[fixture.POINTER] = p.parent_index_manifest, self.parent_etag
        self.store = self.pointer = self.journal()

        plan = self.fixture.candidate
        self.archive_entries = [entry for entry in plan['objects'] if entry['kind'] == 'archive']
        if archives_present:
            for entry in self.archive_entries:
                self.bucket[entry['target']] = self.bucket[entry['source_path']]
        self.overlay_key = json.loads(p.child_raw_activation)['overlay']['path']
        self.child_key = json.loads(self.bound)['child_pin']['path']
        self.manifest_key = json.loads(p.child_index_activation)['path']
        self.stage_parent = stage.Parent(self.parent, self.parent_key, p.parent_pin, p.parent_index_manifest,
                                         self.parent_etag, None, p.parent_index_activation, p.parent_raw_activation)
        self.stage_candidate = stage.Candidate(self.bound, self.description, fixture.canonical(plan),
                                               p.child_raw_activation, p.child_index_activation, p.child_index_manifest,
                                               p.base_archive, p.base_manifest, p.base_metadata,
                                               p.parent_overlay, p.child_overlay)
        a = self.approvals
        self.stage_approvals = stage.Approvals(a.binding_sha256, a.description_sha256,
                                             fixture.digest(self.stage_candidate.plan), a.base_manifest_sha256,
                                             a.base_cw0_bytes, a.base_cw0_sha256,
                                             index_store.archive_copy_sha256(plan) if approve_copies else None)
        self.index = index_store.S3Store(plan=plan, store=self.backend())
        self.binding_file = self.path.parent / 'raw-binding.json'
        self.claims = RestartStore(self.path.parent / 'staging-claim.sqlite3')
        parent_root = self.path.parent / 'parent'
        child_root = self.fixture.root
        cw_file = self.path.parent / 'candidate-CW.sqlite3'
        prefix = f"generations/{plan['identity']['parent_generation']}/"
        for entry in plan['objects']:
            root = parent_root if entry['source'] == 'parent' else child_root
            path = cw_file if entry['kind'] == 'CW database' else root / entry['source_path'].removeprefix(prefix)
            raw = self.objects[entry['target']]
            if path.exists():
                test.assertEqual(path.read_bytes(), raw)
            else:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(raw)
        self.authoritative_args = dict(candidate=self.stage_candidate, parent=self.stage_parent,
                                       approvals=self.stage_approvals, prove_parent=self.prove_stage_parent,
                                       raw_store_factory=lambda **kwargs: raw_store.S3Store(store=self.backend(), **kwargs),
                                       index_store=self.index, binding_file=self.binding_file)
        self.stage_args = dict(parent_root=parent_root, candidate_root=child_root, candidate_cw=cw_file,
                               capture=lambda: dict(self.capture), observe_consumer=self.parent_consumer,
                               claim_once=self.claim_once)

    @property
    def parent_key(self):
        return json.loads(self.bound)['parent_pin']['path']

    def backend(self):
        backend = sdk.Backend()
        client = backend.client
        client.objects = self.bucket
        native_send = client.send

        def send(operation, args):
            assert args['Bucket'] == 'ccrd-index'
            request = native_send(operation, args)
            self.trace.append((operation, args['Key'], dict(request.headers)))
            return request

        def reply(args, commit):
            key, body = args['Key'], args['Body']
            # The staging transports supply a sealed private spool to the SDK.
            # Read it only after the mock signed request hook accepted the send.
            raw = body if type(body) is bytes else body.read()
            assert args['ContentLength'] == len(raw)
            args['Body'] = raw
            mode = self.fault[1] if self.fault is not None and key == self.fault[0] else None
            if mode == 'before':
                raise TimeoutError('synthetic response lost before write')
            if mode == 'conflict':
                self.bucket[key] = raw, '"competing-fixture-write"'
                raise sdk.S3Error('ConditionalRequestConflict', 409, operation='PutObject')
            ack = commit()
            if mode == 'after':
                raise TimeoutError('synthetic response lost after write')
            if mode == 'ambiguous':
                return {**ack, 'ResponseMetadata': {'HTTPStatusCode': 200}}
            return ack

        client.send, client.on_put = send, reply
        return backend

    def journal(self):
        return journal_store.S3Store(store=self.backend())

    def restart(self):
        self.store = self.pointer = self.journal()  # new handle, same fixture bucket
        return self.coordinator(), tx.load_raw(self.store)

    def immutable(self, key, limit):
        raw = self.bucket.get(key, (None, None))[0]
        if raw is not None and len(raw) > limit:
            raise ValueError('fixture immutable read exceeds limit')
        return raw

    def inspect(self, key):
        # Use the actual pin-bound streaming adapter, on its own client.
        parent_pinned, child_pinned = self.pins
        try:
            return parent_pinned.inspect(key)
        except ValueError as error:
            if type(error) is not ValueError or str(error) != 'CCRD key is not in the approved closure':
                raise
        return child_pinned.inspect(key)

    def prove_stage_parent(self):
        p = self.stage_parent
        assert tx.load(self.store) is None
        assert self.pointer.read_for_update() == (p.pointer, p.pointer_etag)
        assert (self.revision, self.stage, self.runtime_revision or self.revision) == (p.space_revision, 'RUNNING', p.space_revision)
        assert self.space_file(p.space_revision, space.ACTIVATION, space.MAX_ACTIVATION) == p.index_activation
        assert self.space_file(p.space_revision, space.RAW_ACTIVATION, space.raw_release.MAX_ACTIVATION) == p.raw_activation
        return stage.Barrier(p, self.stage_approvals, True)  # exclusion is synthetic

    def parent_consumer(self):
        p = self.stage_parent
        raw = json.loads(p.raw_activation)
        return consumer.observe_raw(expected_generation=json.loads(p.pointer)['generation'],
                                    expected_raw_activation_sha256=fixture.digest(p.raw_activation),
                                    expected_index_manifest_sha256=fixture.digest(p.pointer),
                                    expected_base_metadata_sha256=raw['base_metadata']['sha256'],
                                    expected_text=fixture.identity(self.seed.base), get=self.public)

    def claim_once(self, digest):
        self.trace.append(('claim', digest, {}))
        self.claims.put('claim', digest.encode('ascii'), label='claim')
        return True

    def stage_successor(self):
        return stage.stage(**self.authoritative_args, **self.stage_args)

    def bind_staged(self, staged):
        obs = staged.observation
        self.pins = []
        for key, raw in ((self.parent_key, obs.parent_pin), (self.child_key, obs.child_pin)):
            refs = lifecycle.references(json.loads(raw), key)
            self.pins.append(raw_store.S3Store(store=self.backend(), pin_path=key, pin_bytes=raw, refs=refs, artifacts={}))
        store = SimpleNamespace(parent_pointer=self.index.parent_pointer, read_manifest=self.index.read_manifest,
                                inspect=self.inspect, inspect_preserved=self.inspect)
        c = self.coordinator()
        raw_context = replace(self.fixture.context, observe=lambda: obs)
        plan = space.plan(self.stage_parent.pointer, self.fixture.candidate, self.fixture.description,
                          api=self, space_revision=self.parent, store=store, get=c._get,
                          capture=self.stage_args['capture'], observe=self.parent_consumer,
                          current_manifest=self.immutable(json.loads(obs.parent_index_activation)['path'], space.raw_release.MAX_INDEX),
                          candidate_manifest=self.index.read_manifest(), raw_context=raw_context)
        return c, plan

    @property
    def puts(self):
        return [(key, headers) for op, key, headers in self.trace if op == 'PutObject']


class RawPublicationCompositionTests(unittest.TestCase):
    def staged(self, **kwargs):
        world = Composed(self, **kwargs)
        staged = world.stage_successor()
        self.assertEqual(staged.raw_binding_file.read_bytes(), world.bound)
        self.assertEqual(staged.raw_binding_sha256, world.approvals.binding_sha256)
        c, plan = world.bind_staged(staged)
        self.assertEqual(plan, world.plan)  # independently approved fixture plan
        self.assertEqual(world.pointer.read_for_update(), (world.seed.parent_manifest, world.parent_etag))
        self.assertEqual(world.store.read_head(), (None, None))
        return world, c

    def assert_retained(self, w, terminal):
        def qualified(refs):
            return {(ref['bucket'], ref['path']) for ref in refs}

        bucket = lifecycle.BUCKET
        memory = MemoryStore()
        memory.objects[bucket] = {key: raw for key, (raw, _) in w.bucket.items()}
        reader = graph.ReferenceGraph(memory)
        for name, files in memory.objects.items():
            reader.set_inventory(name, set(files))
        intent_key = tx._intent_key(terminal.record['transaction'], terminal.record['durable_intent_sha256'])
        root = (bucket, intent_key)
        # Start from just the durable intent. Do not seed the graph with the
        # pins or current.json: that would hide a missing edge from this root.
        intent = reader.load(root)
        self.assertEqual(intent, json.loads(w.store.read_intent(intent_key)))
        reader.process(root, intent)
        with ThreadPoolExecutor(max_workers=1) as pool:
            reader.drain(pool)

        direct = reader.direct[root]
        for manifest in (w.seed.parent_manifest, w.candidate):
            index = json.loads(manifest)
            self.assertTrue(qualified(lifecycle.references(index, 'current.json')) <= direct)
        self.assertIn((bucket, w.manifest_key), direct)
        binding = json.loads(w.bound)
        for side in ('parent_pin', 'child_pin'):
            approved = binding[side]
            pin = (bucket, approved['path'])
            self.assertIn(pin, direct)
            self.assertIn(pin, reader.seen)
            for field in ('bytes', 'sha256'):
                self.assertEqual(reader.expected_resources[pin][field], approved[field])
            exact = json.loads(memory.read_bytes(*pin))
            self.assertEqual(reader.direct[pin], qualified(lifecycle.references(exact, approved['path'])))
        parent_manifest = (bucket, json.loads(w.stage_parent.index_activation)['path'])
        self.assertIn(parent_manifest, reader.direct[(bucket, w.parent_key)])
        self.assertIn((bucket, w.overlay_key), reader.direct[(bucket, w.child_key)])
        self.assertFalse(reader.deferred)
        self.assertFalse(reader.unreadable)
        # The retained v1 roots still block collection. The v2 report-only
        # verifier cannot authorize collection either.
        self.assertEqual(reader.blockers,
                         {'raw staging pin member verification is report-only; collection remains blocked'})
        for key, ref in reader.expected_resources.items():
            self.assertEqual(fixture.identity(memory.read_bytes(*key)),
                             {field: ref[field] for field in ('bytes', 'sha256')})

    def test_stage_archive_copy_requires_separate_approval_before_any_claim(self):
        w = Composed(self, archives_present=False)
        self.assertTrue(w.archive_entries)
        with self.assertRaisesRegex(ValueError, 'without separate approval'):
            w.stage_successor()
        self.assertEqual(w.claims.get('claim'), (None, None))
        self.assertFalse(w.puts)
        self.assertFalse(w.binding_file.exists())

    def test_stage_with_exact_archive_copy_then_complete_dual_pin_publication(self):
        w, c = self.staged(archives_present=False, approve_copies=True)
        targets = [entry['target'] for entry in w.fixture.candidate['objects']]
        self.assertEqual([key for key, _ in w.puts], [w.child_key, w.overlay_key, *targets, w.manifest_key])
        claim_at = next(i for i, item in enumerate(w.trace) if item[0] == 'claim')
        self.assertLess(claim_at, next(i for i, item in enumerate(w.trace) if item[0] == 'PutObject'))
        for entry in w.archive_entries:
            self.assertEqual(w.bucket[entry['target']][0], w.bucket[entry['source_path']][0])
        self.assertTrue(all(headers.get('If-None-Match') == b'*' for _, headers in w.puts))
        self.assertEqual(RestartStore(w.claims.path).get('claim')[0], w.approvals.binding_sha256.encode('ascii'))
        w.trace.clear()
        claim = c.dispatch_pointer(c.start_pointer(w.space_verified(c)))
        c, reopened = w.restart()
        self.assertEqual(reopened, claim)
        obs = c.inspect_pointer(reopened)
        self.assertEqual(obs['status'], 'candidate')
        done = c.complete(c.record_pointer(reopened, etag=obs['etag']))
        self.assertEqual((done.record['state'], tx.audit_raw(w.store, done)), ('complete', 8))
        self.assertEqual(w.files[fixture.CHILD], w.fixture.candidate_files)
        self.assert_retained(w, done)
        equal_puts = [(key, h) for key, h in w.puts if key == fixture.POINTER]
        self.assertEqual([h['If-Match'] for _, h in equal_puts], [w.parent_etag.encode('ascii')])
        self.assertEqual(w.pointer.read_for_update(), (w.candidate, done.record['pointer_etag']))
        self.assertTrue(all(key in {fixture.POINTER, tx.HEAD} or key.startswith(tx.ROOT) for key, _ in w.puts))

    def test_exact_candidate_restore_never_mutates_pointer_or_retained_objects(self):
        w, c = self.staged()
        w.trace.clear()
        planned = c.start_restore(c.start_pointer(w.space_verified(c)))
        sent = c.dispatch_restore(planned)
        c, reopened = w.restart()
        self.assertEqual(reopened, sent.checkpoint)
        self.assertEqual(c.inspect_restore(reopened)['status'], 'restored-child')
        done = c.record_restore(reopened, revision=sent.revision)
        self.assertEqual((done.record['state'], tx.audit_raw(w.store, done)), ('rolled-back', 8))
        self.assertEqual(w.files[fixture.RESTORED], w.fixture.parent_files)
        self.assertNotIn(fixture.UNCHANGED, w.diff(fixture.CHILD, fixture.RESTORED))
        self.assertEqual(w.pointer.read_for_update(), (w.seed.parent_manifest, w.parent_etag))
        self.assert_retained(w, done)
        self.assertTrue(all(key == tx.HEAD or key.startswith(tx.ROOT) for key, _ in w.puts))

    def test_stage_unknown_write_stops_after_one_exact_key_read_even_when_present(self):
        for name, mode in (('child_key', 'after'), ('overlay_key', 'before'),
                           ('member_key', 'conflict'), ('manifest_key', 'ambiguous')):
            with self.subTest(write=name, fault=mode):
                w = Composed(self)
                member = next(x['target'] for x in w.fixture.candidate['objects'] if x['kind'] == 'CW database')
                key = member if name == 'member_key' else getattr(w, name)
                w.fault = (key, mode)
                with self.assertRaises(raw_store.WriteOutcomeUnknown) as error:
                    w.stage_successor()
                e = error.exception
                self.assertEqual((e.key, e.exact_readback), (key, mode != 'before'))
                attempt = max(i for i, item in enumerate(w.trace) if item[:2] == ('PutObject', key))
                self.assertEqual([entry[:2] for entry in w.trace[attempt:]], [('PutObject', key), ('GetObject', key)])
                self.assertEqual([k for k, _ in w.puts].count(key), 1)
                self.assertFalse(w.binding_file.exists())
                if name == 'manifest_key':
                    staged = stage.observe(**w.authoritative_args)
                    self.assertEqual(staged.raw_binding_file.read_bytes(), w.bound)
                else:
                    with self.assertRaises(ValueError):
                        stage.observe(**w.authoritative_args)
                self.assertEqual([k for k, _ in w.puts].count(key), 1)
                self.assertEqual(w.store.read_head(), (None, None))

    def test_uncertain_journal_claim_head_never_dispatches_from_matching_readback(self):
        for mode in ('before', 'after', 'ambiguous', 'conflict'):
            with self.subTest(fault=mode):
                w, c = self.staged()
                started = w.space_intent(c)
                w.trace.clear()
                w.fault = (tx.HEAD, mode)
                with self.assertRaises((journal_store.WriteOutcomeUnknown, journal_store.WriteRefused)):
                    w.dispatch_space(c, started)
                self.assertFalse(w.commits)
                self.assertEqual([key for key, _ in w.puts][-1], tx.HEAD)
                self.assertEqual([entry[:2] for entry in w.trace[-2:]], [('PutObject', tx.HEAD), ('GetObject', tx.HEAD)])
                self.assertEqual(len(w.puts), 2)  # immutable claim record + one head CAS
                c2, checkpoint = w.restart()
                self.assertEqual(c2.inspect_space(checkpoint)['status'], 'parent')
                if mode == 'before':
                    self.assertEqual(checkpoint, started)
                else:
                    self.assertEqual(checkpoint.record['state'], 'space-claimed')
                    with self.assertRaisesRegex(ValueError, 'state'):
                        w.dispatch_space(c2, checkpoint)
                self.assertEqual(len(w.puts), 2)
                self.assertFalse(w.commits)

    def test_pointer_unknown_needs_separately_admitted_exact_settlement(self):
        w, c = self.staged()
        planned = c.start_pointer(w.space_verified(c))
        w.trace.clear()
        w.fault = (fixture.POINTER, 'after')
        with self.assertRaisesRegex(RuntimeError, 'pointer dispatch not confirmed'):
            c.dispatch_pointer(planned)
        self.assertEqual([entry[:2] for entry in w.trace[-2:]],
                         [('PutObject', fixture.POINTER), ('GetObject', fixture.POINTER)])
        c, current = w.restart()
        observed = c.inspect_pointer(current)
        self.assertEqual(observed['status'], 'candidate')
        self.assertEqual(current.record['state'], 'pointer-claimed')
        w.permit = lambda *_a, **_k: False
        with self.assertRaisesRegex(ValueError, 'admission refused'):
            c.record_pointer(current, etag=observed['etag'])
        for op in (c.dispatch_pointer, c.start_restore):
            with self.assertRaisesRegex(ValueError, 'state'):
                op(current)
        self.assertEqual([key for key, _ in w.puts].count(fixture.POINTER), 1)
        self.assertEqual(len(w.puts), 3)  # claim record, head CAS, pointer CAS
        w.permit = lambda action, checkpoint, **args: (action, checkpoint, args['pointer_etag']) == (
            'record-pointer', current, observed['etag'])
        self.assertEqual(c.record_pointer(current, etag=observed['etag']).record['state'], 'pointer-verified')
