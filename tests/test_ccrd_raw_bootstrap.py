"""Offline first cutover with an unchanged index and zero pointer writes."""
import json
import unittest
from unittest.mock import patch

from scripts import ccrd_raw_bootstrap as bootstrap
from tests import test_ccrd_raw_bootstrap_pin as fixtures


PARENT, CHILD, OTHER, TREE = ('1' * 40, '2' * 40, '3' * 40, '4' * 40)
ETAG = '"incumbent"'


class Hub:
    def __init__(self, prepared, events):
        self.prepared = prepared
        self.events = events
        self.active = PARENT
        self.running = ('RUNNING', PARENT)
        self.compact = dict(parent_revision=PARENT, revision=CHILD, tree=TREE, files=86)
        self.files = {PARENT: {bootstrap.space.ACTIVATION: prepared.index_activation},
                      CHILD: {bootstrap.space.ACTIVATION: prepared.index_activation,
                              bootstrap.RAW_PATH: prepared.raw_activation}}
        self.raw_witness = True
        self.ocr_witness = True

    def head(self):
        return self.active

    def runtime(self):
        return self.running

    def tree_identity(self, revision):
        if revision != CHILD:
            raise AssertionError('unexpected tree lookup')
        return self.compact

    def read_exact(self, revision, path, limit):
        raw = self.files[revision][path]
        if len(raw) > limit:
            raise ValueError('over limit')
        return raw

    def raw_absent(self, revision):
        return self.raw_witness and bootstrap.RAW_PATH not in self.files[revision]

    def ocr_disabled(self, revision):
        return self.ocr_witness and 'data/ocr-release.json' not in self.files[revision]

    def promote(self, *, parent_revision, revision):
        if self.active != parent_revision or revision != CHILD:
            raise AssertionError('unguarded commit')
        self.events.append('promote')
        self.active = revision
        return revision


class Pointer:
    def __init__(self, manifest):
        self.raw = manifest
        self.etag = ETAG

    def read_for_update(self):
        return self.raw, self.etag

    def compare_and_swap(self, **_):
        raise AssertionError('bootstrap can never mutate current.json')


class Store:
    def __init__(self, prepared, events):
        self.prepared = prepared
        self.events = events
        self.root = None
        raw_keys = dict(prepared.artifacts)
        self.members = {path: dict(bytes=size, sha256=sha) for path, size, sha, _ in prepared.members
                        if path not in raw_keys}

    def inspect(self, path):
        return self.members.get(path)

    def read_pin(self):
        self.events.append('read-pin')
        return self.root

    def create_pin(self, *, before_create):
        before_create()
        self.events.append('create-pin')
        self.root = self.prepared.pin_bytes
        return 'created'

    def create_object(self, path, *, before_create):
        before_create()
        if self.root != self.prepared.pin_bytes:
            raise AssertionError('creation before pin')
        self.events.append(('create', path))
        self.members[path] = bootstrap._identity(dict(self.prepared.artifacts)[path])
        return 'created'


class BootstrapTests(unittest.TestCase):
    def setUp(self):
        seed = fixtures.BootstrapPinTests()
        self.addCleanup(seed.doCleanups)
        seed.setUp()
        self.seed = seed
        self.events = []
        self.prepared = self.prepare(seed.args)
        self.hub = Hub(self.prepared, self.events)
        self.store = Store(self.prepared, self.events)
        self.pointer = Pointer(self.prepared.index_manifest)
        self.plan = bootstrap.make_plan(self.prepared, **self.hub.compact, pointer_etag=ETAG)
        self.sha = fixtures.digest(self.plan)
        self.kwargs = dict(approved_plan_sha256=self.sha, hub=self.hub, pointer_store=self.pointer, store=self.store)
        self.claims = set()

    def prepare(self, args, overlay=None):
        return bootstrap.prepare(index_activation=args['incumbent_index_activation'],
                                 index_manifest=args['incumbent_index_manifest'],
                                 raw_activation=args['bootstrap_raw_activation'], archive=self.seed.archive,
                                 manifest=self.seed.raw_manifest, base_metadata=self.seed.base_metadata, overlay=overlay,
                                 **{k: args[k] for k in self.seed.approvals()})

    def install_transport(self):
        # Build exact synthetic incumbent bodies for the real pin-bound S3
        # adapter (the older fake above only models declared identities).
        from tests.test_ccrd_raw_stage_store import Backend
        args = self.seed.snapshots(overlay=self.seed.base)
        manifest = json.loads(args['incumbent_index_manifest'])
        backend = Backend()
        client = backend.client
        for ref in [*manifest['databases'].values(), *manifest['metadata'], *manifest['archives']]:
            body = ref['path'].encode()
            ref.update(bootstrap._identity(body))
            if ref['path'].startswith('indexes/newspapers/'):
                ref['path'] = f"indexes/newspapers/{ref['source']}/{ref['sha256']}.sqlite3"
            client.objects[ref['path']] = body
        manifest['base_metadata_sha256'] = next(ref['sha256'] for ref in manifest['metadata']
                                                if ref['path'].endswith('/data/search_data.json.gz'))
        args = self.seed.bind(manifest, json.loads(args['bootstrap_raw_activation']))
        self.prepared = self.prepare(args, overlay=self.seed.base)
        client.objects[json.loads(self.prepared.index_activation)['path']] = self.prepared.index_manifest
        self.events = []
        self.hub = Hub(self.prepared, self.events)
        self.pointer = Pointer(self.prepared.index_manifest)
        self.store = self.prepared.store(s3=backend)
        self.plan = bootstrap.make_plan(self.prepared, **self.hub.compact, pointer_etag=ETAG)
        self.sha = fixtures.digest(self.plan)
        self.kwargs = dict(approved_plan_sha256=self.sha, hub=self.hub, pointer_store=self.pointer, store=self.store)
        return backend

    def claim(self, sha):
        if sha in self.claims:
            return False
        self.claims.add(sha)
        return True

    def stage(self, check_writers=lambda: True, **changes):
        return bootstrap.stage(self.prepared, self.plan, git=self.hub, check_writers=check_writers,
                               **{**self.kwargs, **changes})

    def dispatch(self, promote=None, check_writers=lambda: True):
        return bootstrap.apply_once(self.prepared, self.plan, git=self.hub, check_writers=check_writers,
                                    claim_once=self.claim, promote=promote or self.hub.promote, **self.kwargs)

    def observe(self, get=None):
        return bootstrap.observe(self.prepared, self.plan, get_consumer=get or self.get, **self.kwargs)

    def get(self, url, _limit):
        self.events.append(url)
        if url.endswith('/api/download/CW:0'):
            return self.seed.base
        if not url.endswith('/api/index-status'):
            raise AssertionError('unexpected HTTP check')
        p = json.loads(self.plan)
        names = sorted(bootstrap.consumer.SOURCES)
        bucket = {key: p[key] for key in ('generation', 'index_manifest_sha256', 'raw_activation_sha256',
                                         'base_metadata_sha256')}
        return bootstrap.lifecycle.canonical(dict(ready=True, state='ready', loaded_sources=names, building_sources=[],
                                                  ocr_release=None, bucket=dict(bucket, sources=names, state='ready',
                                                                                source='space-activation', pointer_error=None)))

    def test_pin_first_then_no_pointer_or_journal_mutation_and_public_receipt(self):
        result = self.stage()
        self.assertFalse(result['pointer_written'])
        self.assertFalse(result['space_written'])
        sequence = [e for e in self.events if e == 'create-pin' or isinstance(e, tuple)]
        self.assertEqual(sequence, ['create-pin', *[('create', key) for key, _ in self.prepared.artifacts]])
        self.assertIn('read-pin', self.events[self.events.index('create-pin') + 1:self.events.index(sequence[1])])
        self.assertIsNone(self.observe())
        self.assertEqual(self.dispatch()['revision'], CHILD)
        with self.assertRaisesRegex(ValueError, 'not the approved exact child'):
            self.observe()
        self.hub.running = ('RUNNING_BUILDING', PARENT)
        with self.assertRaises(bootstrap.recovery.RuntimePending):
            self.observe()
        self.hub.running = ('RUNNING', CHILD)
        raw = self.observe()
        self.assertEqual(sum(url.endswith('/api/index-status') for url in self.events if isinstance(url, str)), 2)
        receipt = bootstrap.read_receipt(raw, approved_receipt_sha256=fixtures.digest(raw), prepared=self.prepared,
                                         plan_raw=self.plan, approved_plan_sha256=self.sha)
        self.assertEqual(receipt['kind'], bootstrap.RECEIPT_KIND)
        self.assertEqual(receipt['pin'], result['pin'])
        self.assertEqual(receipt['pointer_etag'], ETAG)
        self.assertEqual(self.pointer.read_for_update(), (self.prepared.index_manifest, ETAG))
        self.assertEqual(self.events.count('promote'), 1)
        with self.assertRaisesRegex(ValueError, 'receipt differs'):
            bootstrap.read_receipt(raw + b' ', approved_receipt_sha256=fixtures.digest(raw + b' '), prepared=self.prepared,
                                   plan_raw=self.plan, approved_plan_sha256=self.sha)

    def test_actual_transport_acknowledged_bootstrap_and_existing_read_only(self):
        client = self.install_transport().client
        result = self.stage()
        order = [self.prepared.pin_path, *dict(self.prepared.artifacts)]
        self.assertEqual([put['Key'] for put in client.puts], order)
        self.assertEqual(result['pin_result'], 'created')
        self.assertEqual(result['raw_objects'], dict.fromkeys(order[1:], 'created'))
        for key in order:
            pos = client.log.index(('PutObject', key))
            self.assertEqual(client.log[pos + 1], ('GetObject', key))
        again = self.stage()
        self.assertEqual(again['pin_result'], 'verified-existing')
        self.assertEqual(again['raw_objects'], dict.fromkeys(order[1:], 'verified-existing'))
        self.assertEqual(client.put_wire_attempts, len(order))
        self.assertEqual(self.pointer.read_for_update(), (self.prepared.index_manifest, ETAG))
        self.assertTrue(all(body.closed for body in client.streams))

    def test_actual_transport_unknown_write_stops_bootstrap_even_with_exact_readback(self):
        from tests.test_ccrd_raw_stage_store import S3Error
        # Pin and each artifact in turn. No further GET/PUT or staging receipt
        # on an uncertain response, even if the full closure is already exact.
        for position in range(5):
            for mode in ('lost-before', 'lost-after', 'conflict', 'ambiguous', 'denied'):
                with self.subTest(position=position, mode=mode):
                    client = self.install_transport().client
                    order = [self.prepared.pin_path, *dict(self.prepared.artifacts)]
                    target = order[position]

                    def put(key, raw):
                        if key == target:
                            if mode == 'denied':
                                raise S3Error('AccessDenied', 403)
                            if mode != 'lost-before':
                                client.objects[key] = raw
                            if mode == 'ambiguous':
                                return {}
                            if mode == 'conflict':
                                raise S3Error('PreconditionFailed', 412)
                            raise TimeoutError('synthetic lost response')
                        client.objects[key] = raw
                        return {'ResponseMetadata': {'HTTPStatusCode': 200, 'RetryAttempts': 0}}

                    client.on_put = put
                    with self.assertRaises(S3Error if mode == 'denied' else bootstrap.transport.WriteOutcomeUnknown) as caught:
                        self.stage()
                    self.assertEqual([put['Key'] for put in client.puts], order[:position + 1])
                    self.assertEqual(client.put_wire_attempts, position + 1)
                    pos = client.log.index(('PutObject', target))
                    self.assertEqual(client.log[pos + 1:], [] if mode == 'denied' else [('GetObject', target)])
                    if mode != 'denied':
                        self.assertEqual(caught.exception.key, target)
                        self.assertEqual(caught.exception.exact_readback, mode != 'lost-before')
                    self.assertFalse(self.claims)
                    self.assertNotIn('promote', self.events)
                    before = list(client.log)
                    with self.assertRaises(bootstrap.transport.WriteOutcomeUnknown):
                        self.store.create_pin(before_create=self.fail)
                    self.assertEqual(client.log, before)
                    # Recovery is observational, even if the final artifact
                    # landed. There is no further staging attempt or cutover.
                    if position == len(order) - 1 and mode in ('lost-after', 'conflict', 'ambiguous'):
                        bootstrap._closure(self.store, self.prepared)
                    else:
                        with self.assertRaises(ValueError):
                            bootstrap._closure(self.store, self.prepared)
                    self.assertEqual(client.put_wire_attempts, position + 1)
                    self.assertTrue(all(body.closed for body in client.streams))

    def test_actual_transport_guard_and_preflight_failures_do_not_write(self):
        back = self.install_transport()
        error = RuntimeError('synthetic preflight failure')
        with patch.object(back, 'failure', error), self.assertRaises(RuntimeError) as caught:
            self.stage()
        self.assertIs(caught.exception, error)
        self.assertFalse(back.client.log)
        checks = iter((True, False))
        with self.assertRaisesRegex(ValueError, 'checks refused bootstrap staging'):
            self.stage(check_writers=lambda: next(checks))
        self.assertEqual(back.client.log[-1], ('GetObject', self.prepared.pin_path))
        self.assertFalse(back.client.puts)

    def test_unconfirmed_create_result_from_compatible_store_also_stops(self):
        with patch.object(self.store, 'create_pin', return_value='verified-after-uncertain-response'):
            with self.assertRaises(bootstrap.transport.WriteOutcomeUnknown):
                self.stage()
        self.assertFalse(self.events)
        self.store.root = self.prepared.pin_bytes
        with patch.object(self.store, 'create_object', return_value='verified-after-uncertain-response'), \
                self.assertRaises(bootstrap.transport.WriteOutcomeUnknown) as caught:
            self.stage()
        self.assertEqual(caught.exception.key, self.prepared.artifacts[0][0])
        self.assertEqual(self.events.count('create-pin'), 1)
        self.assertFalse(any(isinstance(e, tuple) for e in self.events))

    def test_unresolved_dispatch_that_committed_observe_only(self):
        self.stage()
        def lost_reply(**kwargs):
            self.hub.promote(**kwargs)
            raise TimeoutError()
        with self.assertRaises(bootstrap.ObservationRequired):
            self.dispatch(lost_reply)
        with self.assertRaises(ValueError):
            self.dispatch()
        self.hub.running = ('RUNNING', CHILD)
        self.assertIsNotNone(self.observe())
        self.assertEqual(self.events.count('promote'), 1)

    def test_unresolved_dispatch_still_on_parent_cannot_reuse_claim(self):
        self.stage()
        with self.assertRaises(bootstrap.ObservationRequired):
            self.dispatch(lambda **_: None)
        self.assertIsNone(self.observe())
        with self.assertRaisesRegex(ValueError, 'already claimed'):
            self.dispatch()
        self.assertNotIn('promote', self.events)
        self.assertEqual(self.store.root, self.prepared.pin_bytes)

    def test_protects_before_any_raw_put_on_missing_pin_or_bad_head(self):
        with patch.object(self.store, 'create_pin', return_value='created'):
            with self.assertRaisesRegex(ValueError, 'exact retained pin'):
                self.stage()
        self.hub.raw_witness = False
        with self.assertRaisesRegex(ValueError, 'raw absence'):
            self.stage()
        self.hub.raw_witness = True
        self.pointer.etag = '"drift"'
        with self.assertRaisesRegex(ValueError, 'ETag changed'):
            self.stage()
        self.pointer.etag = ETAG
        with self.assertRaisesRegex(ValueError, 'checks refused'):
            self.stage(check_writers=lambda: False)
        self.assertFalse(any(isinstance(e, tuple) or e == 'create-pin' for e in self.events))

    def test_rejects_forged_tree_plan_pin_missing_member_and_foreign_revision(self):
        with self.assertRaisesRegex(ValueError, 'exact approval'):
            self.stage(approved_plan_sha256='a' * 64)
        with patch.dict(self.hub.compact, tree=OTHER):
            with self.assertRaisesRegex(ValueError, 'Git identity differs'):
                self.stage()
        self.stage()
        self.store.root = b'foreign pin'
        with self.assertRaisesRegex(ValueError, 'exact retained pin'):
            self.dispatch()
        self.store.root = self.prepared.pin_bytes
        missing = next(iter(self.store.members))
        del self.store.members[missing]
        with self.assertRaisesRegex(ValueError, 'closure incomplete'):
            self.dispatch()
        self.hub.active = OTHER
        with self.assertRaisesRegex(ValueError, 'neither the incumbent'):
            self.observe()
        self.assertFalse(self.claims)

    def test_child_runtime_must_actually_serve_exact_raw_and_bracket_pointer(self):
        self.stage()
        self.dispatch()
        self.hub.running = ('RUNNING', CHILD)
        def stale(url, limit):
            raw = self.get(url, limit)
            return raw.replace(self.prepared.identities.release_sha256.encode(), b'0' * 64)
        with self.assertRaisesRegex(ValueError, 'raw_activation_sha256 differs'):
            self.observe(stale)
        def drift(url, limit):
            if '/api/download/' in url:
                self.pointer.etag = '"after"'
            return self.get(url, limit)
        with self.assertRaisesRegex(ValueError, 'ETag changed'):
            self.observe(drift)

    def test_overlay_does_not_excuse_wrong_identity_of_baseline_original(self):
        args = self.seed.snapshots(overlay=self.seed.base)
        args['base_cw0'] = bootstrap._identity(b'wrong base')
        with self.assertRaisesRegex(ValueError, 'approved base CW:0 differs'):
            self.prepare(args, overlay=self.seed.base)


if __name__ == '__main__':
    unittest.main()
