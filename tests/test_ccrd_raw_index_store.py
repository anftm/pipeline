"""Offline index transport tests using the raw bucket fake and actual CW stage."""
import copy
from contextlib import contextmanager
from dataclasses import replace
from io import BytesIO
import json
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from scripts import ccrd_raw_index_store as index
from scripts import ccrd_raw_stage_store as transport
from scripts import ccrd_raw_successor_stage as successor
from tests import test_ccrd_raw_stage_store as sdk
from tests import test_ccrd_raw_successor_stage as staging

identity = staging.identity


class IndexStoreTests(unittest.TestCase):
    def setUp(self):
        # Reuse the synthetic, fully bound parent/child and its local files.
        fixture = staging.SuccessorStageTests()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        self.fixture = fixture
        self.plan = json.loads(fixture.candidate.plan)
        self.raw = fixture.candidate.index_manifest
        self.key = fixture.index.manifest_key
        self.cw = next(item for item in self.plan['objects'] if item['kind'] == 'CW database')
        self.expected = {k: self.cw[k] for k in ('bytes', 'sha256')}
        self.path = fixture.cw_file
        self.archives = fixture.archives
        self.archive = self.archives[0]
        prefix = f"generations/{self.plan['identity']['parent_generation']}/"
        self.archive_path = fixture.parent_root / self.archive['source_path'].removeprefix(prefix)
        # Deliberately supplied test approval, separate from stage setup.
        self.copy_sha = staging.digest(staging.canonical(self.archives))
        self.client, self.backend = fixture.client, fixture.backend
        self.client.objects['current.json'] = fixture.parent.pointer

    def adapter(self, **changes):
        return index.S3Store(**{**dict(plan=self.plan, store=self.backend), **changes})

    def guard(self):
        self.client.log.append(('guard', None))

    def member(self, adapter, **changes):
        return adapter.create_member_once(**{**dict(key=self.cw['target'], path=self.path,
                                                     expected=self.expected, before_create=self.guard), **changes})

    def copy_archive(self, adapter, **changes):
        return adapter.create_archive_copy_once(**{**dict(key=self.archive['target'], path=self.archive_path,
                                                           expected={k: self.archive[k] for k in ('bytes', 'sha256')},
                                                           approved_archive_copy_sha256=self.copy_sha,
                                                           before_create=self.guard), **changes})

    def install(self, *, archives_present=True, approved_copies=False):
        for entry in self.archives:
            key = entry['target']
            if archives_present:
                self.client.objects[key] = self.fixture.fixture.objects[key]
            else:
                self.client.objects.pop(key, None)
        if approved_copies:
            self.fixture.approvals = replace(self.fixture.approvals, archive_copy_sha256=self.copy_sha)
            self.fixture.barrier = replace(self.fixture.barrier, approvals=self.fixture.approvals)
        self.fixture.index = self.adapter()
        return self.fixture.index

    def reset_stage(self, *, archives_present=True, approved_copies=False):
        f = self.fixture
        f.configure(f.fixture.value, f.fixture.approved, f.fixture.observed)
        self.client, self.backend = f.client, f.backend
        self.client.objects['current.json'] = f.parent.pointer
        self.install(archives_present=archives_present, approved_copies=approved_copies)

    def test_snapshot_and_guard_before_single_member_and_manifest_put(self):
        store = self.adapter()
        original = self.path.read_bytes()

        def guard():
            # A guard can itself perform exact GETs through the same client.
            self.assertEqual(store.parent_pointer(), self.fixture.parent.pointer)
            self.path.write_bytes(b'changed after body preparation')
            self.guard()

        self.member(store, before_create=guard)
        store.create_manifest_once(self.raw, before_create=self.guard)
        self.assertEqual(self.client.log, [('GetObject', 'current.json'), ('guard', None),
                                           ('PutObject', self.cw['target']), ('guard', None), ('PutObject', self.key)])
        self.assertEqual(self.client.puts, [dict(Bucket='ccrd-index', Key=key, IfNoneMatch='*', Body=body,
                                                 ContentLength=len(body), ContentType=kind)
                                           for key, body, kind in ((self.cw['target'], original, 'application/octet-stream'),
                                                                   (self.key, self.raw, 'application/json'))])
        self.assertEqual(store.read_manifest(), self.raw)
        self.assertEqual(self.client.put_wire_attempts, 2)
        self.assertTrue(all(body.closed for body in self.client.streams))
        self.assertEqual(self.client.meta.events.handlers, {})

    def test_only_exact_plan_targets_identities_and_canonical_manifest(self):
        store = self.adapter()
        prefix = f"generations/{self.plan['generation']}/"
        forbidden = ['current.json', self.key, self.fixture.parent_key, self.fixture.overlay_key,
                     self.fixture.parent_manifest_key, self.cw['source_path'], prefix + 'data/not-in-plan.json',
                     prefix + '../CW.sqlite3', prefix + 'CCRD.sqlite3']
        forbidden += [item['target'] for item in self.plan['objects'] if item['kind'] == 'archive']
        forbidden += [ref['path'] for ref in self.plan['identity']['preserved_databases'].values()]
        for key in forbidden:
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.member(store, key=key, before_create=self.fail)
        for expected in ({**self.expected, 'bytes': self.expected['bytes'] + 1},
                         {**self.expected, 'bytes': float(self.expected['bytes'])},
                         {**self.expected, 'bytes': True}, {**self.expected, 'sha256': '0' * 64},
                         {**self.expected, 'extra': 1}):
            with self.subTest(expected=expected), self.assertRaises(ValueError):
                self.member(store, expected=expected, before_create=self.fail)
        for raw in (self.raw + b' ', bytearray(self.raw), self.fixture.parent.pointer):
            with self.subTest(size=len(raw)), self.assertRaises(ValueError):
                store.create_manifest_once(raw, before_create=self.fail)
        self.assertEqual(self.client.log, [])
        for name in ('create', 'create_manifest', 'put_object', 'delete', 'list_files', 'put_bytes'):
            self.assertFalse(hasattr(store, name))

    def test_invalid_plan_or_mutated_input_cannot_expand_writer(self):
        for mutate in (lambda p: p['objects'][0].update(target='current.json'),
                       lambda p: p['objects'][0].update(sha256='0' * 64),
                       lambda p: p['objects'].pop(),
                       lambda p: p['objects'][0].update(kind='CW database'),
                       lambda p: p.update(manifest_sha256='0' * 64)):
            bad = copy.deepcopy(self.plan)
            mutate(bad)
            with self.assertRaises(ValueError):
                self.adapter(plan=bad)
        with patch.object(index.objects, 'MAX_BYTES', 1), self.assertRaises(ValueError):
            self.adapter()
        with patch.object(index.manifests, 'MAX_MANIFEST', len(self.raw) - 1), self.assertRaises(ValueError):
            self.adapter()
        # Even if a plan's caller mutates it later, the local authority is
        # the validated snapshot, not the changed dictionaries.
        plan = copy.deepcopy(self.plan)
        store = self.adapter(plan=plan)
        plan['objects'].clear()
        plan['manifest'].clear()
        self.member(store)
        store.create_manifest_once(self.raw, before_create=self.guard)
        self.assertEqual(self.client.objects[self.cw['target']], self.path.read_bytes())
        self.assertEqual(self.client.objects[self.key], self.raw)

    def test_changed_or_nonregular_local_input_never_calls_guard(self):
        store = self.adapter()
        raw = self.path.read_bytes()
        for data in (raw + b'x', b'x' * len(raw)):
            self.path.write_bytes(data)
            with self.assertRaises(transport.IntegrityError):
                self.member(store, before_create=self.fail)
        self.path.write_bytes(raw)
        link = self.path.parent / 'link'
        link.symlink_to(self.path)
        for path in (link, self.path.parent):
            with self.subTest(path=path.name), self.assertRaises((OSError, transport.IntegrityError)):
                self.member(store, path=path, before_create=self.fail)
        self.assertEqual(self.client.log, [])

    def test_guard_failure_is_not_a_put_or_an_absence_read(self):
        for manifest in (False, True):
            for returns_false in (False, True):
                with self.subTest(manifest=manifest, returns_false=returns_false):
                    store = self.adapter()
                    refusal = ValueError('synthetic guard refusal')

                    def guard():
                        self.guard()
                        if returns_false:
                            return False
                        raise refusal

                    self.client.log.clear()
                    create = (lambda: store.create_manifest_once(self.raw, before_create=guard)) if manifest else (
                        lambda: self.member(store, before_create=guard))
                    with self.assertRaises(RuntimeError if returns_false else ValueError) as caught:
                        create()
                    if not returns_false:
                        self.assertIs(caught.exception, refusal)
                    self.assertEqual(self.client.log, [('guard', None)])
        self.assertFalse(self.client.puts)

    def test_preflight_rejects_wrong_bucket_retries_and_missing_sdk_condition(self):
        for attr, value in (('location', ('wrong', 'bucket')), ('failure', RuntimeError('synthetic missing client'))):
            with self.subTest(attr=attr), patch.object(self.backend, attr, value), self.assertRaises((ValueError, RuntimeError)):
                self.member(self.adapter(), before_create=self.fail)
        with patch.dict(self.client.meta.config.retries, total_max_attempts=2), self.assertRaisesRegex(RuntimeError, 'single-attempt'):
            self.member(self.adapter(), before_create=self.fail)
        self.client.members.clear()
        with self.assertRaisesRegex(RuntimeError, 'conditional PutObject support'):
            self.adapter().preflight()
        self.assertEqual(self.client.log, [])

    def test_default_configuration_is_single_attempt_without_constructing_real_sdk(self):
        # botocore need not be installed in the offline verification venv.
        config, original = Mock(), Mock()
        self.backend._config = original
        modules = {'botocore': SimpleNamespace(), 'botocore.config': SimpleNamespace(Config=config)}
        with patch.dict(sys.modules, modules), patch.object(index, 'S3BucketStore', return_value=self.backend) as factory:
            self.adapter(store=None).preflight()
        factory.assert_called_once_with()
        config.assert_called_once_with(retries={'mode': 'standard', 'total_max_attempts': 1},
                                       request_checksum_calculation='when_required',
                                       response_checksum_validation='when_required')
        original.merge.assert_called_once_with(config.return_value)
        self.assertIs(self.backend._config, original.merge.return_value)
        self.assertEqual(self.client.log, [])

    def test_reads_require_whole_exact_bytes_and_close_stale_or_malformed_bodies(self):
        store = self.adapter()
        self.assertIsNone(store.read_manifest())
        self.client.objects[self.key] = self.raw
        for key, data, read in ((self.key, self.raw, store.read_manifest),
                                ('current.json', self.fixture.parent.pointer, store.parent_pointer)):
            self.assertEqual(read(), data)
            for observed in ((data, None), (data, 0), (data, True), (data, len(data) - 1),
                             (data[:-1], len(data)), (data + b'x', len(data)), (b'x' * len(data), len(data))):
                with self.subTest(key=key, length=observed[1]), self.assertRaises(transport.IntegrityError):
                    self.client.observations[key] = observed
                    read()
                self.assertTrue(self.client.streams[-1].closed)
        self.assertEqual(self.client.meta.events.handlers, {})
        self.assertFalse(self.client.puts)

    def test_manifest_read_loops_until_eof_not_a_single_body_read(self):
        class Fragmented(BytesIO):
            def read(self, amount):
                return super().read(min(amount, 19))

        body = Fragmented(self.raw)

        def get(*, Bucket, Key):
            self.client.send('GetObject', Bucket, Key)
            return {'Body': body, 'ContentLength': len(self.raw)}

        with patch.object(self.client, 'get_object', side_effect=get):
            self.assertEqual(self.adapter().read_manifest(), self.raw)
        self.assertTrue(body.closed)

    def test_only_exact_key_get_not_wrong_bucket_or_unknown_is_absence(self):
        store = self.adapter()
        for error in (sdk.S3Error('NoSuchBucket', 404), sdk.S3Error('AccessDenied', 404),
                      sdk.S3Error('AccessDenied', 403), sdk.S3Error('NoSuchKey', 500),
                      sdk.S3Error(None, 404), TimeoutError('synthetic timeout'), OSError('synthetic I/O error')):
            self.client.observations[self.key] = error
            self.client.observations['current.json'] = error
            for read in (store.read_manifest, store.parent_pointer):
                with self.subTest(error=type(error)), self.assertRaises(type(error)) as caught:
                    read()
                self.assertIs(caught.exception, error)
        self.client.observations[self.key] = sdk.S3Error('NoSuchKey', 404)
        self.client.observations['current.json'] = sdk.S3Error('NoSuchKey', 404)
        self.assertIsNone(store.read_manifest())
        with self.assertRaises(transport.IntegrityError):
            store.parent_pointer()
        self.client.log.clear()
        # An exception before any observed GET is not an object observation.
        error = sdk.S3Error('NoSuchKey', 404)
        with patch.object(self.backend, 'failure', error), self.assertRaises(sdk.S3Error):
            self.adapter().read_manifest()
        with patch.object(self.client, 'get_object', side_effect=error), self.assertRaises(sdk.S3Error):
            store.read_manifest()
        self.assertEqual(self.client.log, [])
        self.assertFalse(self.client.puts)

    def test_wire_guard_blocks_redirect_nested_discovery_resend_or_missing_condition(self):
        for scenario in ('resend', 'nested', 'redirect', 'condition', 'no-send'):
            with self.subTest(scenario=scenario):
                self.backend = sdk.Backend()
                self.client = self.backend.client
                store = self.adapter()
                self.client.extra_request = {'resend': 'PutObject', 'nested': 'HeadBucket'}.get(scenario)
                if scenario == 'condition':
                    self.client.condition = b''
                if scenario == 'redirect':
                    send = self.client.send
                    self.client.send = lambda operation, bucket, key: send(operation, bucket, key + '.redirect')
                if scenario == 'no-send':
                    self.client.put_object = lambda **_: {'ResponseMetadata': {'HTTPStatusCode': 200, 'RetryAttempts': 0}}
                with self.assertRaises(transport.WriteOutcomeUnknown) as caught:
                    self.member(store)
                self.assertEqual(caught.exception.key, self.cw['target'])
                self.assertEqual(self.client.put_wire_attempts, int(scenario in ('resend', 'nested')))
                self.assertEqual(self.client.meta.events.handlers, {})
                self.assertTrue(all(op in ('guard', 'PutObject') for op, _ in self.client.log))
                before = list(self.client.log)
                with self.assertRaises(transport.WriteOutcomeUnknown):
                    self.member(store, before_create=self.fail)
                self.assertEqual(self.client.log, before)

    def test_put_exceptions_are_left_for_stage_exact_readback_without_replay(self):
        for outcome in (TimeoutError('synthetic lost response'), sdk.S3Error('PreconditionFailed', 412),
                        sdk.S3Error('AccessDenied', 403), sdk.S3Error('NotImplemented', 501), {}):
            for key in (self.cw['target'], self.key):
                with self.subTest(outcome=type(outcome), key=key):
                    self.backend = sdk.Backend()
                    self.client = self.backend.client
                    store = self.adapter()

                    def put(_key, _raw):
                        if isinstance(outcome, Exception):
                            raise outcome
                        return outcome

                    self.client.on_put = put
                    create = (lambda **kw: self.member(store, **kw)) if key != self.key else (
                        lambda **kw: store.create_manifest_once(self.raw, **kw))
                    with self.assertRaises(transport.WriteOutcomeUnknown) as caught:
                        create(before_create=self.guard)
                    self.assertEqual(caught.exception.key, key)
                    self.assertEqual(self.client.log, [('guard', None), ('PutObject', key)])
                    # A failed attempt stops the adapter, not just that key.
                    for other in (lambda: self.member(store, before_create=self.fail),
                                  lambda: store.create_manifest_once(self.raw, before_create=self.fail),
                                  lambda: self.copy_archive(store, before_create=self.fail)):
                        with self.assertRaises(transport.WriteOutcomeUnknown) as caught:
                            other()
                        self.assertEqual(caught.exception.key, key)
                    self.assertEqual(self.client.log, [('guard', None), ('PutObject', key)])
                    self.assertEqual(self.client.put_wire_attempts, 1)

    def test_successor_owns_full_readback_for_acknowledged_creates(self):
        self.install()
        result = self.fixture.run_stage()
        expected = [self.fixture.child_key, self.fixture.overlay_key,
                    *(entry['target'] for entry in self.plan['objects'] if entry['kind'] != 'archive'), self.key]
        self.assertEqual(self.fixture.puts(), expected)
        self.assertEqual(len(expected), self.client.put_wire_attempts)
        self.assertEqual(result.observation, self.fixture.obs)
        self.assertEqual(result.raw_binding_file.read_bytes(), self.fixture.candidate.binding)
        for key in expected:
            position = self.client.log.index(('PutObject', key))
            self.assertEqual(self.client.log[position + 1], ('GetObject', key))
        # A subsequent observation and an already-complete stage are read-only.
        self.assertEqual(successor.observe(**self.fixture.args()), result)
        self.assertEqual(self.fixture.run_stage(claim_once=lambda _: self.fail('unexpected claim')), result)
        self.assertEqual(self.fixture.puts(), expected)
        self.assertTrue(all(body.closed for body in self.client.streams))

    def test_exact_readback_after_uncertain_put_stops_actual_successor(self):
        # The last manifest may already be exact; this is still not an
        # acknowledged staging invocation. Only observe may validate it.
        for which in ('pin', 'overlay', 'metadata', 'CW', 'manifest', 'archive'):
            for outcome in (TimeoutError('synthetic lost response'), sdk.S3Error('PreconditionFailed', 412),
                            sdk.S3Error('ConditionalRequestConflict', 409), {},
                            {'ResponseMetadata': {'HTTPStatusCode': 200, 'RetryAttempts': 1}},
                            {'ResponseMetadata': {'HTTPStatusCode': 200, 'RetryAttempts': False}}):
                with self.subTest(which=which, outcome=outcome):
                    f = self.fixture
                    self.reset_stage(archives_present=which != 'archive', approved_copies=which == 'archive')
                    target = {'pin': f.child_key, 'overlay': f.overlay_key, 'metadata': f.entries[0],
                              'CW': self.cw['target'], 'manifest': self.key, 'archive': self.archive['target']}[which]

                    def put(key, raw):
                        self.client.objects[key] = raw
                        if key == target:
                            if isinstance(outcome, Exception):
                                raise outcome
                            return outcome
                        return {'ResponseMetadata': {'HTTPStatusCode': 200, 'RetryAttempts': 0}}

                    self.client.on_put = put
                    with self.assertRaises(transport.WriteOutcomeUnknown) as caught:
                        f.run_stage()
                    self.assertEqual(caught.exception.key, target)
                    self.assertTrue(caught.exception.exact_readback)
                    pos = self.client.log.index(('PutObject', target))
                    self.assertEqual(self.client.log[pos + 1:], [('GetObject', target)])
                    order = [f.child_key, f.overlay_key,
                             *(entry['target'] for entry in self.plan['objects']
                               if which == 'archive' or entry['kind'] != 'archive'), self.key]
                    before = order[:order.index(target) + 1]
                    self.assertEqual(f.puts(), before)
                    self.assertEqual(self.client.put_wire_attempts, len(before))
                    self.assertEqual(f.claims, {f.approvals.binding_sha256})
                    self.assertFalse(f.binding_file.exists())
                    if which == 'manifest':
                        self.assertEqual(successor.observe(**f.args()).observation, f.obs)
                        f.binding_file.unlink()  # Only this test's private temporary output.
                    else:
                        with self.assertRaises(ValueError):
                            successor.observe(**f.args())
                        f.index = self.adapter()
                        with self.assertRaisesRegex(ValueError, 'already claimed'):
                            f.run_stage()
                    self.assertEqual(f.puts(), before)
                    self.assertTrue(all(body.closed for body in self.client.streams))

    def test_missing_or_mismatched_readback_stops_stage_after_one_exact_get(self):
        # Test the two exception-reconciliation paths against actual SDK-fake
        # reads, including an acknowledged PUT that still cannot be verified.
        for which, mode in ((which, mode) for which in ('metadata', 'CW', 'manifest', 'archive')
                            for mode in ('lost-missing', 'ack-mismatch', 'read-denied', 'read-unknown', 'put-denied')):
            with self.subTest(which=which, mode=mode):
                f = self.fixture
                self.reset_stage(archives_present=which != 'archive', approved_copies=which == 'archive')
                target = {'metadata': f.entries[0], 'CW': self.cw['target'], 'manifest': self.key,
                          'archive': self.archive['target']}[which]

                def put(key, raw):
                    if key != target:
                        self.client.objects[key] = raw
                    elif mode == 'ack-mismatch':
                        self.client.objects[key] = b'x' * len(raw)
                    elif mode == 'read-denied':
                        self.client.observations[key] = sdk.S3Error('AccessDenied', 403)
                        raise TimeoutError('synthetic lost response')
                    elif mode == 'read-unknown':
                        self.client.observations[key] = TimeoutError('synthetic lost readback')
                    elif mode == 'put-denied':
                        raise sdk.S3Error('AccessDenied', 403)
                    else:
                        raise TimeoutError('synthetic lost response')
                    return {'ResponseMetadata': {'HTTPStatusCode': 200, 'RetryAttempts': 0}}

                self.client.on_put = put
                with self.assertRaises(transport.WriteOutcomeUnknown) as caught:
                    f.run_stage()
                self.assertEqual(caught.exception.key, target)
                self.assertFalse(caught.exception.exact_readback)
                pos = self.client.log.index(('PutObject', target))
                self.assertEqual(self.client.log[pos + 1:], [('GetObject', target)])
                self.assertEqual(f.puts().count(target), 1)
                self.assertFalse(f.binding_file.exists())
                before = f.puts()
                with self.assertRaises((ValueError, sdk.S3Error, TimeoutError)):
                    successor.observe(**f.args())
                # A new adapter after a now-absent key is not a new durable
                # stage authorization, even if the uncertain PUT never landed.
                self.client.observations.pop(target, None)
                f.index = self.adapter()
                with self.assertRaises(ValueError):
                    f.run_stage()
                self.assertEqual(f.puts(), before)

    def test_stage_refuses_source_drift_after_body_preparation_even_if_target_is_exact(self):
        f = self.fixture
        snapshot = transport._verified_body
        for target in (f.entries[0], self.key):
            with self.subTest(target=target):
                self.reset_stage()

                @contextmanager
                def drift(source, size, sha):
                    with snapshot(source, size, sha) as body:
                        if (target == self.key and source == self.raw
                                or target != self.key and type(source) is not bytes):
                            # The target appears exact during a failed guard.
                            # Legacy reconciliation must not hide the refusal.
                            self.client.objects[target] = self.raw if target == self.key else f.fixture.objects[target]
                            f.source = {**f.source, 'revision': 'f' * 40}
                            self.client.log.append(('drift', target))
                        yield body

                with patch.object(transport, '_verified_body', drift), self.assertRaisesRegex(ValueError, 'live CCRD source'):
                    f.run_stage()
                expected = [f.child_key, f.overlay_key, *(f.entries if target == self.key else [])]
                self.assertEqual(f.puts(), expected)
                self.assertEqual(self.client.log[-1], ('drift', target))  # No exception-reconciliation GET.
                self.assertFalse(f.binding_file.exists())

    def test_index_preflight_failure_stops_before_claim(self):
        self.install()
        error = RuntimeError('synthetic index preflight failure')
        with patch.object(self.fixture.index, 'preflight', side_effect=error), self.assertRaises(RuntimeError) as caught:
            self.fixture.run_stage()
        self.assertIs(caught.exception, error)
        self.assertEqual(self.client.log, [('barrier', None)])
        self.assertFalse(self.fixture.claims)
        self.assertFalse(self.fixture.puts())

    def test_copy_approval_is_independent_and_does_not_expand_member_writer(self):
        self.install(archives_present=False)
        self.assertEqual(index.archive_copy_sha256(self.plan), self.copy_sha)
        for approval in (None, False, '0' * 64, self.copy_sha.upper(), self.fixture.approvals.plan_sha256):
            with self.subTest(approval=approval), self.assertRaisesRegex(ValueError, 'archive-copy approval'):
                self.copy_archive(self.fixture.index, approved_archive_copy_sha256=approval, before_create=self.fail)
        forbidden = ['current.json', self.key, self.cw['target'], self.fixture.parent_key, self.fixture.overlay_key,
                     self.archive['source_path'], self.archive['target'].replace('-1976.', '-1977.'),
                     self.archive['target'] + '/..']
        for key in forbidden:
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, 'yearly archive-copy target'):
                self.copy_archive(self.fixture.index, key=key, before_create=self.fail)
        with self.assertRaisesRegex(ValueError, 'not an approved CW/metadata target'):
            self.fixture.index.create_member_once(self.archive['target'], self.archive_path,
                                                   identity(self.archive_path.read_bytes()), before_create=self.fail)
        self.assertEqual(self.client.log, [])
        for approval in ('0' * 64, self.fixture.approvals.plan_sha256):
            approved = replace(self.fixture.approvals, archive_copy_sha256=approval)
            with self.assertRaisesRegex(ValueError, 'archive-copy approval differs'):
                self.fixture.run_stage(approvals=approved, prove_parent=lambda: replace(self.fixture.barrier, approvals=approved))
        self.assertFalse(self.fixture.claims)
        self.assertFalse(self.fixture.puts())

    def test_archive_plan_rejects_nonparent_or_nonmatching_paths(self):
        for changes in ({'source': 'candidate'}, {'source_path': 'current.json'},
                        {'source_path': self.archives[1]['source_path']},
                        {'source_path': self.archive['target']}, {'source_path': self.archive['source_path'] + '/..'}):
            bad = copy.deepcopy(self.plan)
            next(entry for entry in bad['objects'] if entry['target'] == self.archive['target']).update(changes)
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, 'archive-copy source or target'):
                self.adapter(plan=bad)
        bad = copy.deepcopy(self.plan)
        archive = bad['manifest']['archives'][0]
        target = archive['path']
        archive['path'] = target + '.tmp'
        next(entry for entry in bad['objects'] if entry['target'] == target)['target'] = archive['path']
        bad['manifest_sha256'] = staging.digest(staging.canonical(bad['manifest']))
        with self.assertRaisesRegex(ValueError, 'yearly archive identity'):
            self.adapter(plan=bad)
        self.assertEqual(self.client.log, [])

    def test_archive_copy_requires_exact_remote_parent_and_local_snapshot(self):
        store = self.install(archives_present=False)
        source = self.archive['source_path']
        original = self.client.objects[source]
        for raw in (None, b'x' * len(original), original + b'x'):
            with self.subTest(raw=raw):
                if raw is None:
                    self.client.objects.pop(source, None)
                else:
                    self.client.objects[source] = raw
                self.client.log.clear()
                with self.assertRaises(transport.IntegrityError):
                    self.copy_archive(store, before_create=self.fail)
                self.assertEqual(self.client.log, [('GetObject', 'current.json'), ('GetObject', source)])
        self.client.objects[source] = original
        self.client.objects['current.json'] = self.fixture.parent.pointer + b' '
        self.client.log.clear()
        with self.assertRaisesRegex(transport.IntegrityError, 'live parent pointer'):
            self.copy_archive(store, before_create=self.fail)
        self.assertEqual(self.client.log, [('GetObject', 'current.json')])
        self.client.objects['current.json'] = self.fixture.parent.pointer
        self.archive_path.write_bytes(b'x' * len(original))
        self.client.log.clear()
        with self.assertRaises(transport.IntegrityError):
            self.copy_archive(store, before_create=self.fail)
        self.assertEqual(self.client.log, [])
        self.assertFalse(self.client.puts)
        self.archive_path.write_bytes(original)

        def guard():
            self.archive_path.write_bytes(b'changed after snapshot')
            self.guard()

        self.copy_archive(store, before_create=guard)
        self.assertEqual(self.client.log, [('GetObject', 'current.json'), ('GetObject', source),
                                           ('guard', None), ('PutObject', self.archive['target'])])
        self.assertEqual(self.client.puts, [dict(Bucket='ccrd-index', Key=self.archive['target'], IfNoneMatch='*',
                                                 ContentLength=len(original), ContentType='application/octet-stream',
                                                 Body=original)])
        self.assertEqual(self.client.objects[source], original)
        self.assertTrue(all(body.closed for body in self.client.streams))

    def test_approved_copy_scope_still_requires_parent_members_and_writer_exclusion(self):
        f = self.fixture
        self.install(archives_present=False, approved_copies=True)
        source = self.archive['source_path']
        original = self.client.objects[source]
        for raw in (None, b'x' * len(original)):
            if raw is None:
                self.client.objects.pop(source)
            else:
                self.client.objects[source] = raw
            with self.assertRaisesRegex(ValueError, 'stored member missing|stored member differs'):
                f.run_stage()
            self.assertFalse(f.claims)
            self.assertFalse(f.puts())
        self.client.objects[source] = original
        with self.assertRaisesRegex(ValueError, 'fresh authoritative'):
            f.run_stage(prove_parent=lambda: replace(f.barrier, writers_and_gc_coordinated=False))
        self.assertFalse(f.claims)
        self.assertFalse(f.puts())

    def test_archive_scope_rechecked_at_copy_boundary(self):
        f = self.fixture
        self.install(archives_present=False, approved_copies=True)
        snapshot = transport._verified_body

        @contextmanager
        def drift(source, size, sha):
            with snapshot(source, size, sha) as body:
                if source == self.archive_path:
                    f.barrier = replace(f.barrier, approvals=replace(f.approvals, archive_copy_sha256=None))
                    # Even exact bytes now appearing may not hide the refusal.
                    self.client.objects[self.archive['target']] = f.fixture.objects[self.archive['target']]
                    self.client.log.append(('drift', self.archive['target']))
                yield body

        with patch.object(transport, '_verified_body', drift), self.assertRaisesRegex(ValueError, 'approvals changed'):
            f.run_stage()
        self.assertEqual(f.puts(), [f.child_key, f.overlay_key,
                                   *(entry['target'] for entry in self.plan['objects'] if entry['kind'] == 'metadata')])
        self.assertEqual(self.client.log[-4:], [('drift', self.archive['target']), ('GetObject', 'current.json'),
                                                ('GetObject', self.archive['source_path']), ('barrier', None)])
        # No readback of the refused target or further writes is permitted.
        self.assertFalse(f.binding_file.exists())

    def test_separately_approved_archive_copies_stage_pin_first_then_full_readback(self):
        f = self.fixture
        self.install(archives_present=False, approved_copies=True)
        original = dict(self.client.objects)
        result = f.run_stage()
        order = [f.child_key, f.overlay_key, *(entry['target'] for entry in self.plan['objects']), self.key]
        self.assertEqual(f.puts(), order)
        self.assertEqual(self.client.put_wire_attempts, len(order))
        self.assertEqual(f.claims, {f.approvals.binding_sha256})
        self.assertEqual(result.observation, f.obs)
        for entry in self.archives:
            source, target = entry['source_path'], entry['target']
            pos = self.client.log.index(('PutObject', target))
            self.assertIn(('GetObject', source), self.client.log[:pos])
            self.assertEqual(self.client.log[pos - 1], ('GetObject', f.child_key))
            self.assertEqual(self.client.log[pos + 1], ('GetObject', target))
            self.assertEqual(self.client.objects[target], original[source])
        self.assertEqual({key: self.client.objects[key] for key in original}, original)
        self.assertEqual(successor.observe(**f.args()), result)
        self.assertEqual(f.puts(), order)
        self.assertTrue(all(body.closed for body in self.client.streams))

    def test_current_plan_missing_archive_copy_is_fail_closed_not_a_new_authority(self):
        self.install(archives_present=False)
        with self.assertRaisesRegex(ValueError, 'missing archive-copy target without separate approval'):
            self.fixture.run_stage()
        self.assertEqual(self.fixture.puts(), [])
        self.assertFalse(self.fixture.claims)
        self.assertNotIn(self.fixture.child_key, self.client.objects)
        self.assertNotIn(self.fixture.overlay_key, self.client.objects)
        self.assertFalse(self.fixture.binding_file.exists())


if __name__ == '__main__':
    unittest.main()
