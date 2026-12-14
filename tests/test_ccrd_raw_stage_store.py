"""Offline conditional transport tests; no SDK, credentials or network required."""
from io import BytesIO
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.parse import quote

from scripts import ccrd_lifecycle as lifecycle
from scripts import ccrd_raw_stage_store as stage
from scripts import ccrd_raw_staging_pin as pin
from scripts import ccrd_staging_plan as planner
from tests import test_ccrd_raw_staging_pin as fixture


class S3Error(Exception):
    def __init__(self, code, status):
        super().__init__('synthetic response')
        self.response = {'Error': {'Code': code}, 'ResponseMetadata': {'HTTPStatusCode': status}}


class Stream(BytesIO):
    def __init__(self, data):
        super().__init__(data)
        self.sizes = []

    def read(self, size):
        assert 0 < size <= 1024 * 1024
        self.sizes.append(size)
        return super().read(size)


class Events:
    def __init__(self):
        self.handlers = {}

    def register_first(self, event, handler):
        assert event not in self.handlers
        self.handlers[event] = handler

    def unregister(self, event, handler):
        assert self.handlers.pop(event) is handler


class Client:
    def __init__(self):
        self.objects, self.log, self.puts, self.streams = {}, [], [], []
        self.observations = {}
        self.on_put = None
        self.put_wire_attempts = 0
        self.extra_request = None
        self.condition = b'*'
        self.members = {'IfNoneMatch': object()}
        self.meta = SimpleNamespace(
            events=Events(), config=SimpleNamespace(retries={'total_max_attempts': 1}),
            service_model=SimpleNamespace(operation_model=self.operation_model))

    def operation_model(self, name):
        assert name == 'PutObject'
        return SimpleNamespace(input_shape=SimpleNamespace(members=self.members))

    def send(self, operation, bucket, key):
        assert bucket == 'ccrd-index'
        request = SimpleNamespace(method=operation[:3].upper(), headers={'If-None-Match': self.condition},
                                  url=f'https://s3.hf.co/vomebook/{bucket}/{quote(key, safe="/")}')
        self.meta.events.handlers['before-send.s3'](request)
        self.log.append((operation, key))

    def get_object(self, *, Bucket, Key):
        self.send('GetObject', Bucket, Key)
        if Key in self.observations:
            observed = self.observations[Key]
            if isinstance(observed, Exception):
                raise observed
            data, length = observed
        else:
            if Key not in self.objects:
                raise S3Error('NoSuchKey', 404)
            data = self.objects[Key]
            length = len(data)
        body = Stream(data)
        self.streams.append(body)
        return {'Body': body, 'ContentLength': length}

    def put_object(self, **kwargs):
        bucket, key = kwargs['Bucket'], kwargs['Key']
        self.send('PutObject', bucket, key)
        self.put_wire_attempts += 1
        data = kwargs['Body'] if type(kwargs['Body']) is bytes else kwargs['Body'].read()
        self.puts.append({**kwargs, 'Body': data})
        if self.extra_request:
            self.send(self.extra_request, bucket, key)  # must abort before a second send
        assert kwargs['IfNoneMatch'] == '*' and kwargs['ContentLength'] == len(data)
        if key in self.objects:
            raise S3Error('PreconditionFailed', 412)
        if self.on_put is not None:
            return self.on_put(key, data)
        self.objects[key] = data
        return {'ResponseMetadata': {'HTTPStatusCode': 200, 'RetryAttempts': 0}}


class Backend:
    def __init__(self):
        self.client = Client()
        self.failure = None
        self.location = ('vomebook', 'ccrd-index')

    def _location(self, bucket):
        assert bucket == pin.BUCKET
        return self.location

    def _client(self, namespace):
        assert namespace == 'vomebook'
        if self.failure is not None:
            raise self.failure
        return self.client


class RawStageStoreTests(unittest.TestCase):
    def setUp(self):
        self.back = Backend()
        self.client = self.back.client
        self.base, self.text = b'reviewed base\n', b'approved overlay\n'
        self.assets = {
            'archive': (b'synthetic zip', 'archives', 'zip'),
            'manifest': (b'synthetic manifest', 'manifests', 'jsonl'),
            'base_metadata': (b'synthetic gzip', 'metadata', 'json.gz'),
            'overlay': (self.text, 'objects', 'txt'),
        }
        self.raw_refs = {name: fixture.raw_ref(*parts) for name, parts in self.assets.items()}
        self.artifacts = {ref['path']: self.assets[name][0] for name, ref in self.raw_refs.items()}
        metadata = self.raw_refs['base_metadata']
        override = patch.object(pin.raw_release, 'BASE_METADATA', (metadata['bytes'], metadata['sha256']))
        override.start()
        self.addCleanup(override.stop)
        self.overlay = self.raw_refs['overlay']['path']
        self.db = b'synthetic newspaper database'
        self.pin_path, self.pin_bytes, self.refs, self.index_bytes, self.db_path = self.bootstrap()

    def activation(self, index):
        return lifecycle.canonical({'version': 1, 'kind': 'ccrd-raw-activation', 'bucket': pin.BUCKET,
                                    'source_commit': pin.SOURCE_COMMIT, 'index_activation': index, **self.raw_refs})

    def bootstrap(self, *, db_bytes=None, cw_bytes=None):
        _, manifest = fixture.index(self.text, planner)
        db_sha = fixture.digest(self.db)
        db_path = f'indexes/newspapers/RMRB/{db_sha}.sqlite3'
        manifest['databases']['RMRB'].update(path=db_path, sha256=db_sha,
                                             bytes=len(self.db) if db_bytes is None else db_bytes)
        if cw_bytes is not None:
            manifest['databases']['CW']['bytes'] = cw_bytes
        index_bytes = lifecycle.canonical(manifest)
        index = fixture.activation(manifest, fixture.digest(index_bytes))
        index_activation = lifecycle.canonical(index)
        raw_activation = self.activation(index)
        approvals = dict(trusted_index_activation_sha256=fixture.digest(index_activation),
                         trusted_index_manifest_sha256=index['sha256'],
                         approved_bootstrap_activation_sha256=fixture.digest(raw_activation),
                         trusted_base_manifest_sha256=self.raw_refs['manifest']['sha256'],
                         base_cw0=fixture.ident(self.base))
        key, raw = pin.make_bootstrap(incumbent_index_activation=index_activation,
                                      incumbent_index_manifest=index_bytes, bootstrap_raw_activation=raw_activation,
                                      **approvals)
        return key, raw, pin.bootstrap_references(raw, path=key, **approvals), index_bytes, db_path

    def adapter(self, **changes):
        args = dict(pin_path=self.pin_path, pin_bytes=self.pin_bytes, refs=self.refs,
                    artifacts=self.artifacts, store=self.back)
        return stage.S3Store(**{**args, **changes})

    def guard(self):
        self.client.log.append(('guard', None))

    def test_bootstrap_exact_pin_then_only_the_four_raw_objects(self):
        store = self.adapter()
        store.preflight()
        self.assertEqual(self.client.log, [])
        self.assertIsNone(store.read_pin())
        self.client.log.clear()
        self.assertEqual(store.create_pin(before_create=self.guard), 'created')
        self.assertEqual(self.client.log, [('GetObject', self.pin_path), ('guard', None),
                                           ('PutObject', self.pin_path), ('GetObject', self.pin_path)])
        for key in self.artifacts:
            with self.subTest(key=key):
                self.client.log.clear()
                self.assertEqual(store.create_object(key, before_create=self.guard), 'created')
                self.assertEqual(self.client.log, [('GetObject', key), ('guard', None),
                                                   ('GetObject', self.pin_path), ('PutObject', key), ('GetObject', key)])
        expected = {self.pin_path: self.pin_bytes, **self.artifacts}
        self.assertEqual(self.client.objects, expected)
        self.assertEqual(self.client.put_wire_attempts, len(expected))
        self.assertEqual(self.client.puts, [dict(Bucket='ccrd-index', Key=k, IfNoneMatch='*', Body=v,
                                                 ContentLength=len(v), ContentType='application/json' if k == self.pin_path
                                                 else 'application/octet-stream') for k, v in expected.items()])
        self.assertEqual(store.create_pin(before_create=self.fail), 'verified-existing')
        self.assertEqual(store.create_object(self.overlay, before_create=self.fail), 'verified-existing')
        self.assertEqual(len(self.client.puts), len(expected))
        self.assertTrue(all(body.closed for body in self.client.streams))
        self.assertEqual(self.client.meta.events.handlers, {})

    def test_update_closure_also_binds_parent_and_candidate_manifests(self):
        _, parent = fixture.index(self.base, planner)
        parent['databases']['RMRB'].update(path=self.db_path, sha256=fixture.digest(self.db), bytes=12 * 1024**3)
        parent['databases']['CW']['bytes'] = 4 * 1024**3
        pointer = lifecycle.canonical(parent)
        desc = fixture.description(pointer, parent, self.base, self.text, planner)
        description = lifecycle.canonical(desc)
        plan = planner.make(pointer, desc)
        parent_index = fixture.activation(parent, fixture.digest(pointer))
        child_index = fixture.activation(plan['manifest'], plan['manifest_sha256'])
        with patch.dict(self.raw_refs, overlay=None):
            parent_raw = self.activation(parent_index)
        child_raw = self.activation(child_index)
        approved = fixture.digest(child_raw)
        key, raw = pin.make(parent_raw_activation=parent_raw, parent_index_pointer=pointer,
                            candidate_raw_activation=child_raw, approved_description=description,
                            parent_activation_sha256=fixture.digest(parent_raw), parent_pointer_sha256=fixture.digest(pointer),
                            approved_child_activation_sha256=approved, approved_description_sha256=fixture.digest(description),
                            trusted_base_manifest_sha256=self.raw_refs['manifest']['sha256'], base_cw0=fixture.ident(self.base))
        refs = pin.references(raw, path=key, approved_child_activation_sha256=approved)
        for limit in ('MAX_INDEX_MEMBER', 'MAX_NEWSPAPER_DATABASE'):
            with self.subTest(limit=limit), patch.object(pin, limit, getattr(pin, limit) - 1), self.assertRaises(ValueError):
                self.adapter(pin_path=key, pin_bytes=raw, refs=refs)
        store = self.adapter(pin_path=key, pin_bytes=raw, refs=refs, artifacts={self.overlay: self.text})
        for index, data in ((parent_index, pointer), (child_index, lifecycle.canonical(plan['manifest']))):
            self.assertIsNone(store.inspect(index['path']))
            self.client.objects[index['path']] = data
            self.assertEqual(store.inspect(index['path']), fixture.ident(data))
            with self.assertRaises(ValueError):
                store.create_object(index['path'], before_create=self.fail)
        self.assertEqual(store.create_pin(before_create=self.guard), 'created')
        self.assertEqual(store.create_object(self.overlay, before_create=self.guard), 'created')
        self.assertEqual([put['Key'] for put in self.client.puts], [key, self.overlay])

    def test_pin_must_be_exact_and_rechecked_after_current_preconditions(self):
        store = self.adapter()
        for pin_data in (None, b' ' * len(self.pin_bytes), self.pin_bytes + b' '):
            with self.subTest(absent=pin_data is None, length=0 if pin_data is None else len(pin_data)):
                if pin_data is not None:
                    self.client.objects[self.pin_path] = pin_data
                    with self.assertRaises(stage.IntegrityError):
                        store.create_pin(before_create=self.fail)
                with self.assertRaises(stage.IntegrityError):
                    store.create_object(self.overlay, before_create=self.guard)
        self.client.objects.pop(self.pin_path)
        with self.assertRaisesRegex(RuntimeError, 'preconditions'):
            store.create_pin(before_create=lambda: False)
        self.assertEqual(self.client.puts, [])
        self.assertEqual(store.create_pin(before_create=self.guard), 'created')

        def drift():
            self.client.objects.pop(self.pin_path)

        with self.assertRaisesRegex(stage.IntegrityError, 'pin is absent'):
            store.create_object(self.overlay, before_create=drift)
        self.assertEqual([put['Key'] for put in self.client.puts], [self.pin_path])
        self.client.objects[self.pin_path] = self.pin_bytes
        with self.assertRaisesRegex(RuntimeError, 'preconditions'):
            store.create_object(self.overlay, before_create=lambda: False)
        self.assertEqual(len(self.client.puts), 1)

    def test_ref_and_artifact_authority_cannot_drift_or_expand(self):
        foreign = fixture.raw_ref(b'not named', 'objects', 'txt')['path']
        changed = {**self.refs[0], 'sha256': 'f' * 64}
        for changes in (dict(pin_path='current.json'), dict(pin_path=self.pin_path + '/..'),
                        dict(pin_path=self.pin_path.upper()), dict(pin_bytes=self.pin_bytes + b' '),
                        dict(pin_bytes=bytearray(self.pin_bytes)),
                        dict(pin_bytes=self.pin_bytes + b' ',
                             pin_path=pin.PIN_PREFIX + fixture.digest(self.pin_bytes + b' ') + '.json'),
                        dict(refs=self.refs[1:]),
                        dict(refs=[changed, *self.refs[1:]]), dict(refs=[*self.refs, self.refs[0]]),
                        dict(refs=[{**self.refs[0], 'bucket': 'wrong/bucket'}, *self.refs[1:]]),
                        dict(refs=[{**self.refs[0], 'path': '../current.json'}, *self.refs[1:]]),
                        dict(artifacts={foreign: b'not named'}), dict(artifacts={self.db_path: self.db})):
            with self.subTest(argument=next(iter(changes))), self.assertRaises(ValueError):
                self.adapter(**changes)
        with patch.object(pin, 'MAX_PIN', len(self.pin_bytes) - 1), self.assertRaises(ValueError):
            self.adapter()
        store = self.adapter(artifacts={})
        for key in (self.overlay, self.db_path, foreign, self.pin_path, 'current.json', 'control/gc.json',
                    'data/raw-release.json', '/raw-corpus/v1/objects/x.txt'):
            with self.subTest(key=key), self.assertRaises(ValueError):
                store.create_object(key, before_create=self.fail)
        for key in (foreign, self.pin_path, 'current.json', 'control/gc.json', '../object'):
            with self.subTest(key=key), self.assertRaises(ValueError):
                store.inspect(key)
        self.assertEqual(self.client.log, [])
        for name in ('put_object', 'put_bytes', 'delete', 'list_files', 'parent_pointer', 'create_manifest'):
            self.assertFalse(hasattr(store, name))

    def test_inspection_requires_the_approved_hash_size_and_closed_stream(self):
        store = self.adapter()
        self.assertIsNone(store.inspect(self.db_path))
        self.client.objects[self.db_path] = self.db
        self.assertEqual(store.inspect(self.db_path), fixture.ident(self.db))
        manifest = next(ref['path'] for ref in self.refs if pin.raw_release.INDEX_PATH.fullmatch(ref['path']))
        self.client.objects[manifest] = self.index_bytes
        self.assertEqual(store.inspect(manifest), fixture.ident(self.index_bytes))
        size = len(self.db)
        for data, length in ((self.db, None), (self.db, True), (self.db, size - 1), (self.db, size + 1),
                             (self.db[:-1], size), (self.db + b'X', size), (b'X' * size, size)):
            with self.subTest(length=length, actual_size=len(data)), self.assertRaises(stage.IntegrityError):
                self.client.observations[self.db_path] = (data, length)
                store.inspect(self.db_path)
            self.assertTrue(self.client.streams[-1].closed)
        self.client.objects[self.overlay] = b'X' * len(self.text)
        with self.assertRaisesRegex(stage.IntegrityError, 'SHA-256'):
            store.create_object(self.overlay, before_create=self.fail)
        self.assertEqual(self.client.puts, [])

    def test_stream_bounds_and_larger_read_only_newspaper_database(self):
        key, raw, refs, _, db = self.bootstrap(db_bytes=12 * 1024**3, cw_bytes=4 * 1024**3)
        store = self.adapter(pin_path=key, pin_bytes=raw, refs=refs)
        cw = next(ref['path'] for ref in refs if ref['path'].endswith('/CW.sqlite3'))
        for item, length in ((db, 12 * 1024**3), (cw, 4 * 1024**3)):
            self.client.observations[item] = (b'x', length + 1)
            with self.assertRaisesRegex(stage.IntegrityError, 'length differs'):
                store.inspect(item)
            self.assertFalse(self.client.streams[-1].sizes)
            self.client.observations[item] = (b'x', length)
            with self.assertRaisesRegex(stage.IntegrityError, 'truncated'):
                store.inspect(item)
            self.assertEqual(max(self.client.streams[-1].sizes), 1024 * 1024)
            self.assertTrue(self.client.streams[-1].closed)
        self.db = b'x' * (2 * 1024 * 1024 + 7)
        key, raw, refs, _, db = self.bootstrap()
        store = self.adapter(pin_path=key, pin_bytes=raw, refs=refs)
        self.client.objects[db] = self.db
        self.assertEqual(store.inspect(db), fixture.ident(self.db))
        self.assertEqual(self.client.streams[-1].sizes, [1024 * 1024, 1024 * 1024, 8, 1])
        self.assertFalse(self.client.puts)

    def test_only_an_exact_approved_local_body_is_uploaded(self):
        for data in (self.text + b'X', b'X' * len(self.text)):
            with self.subTest(length=len(data)), self.assertRaises(stage.IntegrityError):
                self.adapter(artifacts={self.overlay: data}).create_object(self.overlay, before_create=self.fail)
        self.assertEqual(self.client.puts, [])
        with tempfile.TemporaryDirectory() as temp:
            path, link = Path(temp) / 'artifact', Path(temp) / 'link'
            path.write_bytes(b'X' * len(self.text))
            self.client.objects[self.pin_path] = self.pin_bytes
            store = self.adapter(artifacts={self.overlay: path})
            with self.assertRaises(stage.IntegrityError):
                store.create_object(self.overlay, before_create=self.fail)
            path.write_bytes(self.text)
            link.symlink_to(path)
            with self.assertRaises(OSError):
                self.adapter(artifacts={self.overlay: link}).create_object(self.overlay, before_create=self.fail)
            with self.assertRaises((OSError, stage.IntegrityError)):
                self.adapter(artifacts={self.overlay: Path(temp)}).create_object(self.overlay, before_create=self.fail)

            def change_source():
                path.write_bytes(b'X' * len(self.text))
            self.assertEqual(store.create_object(self.overlay, before_create=change_source), 'created')
            self.assertEqual(self.client.puts[0]['Body'], self.text)
        self.assertEqual(len(self.client.puts), 1)

    def test_missing_credentials_and_unsupported_conditions_fail_without_requests(self):
        for attr, value in (('failure', RuntimeError('synthetic missing credentials')), ('location', ('wrong', 'bucket'))):
            with self.subTest(attr=attr), patch.object(self.back, attr, value), self.assertRaises((RuntimeError, ValueError)):
                self.adapter().preflight()
        with patch.dict(self.client.meta.config.retries, total_max_attempts=2), self.assertRaisesRegex(RuntimeError, 'single-attempt'):
            self.adapter().create_pin(before_create=self.fail)
        self.client.members.clear()
        with self.assertRaisesRegex(RuntimeError, 'conditional PutObject support'):
            self.adapter().preflight()
        self.assertEqual(self.client.log, [])

    def test_get_auth_wrong_bucket_and_generic_errors_are_not_absence(self):
        store = self.adapter()
        for error in (S3Error('AccessDenied', 403), S3Error('NoSuchBucket', 404), S3Error('AccessDenied', 404),
                      TimeoutError('synthetic timeout'), RuntimeError('synthetic error')):
            self.client.observations[self.pin_path] = error
            self.client.observations[self.overlay] = error
            for fn in (store.read_pin, lambda: store.inspect(self.overlay),
                       lambda: store.create_pin(before_create=self.fail),
                       lambda: store.create_object(self.overlay, before_create=self.fail)):
                with self.subTest(error=type(error)), self.assertRaises(type(error)) as caught:
                    fn()
                self.assertIs(caught.exception, error)
        self.assertEqual(self.client.puts, [])

    def test_get_not_observed_on_wire_is_not_absence(self):
        error = S3Error('NoSuchKey', 404)
        with patch.object(self.back, 'failure', error), self.assertRaises(S3Error):
            self.adapter().create_pin(before_create=self.fail)
        with patch.object(self.client, 'get_object', side_effect=error), self.assertRaises(S3Error):
            self.adapter().create_pin(before_create=self.fail)
        self.assertEqual(self.client.log, [])

    def test_denied_or_unsupported_put_has_no_fallback(self):
        for key in (self.pin_path, self.overlay):
            for error in (S3Error('AccessDenied', 403), S3Error('NotImplemented', 501), S3Error('InvalidRequest', 400)):
                with self.subTest(key=key, error=error.response['Error']['Code']):
                    self.back = Backend()
                    self.client = self.back.client
                    store = self.adapter()
                    create = store.create_pin if key == self.pin_path else lambda **kw: store.create_object(key, **kw)
                    if key != self.pin_path:
                        self.client.objects[self.pin_path] = self.pin_bytes

                    def deny(_key, _body):
                        raise error

                    self.client.on_put = deny
                    with self.assertRaises(S3Error) as caught:
                        create(before_create=self.guard)
                    self.assertIs(caught.exception, error)
                    self.assertEqual(self.client.log[-1], ('PutObject', key))
                    self.assertEqual(self.client.log.count(('GetObject', key)), 1)
                    before = list(self.client.log)
                    with self.assertRaises(stage.WriteOutcomeUnknown):
                        store.create_pin(before_create=self.fail)
                    self.assertEqual(self.client.log, before)

    def test_exact_readback_after_lost_conflicting_or_ambiguous_reply_still_stops(self):
        for key in (self.pin_path, self.overlay):
            for outcome in (TimeoutError('synthetic lost response'), S3Error('ConditionalRequestConflict', 409),
                            S3Error('PreconditionFailed', 412), {}, None,
                            {'ResponseMetadata': {'HTTPStatusCode': 200, 'RetryAttempts': 1}},
                            {'ResponseMetadata': {'HTTPStatusCode': 200, 'RetryAttempts': False}},
                            {'ResponseMetadata': {'HTTPStatusCode': 200}}):
                with self.subTest(key=key, outcome=outcome):
                    self.back = Backend()
                    self.client = self.back.client
                    store = self.adapter()
                    create = store.create_pin if key == self.pin_path else lambda **kw: store.create_object(key, **kw)
                    if key != self.pin_path:
                        self.client.objects[self.pin_path] = self.pin_bytes

                    def lose_after_commit(target, data):
                        self.client.objects[target] = data
                        if isinstance(outcome, Exception):
                            raise outcome
                        return outcome

                    self.client.on_put = lose_after_commit
                    with self.assertRaises(stage.WriteOutcomeUnknown) as caught:
                        create(before_create=self.guard)
                    self.assertEqual(caught.exception.key, key)
                    self.assertTrue(caught.exception.exact_readback)
                    self.assertEqual(self.client.log[-2:], [('PutObject', key), ('GetObject', key)])
                    self.assertEqual(self.client.log.count(('GetObject', key)), 2)
                    before = list(self.client.log)
                    # No same- or other-key create in this invocation, even
                    # when the previous exact bytes are already visible.
                    for fn in (store.create_pin, lambda **kw: store.create_object(self.overlay, **kw)):
                        with self.assertRaises(stage.WriteOutcomeUnknown):
                            fn(before_create=self.fail)
                    self.assertEqual(self.client.log, before)
                    # Explicit read-only recovery can observe the exact identity.
                    self.assertEqual(store.read_pin(), self.pin_bytes)
                    if key == self.overlay:
                        self.assertEqual(store.inspect(key), fixture.ident(self.text))
                    self.assertEqual([put['Key'] for put in self.client.puts], [key])

    def test_ambiguous_or_acknowledged_put_without_exact_readback_is_typed_unknown(self):
        for key in (self.pin_path, self.overlay):
            for outcome in ('missing', 'mismatch', 'auth', 'io', 'ack-missing'):
                with self.subTest(key=key, outcome=outcome):
                    self.back = Backend()
                    self.client = self.back.client
                    store = self.adapter()
                    create = store.create_pin if key == self.pin_path else lambda **kw: store.create_object(key, **kw)
                    if key != self.pin_path:
                        self.client.objects[self.pin_path] = self.pin_bytes

                    def uncertain_write(target, data):
                        if outcome == 'mismatch':
                            self.client.objects[target] = b'X' * len(data)
                        elif outcome == 'auth':
                            self.client.observations[target] = S3Error('AccessDenied', 403)
                        elif outcome == 'io':
                            self.client.observations[target] = OSError('synthetic read error')
                        elif outcome == 'ack-missing':
                            return {'ResponseMetadata': {'HTTPStatusCode': 200, 'RetryAttempts': 0}}
                        error = RuntimeError('synthetic PUT error')
                        error.response = {'Error': None}  # no usable S3 error details
                        raise error

                    self.client.on_put = uncertain_write
                    with self.assertRaises(stage.WriteOutcomeUnknown) as caught:
                        create(before_create=self.guard)
                    self.assertEqual(caught.exception.key, key)
                    self.assertFalse(caught.exception.exact_readback)
                    self.assertEqual(self.client.log[-2:], [('PutObject', key), ('GetObject', key)])
                    self.assertEqual(self.client.log.count(('GetObject', key)), 2)
                    self.client.observations.pop(key, None)
                    self.client.objects.pop(key, None)
                    with self.assertRaises(stage.WriteOutcomeUnknown):
                        create(before_create=self.fail)
                    self.assertEqual(len(self.client.puts), 1)

    def test_conditional_race_readback_and_sdk_resend_guard(self):
        store = self.adapter()
        def racing_create():
            self.client.objects[self.pin_path] = self.pin_bytes
        with self.assertRaises(stage.WriteOutcomeUnknown) as caught:
            store.create_pin(before_create=racing_create)
        self.assertTrue(caught.exception.exact_readback)
        self.assertEqual(self.client.log, [('GetObject', self.pin_path), ('PutObject', self.pin_path),
                                           ('GetObject', self.pin_path)])
        for extra in ('PutObject', 'HeadBucket', None):
            with self.subTest(extra=extra):
                self.back = Backend()
                self.client = self.back.client
                self.client.extra_request = extra
                if extra is None:
                    self.client.condition = b''
                with self.assertRaises(stage.WriteOutcomeUnknown):
                    self.adapter().create_pin(before_create=self.guard)
                self.assertEqual(self.client.put_wire_attempts, int(extra is not None))
                self.assertEqual(self.client.log.count(('GetObject', self.pin_path)), 2)
                self.assertNotIn(('HeadBucket', self.pin_path), self.client.log)
                self.assertEqual(self.client.meta.events.handlers, {})


if __name__ == '__main__':
    unittest.main()
