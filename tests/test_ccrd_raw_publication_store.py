"""Exercise raw publication transport at a fake SDK signed-send boundary."""
from collections import Counter
from io import BytesIO
import json
import sys
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from scripts import ccrd_lifecycle as lifecycle
from scripts import ccrd_raw_publication_store as publication
from scripts import ccrd_transaction as tx
from tests import ccrd_raw_intent_fixtures as fixtures
from tests import test_ccrd_raw_binding as bindings
from tests import test_ccrd_raw_stage_store as sdk
from tests.test_ccrd_raw_journal_restart import BOOTSTRAP, CHILD, FIRST, raw_evidence

POINTER = 'current.json'
EVENT = 'before-send.s3'
ORIGIN = 'https://s3.hf.co/vomebook/ccrd-index/'


def meta(status=200, retries=0):
    return {'HTTPStatusCode': status, 'RetryAttempts': retries}


class S3Error(sdk.S3Error):
    def __init__(self, code, status, *, retries=0, operation=None):
        super().__init__(code, status)
        self.response['ResponseMetadata'] = meta(status, retries)
        if operation is not None:
            self.operation_name = operation


class Client:
    """Apply mutations only after the guard admits a prepared request to the wire."""

    def __init__(self):
        self.members = {'IfMatch', 'IfNoneMatch'}
        self.meta = SimpleNamespace(events=sdk.Events(), config=SimpleNamespace(retries={'total_max_attempts': 1}),
                                    service_model=SimpleNamespace(operation_model=self.operation_model))
        self.objects, self.calls, self.wire, self.streams = {}, [], [], []
        self.mutate_request = self.on_put = None
        self.get_response = {}
        self.use_hook = True

    def operation_model(self, name):
        assert name == 'PutObject'
        return SimpleNamespace(input_shape=SimpleNamespace(members=self.members))

    def send(self, operation, args):
        self.calls.append((operation, args))
        headers = {'Host': 's3.hf.co', 'Authorization': 'synthetic signature'}
        for param, header in (('IfMatch', 'If-Match'), ('IfNoneMatch', 'If-None-Match'),
                              ('ContentType', 'Content-Type'), ('ContentLength', 'Content-Length')):
            if param in args:
                headers[header] = str(args[param]).encode('ascii')
        request = SimpleNamespace(method=operation[:3].upper(), url=ORIGIN + args['Key'], headers=headers,
                                  body=args.get('Body'))
        if self.mutate_request is not None:
            self.mutate_request(request, operation)
        if self.use_hook:
            self.meta.events.handlers[EVENT](request, event_name=f'{EVENT}.{operation}')
            self.wire.append((operation, args['Key'], request.url, request.headers))
        return request

    def get_object(self, *, Bucket, Key):
        self.send('GetObject', dict(Bucket=Bucket, Key=Key))
        result = self.get_response.get(Key, {})
        if isinstance(result, Exception):
            raise result
        if Key not in self.objects:
            raise S3Error('NoSuchKey', 404, operation='GetObject')
        raw, etag = self.objects[Key]
        body = sdk.Stream(raw)
        self.streams.append(body)
        return {'Body': body, 'ContentLength': len(raw), 'ETag': etag, 'ResponseMetadata': meta(), **result}

    def put_object(self, **args):
        self.send('PutObject', args)

        def commit():
            key, raw = args['Key'], args['Body']
            if args.get('IfNoneMatch') == '*':
                allowed = key not in self.objects
            else:
                allowed = key in self.objects and self.objects[key][1] == args.get('IfMatch')
            if not allowed:
                raise S3Error('PreconditionFailed', 412, operation='PutObject')
            tag = f'"{lifecycle.digest(raw)}"'
            self.objects[key] = raw, tag
            return {'ResponseMetadata': meta(), 'ETag': tag}

        return commit() if self.on_put is None else self.on_put(args, commit)


class Backend(sdk.Backend):
    def __init__(self):
        self.client = Client()
        self.failure = None
        self.location = ('vomebook', 'ccrd-index')


class RawPublicationStoreTests(unittest.TestCase):
    def setUp(self):
        seed = bindings.BindingTests()
        self.addCleanup(seed.doCleanups)
        seed.setUp()
        self.intent = fixtures.raw_intent(seed.value, seed.approved, seed.observed, bootstrap_receipt_sha256=BOOTSTRAP)
        self.record = tx.raw_draft(self.intent, transaction=FIRST, previous=None)
        self.head = fixtures.checkpoint(json.loads(self.record)).head_raw
        self.parent, self.child = seed.parent_manifest, seed.observed.child_index_manifest
        self.evidence = raw_evidence(self.intent, CHILD)
        self.reset()

    def reset(self):
        self.backend = Backend()
        self.client = self.backend.client
        self.store = publication.S3Store(self.backend)

    def members(self):
        for name in ('intent', 'record', 'evidence'):
            raw = getattr(self, name)
            yield name, getattr(tx, f'_{name}_key')(FIRST, lifecycle.digest(raw)), raw

    def puts(self):
        return [args for operation, args in self.client.calls if operation == 'PutObject']

    def wire(self):
        return [(operation, key) for operation, key, _, _ in self.client.wire]

    def begin(self):
        return tx.begin_raw(self.store, previous=None, proposed_record=self.record,
                            intent=self.intent, before_write=lambda: True)

    def test_exact_journal_and_pointer_interfaces(self):
        self.store.preflight()
        self.assertEqual(self.client.calls, [])
        self.assertEqual(self.store.read_head(), (None, None))
        expected = []
        for name, key, raw in self.members():
            read = getattr(self.store, f'read_{name}')
            self.assertIsNone(read(key))
            before = len(self.client.calls)
            self.assertIsNone(getattr(self.store, f'put_{name}')(key, raw))
            self.assertEqual(len(self.client.calls), before + 1)  # no hidden readback
            expected.append((key, raw, 'IfNoneMatch', '*'))
            self.assertEqual(read(key), raw)
        self.assertIsNone(self.store.put_head(self.head, None))
        expected.append((tx.HEAD, self.head, 'IfNoneMatch', '*'))
        raw, tag = self.store.read_head()
        self.assertEqual((raw, tag), self.client.objects[tx.HEAD])
        self.assertIsNone(self.store.put_head(raw, tag))
        expected.append((tx.HEAD, raw, 'IfMatch', tag))
        # Preserve incumbent bytes verbatim; the pointer read must never reserialize.
        parent = self.parent + b' '
        self.client.objects[POINTER] = parent, fixtures.ETAG
        self.assertEqual(self.store.read_for_update(), (parent, fixtures.ETAG))
        self.assertIsNone(self.store.compare_and_swap(raw=self.child, expected_etag=fixtures.ETAG))
        expected.append((POINTER, self.child, 'IfMatch', fixtures.ETAG))
        self.assertEqual(self.store.read_for_update(), self.client.objects[POINTER])
        self.assertNotEqual(self.client.objects[POINTER][1], fixtures.ETAG)
        self.assertEqual(self.puts(), [dict(Bucket='ccrd-index', Key=key, Body=raw, ContentLength=len(raw),
                                           ContentType='application/json', **{condition: tag})
                                       for key, raw, condition, tag in expected])
        wire_puts = [(key, headers) for operation, key, _, headers in self.client.wire if operation == 'PutObject']
        self.assertEqual(len(wire_puts), len(expected))
        for (key, headers), (want_key, raw, condition, tag) in zip(wire_puts, expected):
            header = 'If-Match' if condition == 'IfMatch' else 'If-None-Match'
            self.assertEqual((key, headers[header]), (want_key, tag.encode('ascii')))
            self.assertNotIn('If-None-Match' if header == 'If-Match' else 'If-Match', headers)
            self.assertEqual(headers['Content-Length'], str(len(raw)).encode('ascii'))
        for (_op, args), (operation, key, url, headers) in zip(self.client.calls, self.client.wire, strict=True):
            self.assertEqual((args['Bucket'], args['Key'], url), ('ccrd-index', key, ORIGIN + key))
            if operation == 'GetObject':
                self.assertEqual(set(args), {'Bucket', 'Key'})
                self.assertFalse({'If-Match', 'If-None-Match', 'Range'} & headers.keys())
        self.assertTrue(all(body.closed for body in self.client.streams))
        self.assertFalse(self.client.meta.events.handlers)

    def test_dedicated_client_config_and_preflight_fail_closed(self):
        for attempts in (None, True, 1.0, 2):
            with self.subTest(attempts=attempts), patch.dict(self.client.meta.config.retries, total_max_attempts=attempts):
                with self.assertRaisesRegex(RuntimeError, 'single-attempt'):
                    self.store.put_head(self.head, None)
        for missing in ('IfMatch', 'IfNoneMatch'):
            with self.subTest(missing=missing), patch.object(self.client, 'members', self.client.members - {missing}):
                with self.assertRaisesRegex(RuntimeError, 'conditional PutObject'):
                    self.store.put_head(self.head, None)
        with patch.object(self.backend, 'location', ('other', 'ccrd-index')):
            with self.assertRaisesRegex(ValueError, 'bucket mapping'):
                self.store.read_head()
        with patch.object(self.backend, 'failure', RuntimeError('synthetic missing credentials')):
            with self.assertRaisesRegex(RuntimeError, 'missing credentials'):
                self.store.preflight()
        self.assertFalse(self.client.calls)
        # Verify configuration wiring without importing/constructing a real SDK client.
        stub = ModuleType('botocore.config')
        stub.Config = Mock()
        self.backend._config = Mock()
        with patch.dict(sys.modules, {'botocore': ModuleType('botocore'), 'botocore.config': stub}), \
                patch.object(publication, 'S3BucketStore', return_value=self.backend) as factory, \
                patch.object(self.backend, '_client', wraps=self.backend._client) as client:
            adapter = publication.S3Store()
            adapter.preflight()
            adapter.preflight()
        factory.assert_called_once_with()
        stub.Config.assert_called_once_with(retries={'mode': 'standard', 'total_max_attempts': 1},
                                            request_checksum_calculation='when_required',
                                            response_checksum_validation='when_required')
        client.assert_called_once_with('vomebook')
        self.assertFalse(self.client.calls)

    def test_signed_send_accepts_the_sdk_seekable_body_without_advancing_it(self):
        body = BytesIO(self.head)
        self.client.mutate_request = lambda request, _: setattr(request, 'body', body)
        self.assertIsNone(self.store.put_head(self.head, None))
        self.assertEqual(body.tell(), 0)
        self.assertEqual(self.client.objects[tx.HEAD][0], self.head)
        self.reset()
        body.seek(1)
        self.client.mutate_request = lambda request, _: setattr(request, 'body', body)
        with self.assertRaises(publication.WriteOutcomeUnknown):
            self.store.put_head(self.head, None)
        self.assertFalse(self.wire())
        self.assertEqual(body.tell(), 1)

    def test_namespace_kind_and_payload_are_validated_before_sdk_call(self):
        for name, key, raw in self.members():
            read, put = (getattr(self.store, f'{method}_{name}') for method in ('read', 'put'))
            digest = lifecycle.digest(raw)
            other_kind = tx._evidence_key if name == 'record' else tx._record_key
            for bad in (None, tx.HEAD, POINTER, 'data/raw-release.json', key.upper(), key + '\n', key + '?v=1',
                        '/' + key, key.replace('/' + FIRST + '/', '/%2e%2e/'),
                        key.replace('/' + FIRST + '/', '/' + FIRST + '/../'),
                        key.rsplit('/', 2)[0] + f'/others/{digest}.json', other_kind(FIRST, digest),
                        'raw-corpus/v1/objects/x.txt'):
                with self.subTest(name=name, key=bad):
                    with self.assertRaises(ValueError):
                        read(bad)
                    with self.assertRaises(ValueError):
                        put(bad, raw)
            for bad in (b'', bytearray(raw), b'{}\n', b'not json', raw + b' ', b' ' * (tx.MAX_BYTES + 1)):
                with self.subTest(name=name, size=len(bad)), self.assertRaises(ValueError):
                    # Give even invalid bytes their correct digest to test payload validation.
                    put(key.rsplit('/', 1)[0] + '/' + lifecycle.digest(bad) + '.json', bad)
            wrong_digest = 'f' * 64
            with self.assertRaises(ValueError):
                put(key.rsplit('/', 1)[0] + '/' + wrong_digest + '.json', raw)
        with self.assertRaises(ValueError):
            self.store.put_record(tx._record_key('a' * 32, lifecycle.digest(self.record)), self.record)
        for bad in (b'', b'{}\n', bytearray(self.head), type('BytesSubclass', (bytes,), {})(self.head),
                    self.head + b' ', b' ' * (tx.MAX_BYTES + 1)):
            with self.assertRaises(ValueError):
                self.store.put_head(bad, None)
        for bad in (b'', b'{}\n', bytearray(self.child), b'{"format":2,"format":2}',
                    b' ' * (publication.MAX_POINTER + 1)):
            with self.assertRaises(ValueError):
                self.store.compare_and_swap(raw=bad, expected_etag=fixtures.ETAG)
        for bad in (None, '*', 'abc', 'W/"x"', '""', '"a", "b"', '"a b"', '"a\tb"', '"a\r\nb"', '"a\x00b"'):
            with self.subTest(etag=bad), self.assertRaises(ValueError):
                self.store.compare_and_swap(raw=self.child, expected_etag=bad)
            if bad is not None:
                with self.assertRaises(ValueError):
                    self.store.put_head(self.head, bad)
        for name in ('put_bytes', 'put_object', 'put_json', 'head_object', 'copy_object', 'delete', 'list_files'):
            self.assertFalse(hasattr(self.store, name))
        self.assertFalse(self.client.calls)

    def test_get_exact_not_found_only_for_an_admitted_get(self):
        for key, read in ((tx.HEAD, self.store.read_head), (POINTER, self.store.read_for_update)):
            for error in (S3Error('NoSuchBucket', 404), S3Error('404', 404), S3Error('NotFound', 404),
                          S3Error('NoSuchKey', 401), S3Error('NoSuchKey', 403), S3Error('NoSuchKey', 500),
                          S3Error('AccessDenied', 404), S3Error('NoSuchKey', '404'),
                          S3Error('NoSuchKey', 404, retries=1), S3Error('NoSuchKey', 404, retries=None),
                          S3Error('NoSuchKey', 404, operation='HeadBucket'), S3Error('NoSuchKey', None),
                          OSError('synthetic'), FileNotFoundError('not an S3 response')):
                with self.subTest(key=key, error=getattr(error, 'response', type(error))), \
                        patch.dict(self.client.get_response, {key: error}), self.assertRaises(RuntimeError):
                    read()
        self.assertEqual(self.store.read_head(), (None, None))
        with self.assertRaises(FileNotFoundError):
            self.store.read_for_update()  # Absence is never a pointer CAS input.
        with patch.object(self.client, 'use_hook', False), self.assertRaises(RuntimeError):
            self.store.read_head()
        fresh = publication.S3Store(self.backend)
        with patch.object(self.backend, 'failure', S3Error('NoSuchKey', 404)), self.assertRaises(S3Error):
            fresh.read_head()

        def retry_then_404(**args):
            self.client.send('GetObject', args)
            with self.assertRaisesRegex(RuntimeError, 'signed request blocked'):
                self.client.send('GetObject', args)
            raise S3Error('NoSuchKey', 404, operation='GetObject')

        with patch.object(self.client, 'get_object', side_effect=retry_then_404), self.assertRaises(RuntimeError):
            self.store.read_head()
        self.assertFalse(self.puts())

    def test_get_requires_exact_status_etag_and_whole_bounded_body(self):
        self.client.objects[tx.HEAD] = self.head, '"head"'
        for override in (dict(ResponseMetadata=meta(206)), dict(ResponseMetadata=meta(403)),
                         dict(ResponseMetadata=meta(retries=1)), dict(ResponseMetadata=None),
                         dict(ResponseMetadata={'HTTPStatusCode': 200}), dict(Error={'Code': 'AccessDenied'}),
                         dict(ContentRange=f'bytes 0-{len(self.head) - 1}/{len(self.head)}'),
                         dict(ContentLength=True), dict(ContentLength=-1), dict(ContentLength=0),
                         dict(ContentLength=tx.MAX_BYTES + 1), dict(ContentLength=len(self.head) + 1),
                         dict(ContentLength=len(self.head) - 1), dict(ContentLength=None),
                         dict(ETag=None), dict(ETag='W/"head"'), dict(ETag='"head\x7f"'), dict(ETag='"x", "y"')):
            with self.subTest(override=override), patch.dict(self.client.get_response, {tx.HEAD: override}):
                with self.assertRaises((ValueError, RuntimeError)):
                    self.store.read_head()
                self.assertTrue(self.client.streams[-1].closed)
        class Fragmented(sdk.Stream):
            def read(self, amount):
                return super().read(min(amount, 11))

        with patch.object(sdk, 'Stream', Fragmented):
            self.assertEqual(self.store.read_head(), (self.head, '"head"'))
        self.assertTrue(self.client.streams[-1].closed)
        self.client.objects[tx.HEAD] = self.head + b' ', '"noncanonical"'
        with self.assertRaises(ValueError):
            self.store.read_head()
        for name, key, raw in self.members():
            self.client.objects[key] = raw + b' ', '"wrong"'
            with self.subTest(name=name), self.assertRaises(ValueError):
                getattr(self.store, f'read_{name}')(key)
        self.client.objects[POINTER] = b'{"format":1}\n', '"bad-pointer"'
        with self.assertRaises(ValueError):
            self.store.read_for_update()
        self.assertFalse(self.puts())

    def test_signed_send_rejects_wrong_url_route_and_headers_before_put(self):
        def header(name, value):
            return lambda req, _: req.headers.update({name: value})

        for mutate in (lambda req, _: setattr(req, 'url', req.url.replace('/vomebook/', '/other/')),
                       lambda req, _: setattr(req, 'url', req.url.replace('/ccrd-index/', '/other/')),
                       lambda req, _: setattr(req, 'url', req.url.replace('https:', 'http:')),
                       lambda req, _: setattr(req, 'url', req.url.replace('s3.hf.co', 'wrong.invalid')),
                       lambda req, _: setattr(req, 'url', req.url + '?versionId=1'),
                       lambda req, _: setattr(req, 'method', 'POST'),
                       lambda req, _: setattr(req, 'body', b'x' * len(req.body)),
                       lambda req, _: req.headers.pop('If-None-Match'),
                       header('If-None-Match', b'"different"'), header('If-Match', '"extra"'),
                       header('if-none-match', '*'), header('Host', 'wrong.invalid'),
                       header('Content-Length', '0'), header('Content-Type', 'application/gzip'),
                       header('Content-Encoding', 'gzip'), header('Transfer-Encoding', 'chunked'),
                       header('X-Amz-Copy-Source', 'other/key')):
            self.reset()
            self.client.mutate_request = mutate
            with self.assertRaises(publication.WriteOutcomeUnknown):
                self.store.put_head(self.head, None)
            self.assertEqual(len(self.puts()), 1)
            self.assertFalse(self.wire())
            self.assertFalse(self.client.objects)
            self.assertFalse(self.client.meta.events.handlers)
        self.reset()
        self.client.objects[POINTER] = self.parent, fixtures.ETAG
        self.client.mutate_request = header('If-Match', '"wrong"')
        with self.assertRaises(publication.WriteOutcomeUnknown):
            self.store.compare_and_swap(raw=self.child, expected_etag=fixtures.ETAG)
        self.assertFalse(self.wire())
        self.assertEqual(self.client.objects[POINTER], (self.parent, fixtures.ETAG))
        for mutate in (header('Range', 'bytes=0-20'), header('If-None-Match', '*'),
                       lambda req, _: setattr(req, 'url', req.url + '/..')):
            self.client.mutate_request = mutate
            with self.assertRaises(RuntimeError):
                self.store.read_head()
        self.assertFalse(self.wire())

    def test_guard_blocks_resend_redirect_and_nested_requests_even_with_returned_ack(self):
        for extra, mode in (('PutObject', 'repeat'), ('PutObject', 'redirect'), ('HeadBucket', 'nested'),
                            ('GetObject', 'nested')):
            with self.subTest(extra=extra, mode=mode):
                self.reset()

                def put(args, commit):
                    ack = commit()
                    if mode == 'redirect':
                        self.client.mutate_request = lambda req, _: setattr(req, 'url', req.url + '?region=other')
                    # Simulate a handler swallowing the guard error and returning a positive ACK anyway.
                    with self.assertRaisesRegex(RuntimeError, 'signed request blocked'):
                        self.client.send(extra, args)
                    return ack

                self.client.on_put = put
                with self.assertRaises(publication.WriteOutcomeUnknown):
                    self.store.put_head(self.head, None)
                self.assertEqual(self.wire(), [('PutObject', tx.HEAD)])
                self.assertFalse(self.client.meta.events.handlers)
        self.reset()

        def nested_at_first_send(request, operation):
            if operation == 'PutObject':
                with self.assertRaisesRegex(RuntimeError, 'nested CCRD S3 request blocked'):
                    self.store.read_head()

        self.client.mutate_request = nested_at_first_send
        self.assertIsNone(self.store.put_head(self.head, None))
        self.assertEqual(self.wire(), [('PutObject', tx.HEAD)])
        self.reset()
        # A nested GET wins the first callback, but must not be allowed on the wire.
        self.client.put_object = lambda **args: self.client.send('GetObject', {'Bucket': args['Bucket'], 'Key': args['Key']})
        with self.assertRaises(publication.WriteOutcomeUnknown):
            self.store.put_head(self.head, None)
        self.assertFalse(self.wire())

    def test_known_refusals_never_return_success_or_trigger_transport_readback(self):
        for status, code in ((401, 'Unauthorized'), (403, 'AccessDenied'), (400, 'InvalidRequest'),
                             (405, 'MethodNotAllowed'), (409, 'ConditionalRequestConflict'),
                             (412, 'PreconditionFailed'), (501, 'NotImplemented')):
            with self.subTest(status=status):
                self.reset()
                self.client.objects[POINTER] = self.parent, fixtures.ETAG

                def refuse(_args, _commit):
                    raise S3Error(code, status, operation='PutObject')

                self.client.on_put = refuse
                with self.assertRaisesRegex(publication.WriteRefused, f'HTTP {status}'):
                    self.store.compare_and_swap(raw=self.child, expected_etag=fixtures.ETAG)
                self.assertEqual(self.wire(), [('PutObject', POINTER)])
                self.assertEqual(self.client.objects[POINTER], (self.parent, fixtures.ETAG))
                self.assertFalse(self.client.meta.events.handlers)
        self.reset()
        self.client.objects[POINTER] = self.parent, '"racing"'
        with self.assertRaises(publication.WriteRefused):
            self.store.compare_and_swap(raw=self.child, expected_etag=fixtures.ETAG)
        self.assertEqual(self.client.objects[POINTER], (self.parent, '"racing"'))
        key = tx._record_key(FIRST, lifecycle.digest(self.record))
        self.client.objects[key] = self.record, '"competing-create"'
        with self.assertRaises(publication.WriteRefused):
            self.store.put_record(key, self.record)
        self.assertEqual(self.wire(), [('PutObject', POINTER), ('PutObject', key)])
        self.assertEqual(self.store.read_record(key), self.record)

    def test_unknown_before_after_and_ambiguous_puts_never_reconcile_or_replay(self):
        lost = TimeoutError('synthetic lost reply')
        cases = [('before', lost), ('after', lost), ('after', None), ('after', {}),
                 ('after', {'ResponseMetadata': meta()}),
                 ('after', {'ETag': 'W/"tag"', 'ResponseMetadata': meta()}),
                 ('after', {'ETag': '"tag"', 'ResponseMetadata': meta(201)}),
                 ('after', {'ETag': '"tag"', 'ResponseMetadata': meta(202)}),
                 ('after', {'ETag': '"tag"', 'ResponseMetadata': meta(401)}),
                 ('after', {'ETag': '"tag"', 'ResponseMetadata': meta(403)}),
                 ('after', {'ETag': '"tag"', 'ResponseMetadata': meta(200, 1)}),
                 ('after', {'ETag': '"tag"', 'ResponseMetadata': meta(200, False)}),
                 ('after', {'ETag': '"tag"', 'ResponseMetadata': {'HTTPStatusCode': 200}}),
                 ('after', {'ETag': '"tag"', 'ResponseMetadata': meta(), 'Error': {'Code': 'AccessDenied'}}),
                 ('before', S3Error('NoSuchKey', 404)), ('before', S3Error('AccessDenied', 403, retries=1)),
                 ('before', S3Error('PreconditionFailed', 500))]
        for mode, result in cases:
            with self.subTest(mode=mode, result=result):
                self.reset()
                self.client.objects[POINTER] = self.parent, fixtures.ETAG

                def put(_args, commit):
                    if mode == 'after':
                        commit()
                    if isinstance(result, Exception):
                        raise result
                    return result

                self.client.on_put = put
                with self.assertRaises(publication.WriteOutcomeUnknown) as caught:
                    self.store.compare_and_swap(raw=self.child, expected_etag=fixtures.ETAG)
                self.assertEqual(caught.exception.key, POINTER)
                self.assertEqual(self.wire(), [('PutObject', POINTER)])
                raw, tag = self.store.read_for_update()
                self.assertEqual(raw, self.child if mode == 'after' else self.parent)
                for put in (lambda: self.store.compare_and_swap(raw=self.child, expected_etag=tag),
                            lambda: self.store.put_head(self.head, None)):
                    with self.assertRaises(publication.WriteOutcomeUnknown):
                        put()
                self.assertEqual(self.wire(), [('PutObject', POINTER), ('GetObject', POINTER)])
                self.assertFalse(self.client.meta.events.handlers)
        self.reset()
        with patch.object(self.client, 'put_object', return_value={'ResponseMetadata': meta(), 'ETag': '"x"'}):
            with self.assertRaises(publication.WriteOutcomeUnknown):
                self.store.put_head(self.head, None)
        self.assertFalse(self.wire())

    def test_raw_begin_and_claim_stop_on_unclear_sdk_results_even_after_commit(self):
        def label(key):
            return 'head' if key == tx.HEAD else key.split('/')[-2][:-1]

        for action, expected in (('begin', ['intent', 'record', 'head']), ('claim', ['record', 'head'])):
            for target in expected:
                for fault in ('before', 'after', 'no-ack'):
                    with self.subTest(action=action, target=target, fault=fault):
                        self.reset()
                        if action == 'begin':
                            prior, run = None, self.begin
                        else:
                            prior = tx.advance_raw(self.store, self.begin(), 'space-intent', before_write=lambda: True)

                            def run():
                                return tx.claim_raw_write(self.store, prior, operation='space', before_write=lambda: True)

                        self.client.calls.clear()
                        self.client.wire.clear()

                        def put(args, commit):
                            if label(args['Key']) != target:
                                return commit()
                            if fault in ('after', 'no-ack'):
                                commit()
                            if fault == 'no-ack':
                                return {'ResponseMetadata': meta(retries=1)}
                            raise TimeoutError('synthetic lost response')

                        self.client.on_put = put
                        with self.assertRaises(publication.WriteOutcomeUnknown) as caught:
                            run()
                        keys = [args['Key'] for args in self.puts()]
                        self.assertEqual([label(key) for key in keys], expected[:expected.index(target) + 1])
                        self.assertEqual(caught.exception.key, keys[-1])
                        wire = self.wire()
                        self.assertEqual(Counter(key for op, key in wire if op == 'PutObject'), Counter(keys))
                        self.assertIn(('GetObject', keys[-1]), wire[wire.index(('PutObject', keys[-1])) + 1:])
                        if target != 'head':
                            if fault == 'before':
                                self.assertNotIn(keys[-1], self.client.objects)
                            else:
                                self.assertEqual(self.client.objects[keys[-1]][0], self.puts()[-1]['Body'])
                        actual = tx.load_raw(self.store)
                        if target == 'head' and fault != 'before':
                            self.assertEqual(actual.record['state'], 'prepared' if action == 'begin' else 'space-claimed')
                        else:
                            self.assertEqual(actual, prior)
                        if actual is not None:
                            self.assertEqual(tx.audit_raw(self.store, actual), actual.record['sequence'] + 1)
                        self.assertEqual([args['Key'] for args in self.puts()], keys)


if __name__ == '__main__':
    unittest.main()
