"""Offline CCRD contracts through the pinned SDK, with only HTTP send scripted.

Run under ``unshare -n`` and an empty environment, using verified SDK wheels.
These replies test client behavior, not provider support or writer isolation.
"""
from collections import deque
from dataclasses import dataclass
from io import BytesIO
import json
import logging
import os
from pathlib import Path
import socket
import tempfile
import unittest
from unittest.mock import patch

# urllib3 otherwise opens an IPv6 loopback socket during its import probe.
with patch.object(socket, 'has_ipv6', False):
    import boto3
    from botocore.awsrequest import AWSResponse
    from botocore.exceptions import ReadTimeoutError
    from botocore.httpsession import URLLib3Session
    from botocore.response import StreamingBody
    from botocore.session import Session

from scripts import ccrd_lifecycle as lifecycle
from scripts import ccrd_raw_stage_store as staging
from scripts import ccrd_raw_staging_pin as pin
from scripts import ccrd_transaction as tx
from tests import ccrd_raw_intent_fixtures as fixtures
from tests import test_ccrd_raw_binding as bindings
from tests.test_ccrd_raw_release import real_planner

# The planner fixture permits an unused ijson import with SDK-only wheels.
# No metadata parsing is exercised and no SDK imports are substituted.
with real_planner():
    from scripts import ccrd_raw_publication_store as publication


ORIGIN = 'https://s3.hf.co/vomebook/ccrd-index/'
POINTER = 'current.json'
TRANSACTION = '1' * 32
HEAD = lifecycle.canonical({'version': 1, 'kind': 'ccrd-cw0-transaction-head',
                            'transaction': TRANSACTION, 'sequence': 0, 'record': 'a' * 64})


class _ResponseBody(BytesIO):
    def stream(self):
        while chunk := self.read(8192):
            yield chunk


@dataclass(frozen=True)
class _Exchange:
    method: str
    key: str
    status: int | None
    reply: bytes = b''
    etag: str | None = None
    code: str | None = None
    payload: bytes | None = None
    match: str | None = None
    content_type: bytes = b'application/json'
    streamed: bool = False


class RawSdkWireTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        requirements = Path(__file__).resolve().parents[1] / 'scripts/requirements.txt'
        version, = (line.removeprefix('boto3==') for line in requirements.read_text(encoding='utf-8').splitlines()
                    if line.startswith('boto3=='))
        if boto3.__version__ != version:
            raise AssertionError('use the repository-pinned boto3 for the CCRD wire contract')

    def setUp(self):
        self.expected = deque()
        self.wire, self.responses, self.downloads, self.failures = [], [], [], []
        self.addCleanup(self._check_wire)
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix='ccrd-sdk-wire-')))
        self.enterContext(patch.dict(os.environ, {
            'HOME': str(self.root),
            'AWS_CONFIG_FILE': '/dev/null',
            'AWS_SHARED_CREDENTIALS_FILE': '/dev/null',
            'AWS_EC2_METADATA_DISABLED': 'true',
            'HF_S3_ACCESS_KEY_ID': 'nonsecret-ccrd-wire-test-id',
            'HF_S3_SECRET_ACCESS_KEY': 'nonsecret-ccrd-wire-test-secret',
        }, clear=True))
        self.addCleanup(logging.disable, logging.root.manager.disable)
        logging.disable(logging.CRITICAL)  # SDK debug logs can dump the signed request.

        def forbidden(*_args, **_kwargs):
            self._require(False, 'unexpected socket, credential lookup, or real HTTP transport')

        self.enterContext(patch.object(socket.socket, '__init__', forbidden))
        self.enterContext(patch.object(socket, 'getaddrinfo', forbidden))
        self.enterContext(patch.object(Session, 'get_credentials', forbidden))
        self.enterContext(patch.object(URLLib3Session, 'send', forbidden))
        self.enterContext(patch.object(boto3, 'DEFAULT_SESSION', boto3.Session()))

    def _require(self, condition, message):
        # Stores may catch exceptions from send. Also check failures in cleanup.
        if not condition:
            self.failures.append(message)
            raise AssertionError(message)

    def _check_wire(self):
        self.assertTrue(not self.failures, '; '.join(self.failures))
        if self.expected:
            step = self.expected[0]
            self.fail(f'expected send did not reach the HTTP seam: {step.method} {step.key}')
        self.assertTrue(all(stream.closed for stream in self.downloads), 'GET body not closed')

    def _seed(self):
        seed = bindings.BindingTests()
        self.addCleanup(seed.doCleanups)
        seed.setUp()
        return seed

    def _wire_client(self, store):
        store.preflight()
        client = store._client
        self.addCleanup(client.close)
        self.enterContext(patch.object(client._endpoint.http_session, 'send', self._send))
        client.meta.events.register('after-call.s3', self._after_call)
        self.assertEqual(client.meta.config.retries, {'mode': 'standard', 'total_max_attempts': 1})
        self.assertEqual(client.meta.config.request_checksum_calculation, 'when_required')
        self.assertEqual(client.meta.config.response_checksum_validation, 'when_required')
        return client

    def _publication(self):
        store = publication.S3Store()
        self._wire_client(store)
        return store

    def _get(self, key, reply=b'', *, status=200, etag=None, code=None):
        self.expected.append(_Exchange('GET', key, status, reply=reply, etag=etag, code=code))

    def _put(self, key, payload, *, match=None, status=200, etag='"put-ack"', code=None,
             content_type=b'application/json', streamed=False):
        self.expected.append(_Exchange('PUT', key, status, etag=etag, code=code, payload=payload, match=match,
                                       content_type=content_type, streamed=streamed))

    def _send(self, request):
        self._require(bool(self.expected), 'unexpected extra HTTP send')
        step = self.expected.popleft()
        self._require(request.method == step.method and request.url == ORIGIN + step.key,
                      f'wrong method or route for expected {step.method} {step.key}')
        self.wire.append((step.method, step.key))
        headers = request.headers
        auth = headers.get('Authorization', b'')
        self._require(type(auth) is bytes and auth.startswith(b'AWS4-HMAC-SHA256 ')
                      and b'/us-east-1/s3/aws4_request,' in auth and b', Signature=' in auth,
                      'request does not have S3 SigV4 authorization')
        signed = auth.partition(b'SignedHeaders=')[2].partition(b',')[0].split(b';')
        self._require(b'host' in signed and b'x-amz-date' in signed, 'expected SigV4 fields are not signed')
        self._require(headers.get('Host', b's3.hf.co') == b's3.hf.co', 'wrong signed request host')
        conditions = []
        if step.method == 'PUT':
            name = 'if-none-match' if step.match is None else 'if-match'
            conditions = [(name, b'*' if step.match is None else step.match.encode('ascii'))]
            self._require(name.encode('ascii') in signed, 'PUT precondition is not signed')
            self._require(headers.get('Content-Length') == str(len(step.payload)).encode('ascii')
                          and headers.get('Content-Type') == step.content_type, 'wrong PUT length or media type')
        self._require([(name.lower(), value) for name, value in headers.items()
                       if name.lower() in ('if-match', 'if-none-match')] == conditions,
                      'wrong conditional request headers')
        self._require(not any(name in headers for name in ('Range', 'If-Modified-Since', 'If-Unmodified-Since',
                                                          'Content-Encoding', 'Transfer-Encoding', 'X-Amz-Copy-Source')),
                      'unexpected range, conditional, encoding or copy header')
        body = request.body
        if step.payload is None:
            self._require(body in (None, b''), 'GET has a body')
        else:
            stream = callable(getattr(body, 'read', None))
            self._require(not step.streamed or (stream and not isinstance(body, BytesIO)),
                          'file-backed stage PUT did not carry a file stream')
            if stream:
                self._require(body.tell() == 0, 'signed payload stream was advanced before send')
                body = body.read(len(step.payload) + 1)
            self._require(type(body) is bytes and body == step.payload, 'wrong PUT payload')

        if step.status is None:
            raise ReadTimeoutError(endpoint_url=ORIGIN)
        reply = step.reply if step.code is None else f'<Error><Code>{step.code}</Code></Error>'.encode('ascii')
        response_headers = {'content-length': str(len(reply)), 'x-amz-request-id': 'offline-wire'}
        if step.etag is not None:
            response_headers['etag'] = step.etag
        raw = _ResponseBody(reply)
        if step.method == 'GET' and step.status == 200:
            self.downloads.append(raw)
        return AWSResponse(request.url, step.status, response_headers, raw)

    def _after_call(self, model, parsed, **_):
        meta = parsed['ResponseMetadata']
        if model.name == 'GetObject' and meta['HTTPStatusCode'] == 200:
            self._require(isinstance(parsed.get('Body'), StreamingBody) and type(parsed.get('ContentLength')) is int,
                          'SDK did not parse a bounded streaming GET')
        self.responses.append((model.name, meta['HTTPStatusCode'], meta['RetryAttempts'],
                               parsed.get('ETag'), parsed.get('Error', {}).get('Code')))

    def test_default_publication_preflight_uses_canonical_route(self):
        # Keep this path unmodified so a default wiring defect cannot pass.
        store = publication.S3Store()
        self._wire_client(store)
        self._get(tx.HEAD, status=404, code='NoSuchKey')
        self.assertEqual(store.read_head(), (None, None))

    def test_publication_journal_create_and_head_cas(self):
        seed = self._seed()
        store = self._publication()
        intent = fixtures.raw_intent(seed.value, seed.approved, seed.observed, bootstrap_receipt_sha256='a' * 64)
        record = tx.raw_draft(intent, transaction=TRANSACTION, previous=None)
        head = fixtures.checkpoint(json.loads(record)).head_raw
        evidence = lifecycle.canonical({'kind': 'ccrd-activation-evidence', 'revision': 'e' * 40})
        for name, key_for, raw in (('intent', tx._intent_key, intent), ('record', tx._record_key, record),
                                  ('evidence', tx._evidence_key, evidence)):
            key = key_for(TRANSACTION, lifecycle.digest(raw))
            self._put(key, raw)
            self._get(key, raw, etag='"member"')
            self.assertIsNone(getattr(store, f'put_{name}')(key, raw))
            self.assertEqual(getattr(store, f'read_{name}')(key), raw)
        self._put(tx.HEAD, head)
        self._get(tx.HEAD, head, etag='"head-one"')
        self._put(tx.HEAD, head, match='"head-one"')
        self.assertIsNone(store.put_head(head, None))
        observed, etag = store.read_head()
        self.assertEqual(observed, head)
        self.assertTrue(etag == '"head-one"', 'GET did not return the exact head ETag')
        self.assertIsNone(store.put_head(observed, etag))
        self.assertTrue([reply for reply in self.responses if reply[0] == 'PutObject'] ==
                        [('PutObject', 200, 0, '"put-ack"', None)] * 5, 'unexpected parsed PUT ACKs')

    def test_publication_pointer_cas_and_precondition_refusal(self):
        seed = self._seed()
        store = self._publication()
        parent, child = seed.parent_manifest + b' ', seed.observed.child_index_manifest
        self._get(POINTER, parent, etag='"incumbent"')
        self._put(POINTER, child, match='"incumbent"', etag='"next"')
        self._get(POINTER, child, etag='"next"')
        self._put(POINTER, child, match='"incumbent"', status=412, etag=None, code='PreconditionFailed')
        old, tag = store.read_for_update()
        self.assertEqual(old, parent)
        self.assertTrue(tag == '"incumbent"', 'GET did not return the exact pointer ETag')
        self.assertIsNone(store.compare_and_swap(raw=child, expected_etag=tag))
        observed, next_tag = store.read_for_update()
        self.assertEqual(observed, child)
        self.assertTrue(next_tag == '"next"', 'readback did not return the new pointer ETag')
        with self.assertRaises(publication.WriteRefused):
            store.compare_and_swap(raw=child, expected_etag=tag)
        self.assertTrue(self.responses == [('GetObject', 200, 0, '"incumbent"', None),
                                           ('PutObject', 200, 0, '"next"', None),
                                           ('GetObject', 200, 0, '"next"', None),
                                           ('PutObject', 412, 0, None, 'PreconditionFailed')],
                        'unexpected parsed pointer responses')

    def test_publication_404_requires_nosuchkey(self):
        store = self._publication()
        self._get(tx.HEAD, status=404, code='NoSuchKey')
        self._get(POINTER, status=404, code='NoSuchKey')
        self.assertEqual(store.read_head(), (None, None))
        with self.assertRaises(FileNotFoundError):
            store.read_for_update()
        for code in (None, 'NoSuchBucket'):
            self._get(tx.HEAD, status=404, code=code)
            with self.assertRaisesRegex(RuntimeError, 'GET unconfirmed'):
                store.read_head()
        self.assertTrue(self.responses == [('GetObject', 404, 0, None, code)
                                           for code in ('NoSuchKey', 'NoSuchKey', '404', 'NoSuchBucket')],
                        'unexpected parsed error codes or retry counts')

    def test_publication_200_without_etag_is_unknown(self):
        store = self._publication()
        self._put(tx.HEAD, HEAD, etag=None)
        with self.assertRaises(publication.WriteOutcomeUnknown):
            store.put_head(HEAD, None)
        self.assertTrue(self.responses == [('PutObject', 200, 0, None, None)], 'expected a parsed 200 with no ETag')
        self.assertEqual(self.wire, [('PUT', tx.HEAD)])

    def test_publication_lost_reply_latches_reads_only(self):
        store = self._publication()
        self._put(tx.HEAD, HEAD, status=None)
        with self.assertRaises(publication.WriteOutcomeUnknown) as caught:
            store.put_head(HEAD, None)
        self.assertEqual(caught.exception.key, tx.HEAD)
        self.assertEqual(self.wire, [('PUT', tx.HEAD)])  # no resend or implicit readback
        self._get(tx.HEAD, HEAD, etag='"observed"')
        observed, tag = store.read_head()
        self.assertEqual(observed, HEAD)
        self.assertTrue(tag == '"observed"', 'read-only observation lost its ETag')
        with self.assertRaises(publication.WriteOutcomeUnknown):
            store.put_head(HEAD, tag)
        self.assertEqual(self.wire, [('PUT', tx.HEAD), ('GET', tx.HEAD)])
        self.assertTrue(self.responses == [('GetObject', 200, 0, '"observed"', None)],
                        'only the read-only observation returned a parsed response')

    def test_publication_sdk_retry_is_blocked_before_second_send(self):
        store = self._publication()
        events = store._client.meta.events
        signs, stops = [], []

        def inject_retry(attempts, caught_exception, **_):
            if attempts == 1 and isinstance(caught_exception, ReadTimeoutError):
                return 0  # Fault-inject one SDK retry despite the standard one-attempt policy.
            if attempts == 2:
                stops.append(type(caught_exception) is RuntimeError and 'signed request blocked' in str(caught_exception))
            return None

        events.register('before-sign.s3.PutObject', lambda **_: signs.append(True))
        events.register('needs-retry.s3.PutObject', inject_retry)
        self._put(tx.HEAD, HEAD, status=None)
        with self.assertRaises(publication.WriteOutcomeUnknown):
            store.put_head(HEAD, None)
        self.assertEqual(len(signs), 2)
        self.assertEqual(stops, [True])
        self.assertEqual(self.wire, [('PUT', tx.HEAD)])
        self.assertFalse(self.responses)

    def test_staging_signed_file_create_checks_pin_then_reads_back(self):
        seed = self._seed()
        pin_bytes = seed.observed.child_pin
        pin_path = f'{pin.PIN_PREFIX}{lifecycle.digest(pin_bytes)}.json'
        refs = pin.references(pin_bytes, path=pin_path,
                              approved_child_activation_sha256=seed.value['child_raw_activation_sha256'])
        overlay = seed.observed.child_overlay
        key = f'raw-corpus/v1/objects/{lifecycle.digest(overlay)}.txt'
        path = self.root / 'approved-overlay.txt'
        path.write_bytes(overlay)
        store = staging.S3Store(pin_path=pin_path, pin_bytes=pin_bytes, refs=refs, artifacts={key: path})
        self._wire_client(store)
        self._get(key, status=404, code='NoSuchKey')
        self._get(pin_path, pin_bytes, etag='"pin"')
        self._put(key, overlay, content_type=b'application/octet-stream', streamed=True)
        self._get(key, overlay, etag='"put-ack"')

        def before_create():
            self.wire.append(('guard', None))
            path.write_bytes(b'x' * len(overlay))  # The signed stream must be the verified snapshot.

        self.assertEqual(store.create_object(key, before_create=before_create), 'created')
        self.assertEqual(self.wire, [('GET', key), ('guard', None), ('GET', pin_path), ('PUT', key), ('GET', key)])
        self.assertTrue(self.responses == [('GetObject', 404, 0, None, 'NoSuchKey'),
                                           ('GetObject', 200, 0, '"pin"', None),
                                           ('PutObject', 200, 0, '"put-ack"', None),
                                           ('GetObject', 200, 0, '"put-ack"', None)],
                        'unexpected parsed staging responses')


if __name__ == '__main__':
    unittest.main()
