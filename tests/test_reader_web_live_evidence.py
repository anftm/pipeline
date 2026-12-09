"""Exercise the evidence barrier with a real claim store and offline peers."""
from hashlib import sha256
from io import BytesIO
from types import SimpleNamespace
import json
import unittest
from unittest.mock import Mock, patch

from scripts import publish_reader_v3 as reader
from scripts import reader_web_live_evidence as evidence
from scripts.reader_image_history_store import S3ClaimStore, WriteUnconfirmed
from scripts.reader_web_managed_wire import Wire, WireError

OP = 'a1' * 16
KEY = 'reader-index/gc/web-managed-live-evidence/v1/' + OP + '.json'
VALUE = {'v': 1, 'kind': 'reader-web-managed-live-evidence', 'operation': OP,
         'report': {'sample': 'café'}}
RAW = reader.encode(VALUE)
ETAG = '"fixture-etag"'
PRIVATE = 'opaque diagnostic fixture'
TRACE = ['before', 's3:get', 'before', 'guard', 'before', 's3:put', 's3:get',
         'before', 'before', 'hf:get', 'before']


class S3Error(Exception):
    def __init__(self, code, status):
        super().__init__(PRIVATE)
        self.response = {'Error': {'Code': code}, 'ResponseMetadata': {'HTTPStatusCode': status}}


class MemoryS3:
    def __init__(self, events):
        self.meta = SimpleNamespace(config=SimpleNamespace(retries={'total_max_attempts': 1}))
        self.events, self.objects = events, {}
        self.put_fault, self.get_error, self.readback_error = None, None, None
        self.conflict = 412
        self.ack, self.readback = {}, {}

    def get_object(self, *, Bucket, Key):
        self.events.append('s3:get')
        assert (Bucket, Key) == ('reader-assets-v2', KEY)
        if self.get_error is not None:
            raise self.get_error
        if Key not in self.objects:
            raise S3Error('NoSuchKey', 404)
        if self.readback_error is not None:
            raise self.readback_error
        raw, etag = self.objects[Key]
        return {'Body': BytesIO(raw), 'ContentLength': len(raw), 'ETag': etag} | self.readback

    def put_object(self, *, Bucket, Key, Body, ContentType, **condition):
        self.events.append('s3:put')
        assert (Bucket, Key, ContentType, condition) == (
            'reader-assets-v2', KEY, 'application/json', {'IfNoneMatch': '*'})
        if self.put_fault == 'before':
            raise TimeoutError(PRIVATE)
        if Key in self.objects:
            raise S3Error('ConditionalConflict', self.conflict)
        self.objects[Key] = Body, ETAG
        if self.put_fault == 'after':
            raise TimeoutError(PRIVATE)
        return {'ETag': ETAG, 'ResponseMetadata': {'HTTPStatusCode': 200, 'RetryAttempts': 0}} | self.ack


class LiveEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.reset_store()
        self.guard_action = lambda: True
        self.expired = TimeoutError('fixture lease expired')
        self.expire_at = None
        self.advance = Mock()
        self.hf_read = lambda raw: raw
        self.wire = Wire(self.before)
        self.enterContext(patch.object(self.wire, '_get', side_effect=self.resolve))

    def reset_store(self):
        self.events = []
        self.s3 = MemoryS3(self.events)
        self.store = S3ClaimStore(self.s3)

    def before(self):
        self.events.append('before')
        if len(self.events) == self.expire_at:
            raise self.expired

    def guard(self):
        self.events.append('guard')
        return self.guard_action()

    def resolve(self, host, target, maximum, *, allow_redirect):
        self.events.append('hf:get')
        self.assertEqual((host, target, maximum, allow_redirect), (
            'huggingface.co', '/buckets/vomebook/reader-assets-v2/resolve/' + KEY, 64 * 1024, True))
        return self.hf_read(self.s3.objects[KEY][0]), None

    def finish(self, raw=RAW, operation=OP):
        ref = evidence.commit(self.store, self.wire, operation, raw, guard=self.guard, before=self.before)
        self.advance(ref)
        return ref

    def reject(self, error=WriteUnconfirmed, **kwargs):
        with self.assertRaises(error) as caught:
            self.finish(**kwargs)
        self.advance.assert_not_called()
        return caught.exception

    def assert_steps(self, *expected):
        self.assertEqual([event for event in self.events if event != 'before'], list(expected))

    def assert_redacted(self, error):
        self.assertNotIn(PRIVATE, str(error))
        self.assertIsNone(error.__context__)
        self.assertIsNone(error.__cause__)

    def test_only_one_nonzero_lowercase_hex_operation_key(self):
        self.assertEqual(evidence.path(OP), KEY)
        for operation in ('0' * 32, OP.upper(), OP[:-1], OP + '0', OP + '\n', '../' + OP,
                          OP.encode(), None, 'ａ' * 32):
            with self.subTest(operation=operation):
                self.reject(ValueError, operation=operation)
        self.assertEqual(self.events, [])

    def test_one_create_with_fresh_guard_and_exact_independent_readback(self):
        ref = {'path': KEY, 'sha256': sha256(RAW).hexdigest()}
        self.assertEqual(self.finish(), ref)
        self.advance.assert_called_once_with(ref)
        self.assertEqual(self.s3.objects, {KEY: (RAW, ETAG)})
        self.assertEqual(self.events, TRACE)

    def test_canonical_bytes_and_envelope_discriminators_required_before_io(self):
        variants = [b'', RAW + b'\n', b'\xff', RAW.decode().encode('utf-16'), bytearray(RAW),
                    json.dumps(VALUE, ensure_ascii=False, separators=(',', ':')).encode(),
                    RAW.replace('é'.encode(), br'\u00e9'), RAW[:-1] + b',"v":1}',
                    RAW[:-1] + b',"n":NaN}', RAW[:-1] + b',"n":1e999}',
                    RAW.replace(b'"sample":', b'"sample":"duplicate","sample":'),
                    b'[' * 1500 + b']' * 1500, b'null', b'[]', b'{}']
        variants += [reader.encode(VALUE | change) for change in (
            {'v': True}, {'v': 1.0}, {'v': 2}, {'kind': 'other'}, {'operation': 'b' * 32})]
        for i, raw in enumerate(variants):
            with self.subTest(case=i):
                self.reject(ValueError, raw=raw)
        self.assertEqual(self.events, [])

    def test_inclusive_64_kib_bound(self):
        padding = 64 * 1024 - len(reader.encode(VALUE | {'padding': ''}))
        self.reject(ValueError, raw=reader.encode(VALUE | {'padding': 'x' * (padding + 1)}))
        self.assertEqual(self.events, [])
        raw = reader.encode(VALUE | {'padding': 'x' * padding})
        self.assertEqual(self.finish(raw), {'path': KEY, 'sha256': sha256(raw).hexdigest()})
        self.assertEqual(self.s3.objects, {KEY: (raw, ETAG)})

    def test_exact_existing_and_unconfirmed_absence_do_not_run_guard(self):
        self.s3.objects[KEY] = RAW, ETAG
        self.assertIn('observe only', str(self.reject()))
        self.assert_steps('s3:get')
        self.assertEqual(self.s3.objects, {KEY: (RAW, ETAG)})
        for reply in ((None, ETAG), (RAW, None), [None, None], None):
            with self.subTest(reply_type=type(reply)):
                self.reset_store()
                with patch.object(self.store, '_get', return_value=reply):
                    self.reject()
                self.assertEqual(self.events, ['before', 'before'])
        for error in (S3Error('NoSuchBucket', 404), TimeoutError(PRIVATE)):
            self.reset_store()
            self.s3.get_error = error
            self.assert_redacted(self.reject())
            self.assert_steps('s3:get')

    def test_guard_denial_including_truthy_non_true(self):
        for result in (False, None, 1):
            with self.subTest(result=result):
                self.reset_store()
                self.guard_action = lambda: result
                self.reject()
                self.assert_steps('s3:get', 'guard')
                self.assertEqual(self.s3.objects, {})

    def test_guard_sees_drift_after_absence_probe(self):
        drift = RuntimeError('fixture reviewed precondition drifted')
        get = self.s3.get_object

        def after_probe(**kwargs):
            try:
                return get(**kwargs)
            finally:
                self.guard_action = Mock(side_effect=drift)

        with patch.object(self.s3, 'get_object', side_effect=after_probe):
            self.assertIs(self.reject(RuntimeError), drift)
        self.assert_steps('s3:get', 'guard')
        self.assertEqual(self.s3.objects, {})

    def test_conditional_loss_never_adopts_even_an_identical_winner(self):
        def concurrent_create():
            self.s3.objects[KEY] = RAW, ETAG
            return True

        self.guard_action = concurrent_create
        for status in (409, 412):
            with self.subTest(status=status):
                self.reset_store()
                self.s3.conflict = status
                self.reject()
                self.assert_steps('s3:get', 'guard', 's3:put')
                self.assertEqual(self.s3.objects, {KEY: (RAW, ETAG)})

    def test_unknown_create_does_not_retry_or_observe_as_success(self):
        for fault in ('before', 'after'):
            with self.subTest(fault=fault):
                self.reset_store()
                self.s3.put_fault = fault
                self.assert_redacted(self.reject())
                self.assert_steps('s3:get', 'guard', 's3:put')
                self.assertEqual(self.s3.objects, {KEY: (RAW, ETAG)} if fault == 'after' else {})

    def test_bad_ack_or_fresh_s3_readback_stops_before_resolver(self):
        for fields in ({'ETag': 'W/"weak"'}, {'ResponseMetadata': {'HTTPStatusCode': 202}},
                       {'ResponseMetadata': {'HTTPStatusCode': 200, 'RetryAttempts': 1}}):
            self.reset_store()
            self.s3.ack = fields
            self.assert_redacted(self.reject())
            self.assert_steps('s3:get', 'guard', 's3:put')
            self.assertEqual(self.s3.objects, {KEY: (RAW, ETAG)})
        for fields, error in (({'ETag': '"other"'}, None), ({'Body': BytesIO(b'x' * len(RAW))}, None),
                              ({}, S3Error('NoSuchKey', 404)), ({}, TimeoutError(PRIVATE))):
            self.reset_store()
            self.s3.readback, self.s3.readback_error = fields, error
            self.assert_redacted(self.reject())
            self.assert_steps('s3:get', 'guard', 's3:put', 's3:get')
            self.assertEqual(self.s3.objects, {KEY: (RAW, ETAG)})

    def test_truthy_store_result_is_not_confirmation(self):
        with patch.object(self.store, '_put', return_value=1) as put:
            self.reject()
        put.assert_called_once_with(KEY, RAW, maximum=64 * 1024, IfNoneMatch='*')
        self.assert_steps('s3:get', 'guard')

    def test_missing_or_different_resolver_bytes_do_not_advance(self):
        for result in (None, RAW + b' ', bytearray(RAW)):
            self.reset_store()
            self.hf_read = lambda _: result
            self.reject()
            self.assertEqual(self.events, TRACE)
            self.assertEqual(self.s3.objects, {KEY: (RAW, ETAG)})
        self.reset_store()
        missing = WireError('unexpected HTTP status')
        self.hf_read = Mock(side_effect=missing)
        self.assertIs(self.reject(WireError), missing)
        self.assertEqual(self.events, TRACE)
        self.assertEqual(self.s3.objects, {KEY: (RAW, ETAG)})

    def test_expiry_brackets_absence_create_and_resolver(self):
        for at, event in enumerate(TRACE, 1):
            if event != 'before':
                continue
            with self.subTest(expiry_at=at):
                self.reset_store()
                self.expire_at = at
                self.assertIs(self.reject(TimeoutError), self.expired)
                self.assertEqual(self.events, TRACE[:at])
                self.assertEqual(self.s3.objects, {KEY: (RAW, ETAG)} if 's3:put' in self.events else {})


if __name__ == '__main__':
    unittest.main()
