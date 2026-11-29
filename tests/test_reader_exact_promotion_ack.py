"""Offline transaction tests: real projection verifier and conditional S3 adapter."""
from datetime import datetime, timedelta, timezone
import gzip
from io import BytesIO
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from scripts import reader_exact_promotion_ack as ack
import httpx

v3 = ack.v3


class Objects:
    def __init__(self):
        self.raw, self.puts = {}, []
        self.mode = None
        self.meta = SimpleNamespace(config=SimpleNamespace(retries={'total_max_attempts': 1}))

    def read_bytes(self, bucket, path):
        assert bucket == v3.ASSETS
        if self.mode == 'stale hub' and self.puts and path == self.puts[-1]['Key']:
            return b'{}'
        return self.raw[path]

    def get_object(self, Bucket, Key):
        assert Bucket == 'reader-assets-v2'
        raw = self.raw[Key]
        tag = '"' + ack.digest(raw) + '"'
        if self.puts and Key == self.puts[-1]['Key']:
            if self.mode == 'bad bytes':
                raw += b' '
            if self.mode == 'bad etag':
                tag = '"other"'
        if self.mode == 'weak':
            tag = 'W/' + tag
        length = ack.MAX_HISTORY + 1 if self.mode == 'oversize' else len(raw)
        return dict(Body=BytesIO(raw), ContentLength=length, ETag=tag)

    def put_object(self, **kw):
        self.puts.append(kw)
        assert kw['Bucket'] == 'reader-assets-v2' and kw['IfMatch'] == '"' + ack.digest(self.raw[kw['Key']]) + '"'
        if self.mode == '412':
            exc = RuntimeError('SENSITIVE response')
            exc.response = {'ResponseMetadata': {'HTTPStatusCode': 412, 'RetryAttempts': 0}}
            raise exc
        self.raw[kw['Key']] = kw['Body']
        if self.mode == 'lost':
            raise OSError('SENSITIVE URL')
        return dict(ETag='"' + ack.digest(kw['Body']) + '"', ResponseMetadata={'HTTPStatusCode': 200, 'RetryAttempts': 0})


class ExactAck(unittest.TestCase):
    def setUp(self):
        self.obj = Objects()
        self.base = {'v': 1, 'f': {'book': {'s': 2, 'm': 'e', 'p': 'chapter-manifest.json',
                     'b': v3.ASSETS, 'f': 'document.epub', 'fb': v3.ASSETS}}}
        base = gzip.compress(v3.encode(self.base), mtime=0)
        b = v3.metadata(v3.ASSETS, f'reader-index/snapshots/{ack.digest(base)}/reader_assets.json.gz', base)
        c = dict(version=3, kind='reader-reading-catalog', files={}, parent_generation='e'*64, base_sidecar=b)
        gen = self.gen = c['generation'] = v3.text.digest(c)
        catalog = json.dumps(c, indent=2).encode()
        self.ref = ref = v3.metadata(v3.ASSETS, f'reader-index/v3/generations/{gen}/catalog.json', catalog)
        self.pointer = dict(version=1, kind='reader-reading-pointer', generation=gen, catalog=ref, resources=[ref])
        self.path = f'reader-index/v3/promotions/{gen}.json'
        self.h = dict(version=1, kind='reader-reading-promotion', generation=gen, parent_generation='e'*64,
                      resources=[ref], retention_days=30, created_at='2020-01-01T00:00:00Z',
                      unrelated={'retain': [1, 'exact']}, acks={'hf': False, 'pages': False})
        self.obj.raw.update({v3.POINTER: v3.encode(self.pointer)+b'\n', ref['path']: catalog, b['path']: base})
        self.obj.raw[self.path] = v3.encode(self.h)
        self.pins = dict(expected_generation=gen, expected_pointer_sha256=ack.digest(self.obj.raw[v3.POINTER]),
                         expected_promotion_sha256=ack.digest(self.obj.raw[self.path]))
        self.meta = dict(generation=gen, catalog_sha256=ref['sha256'], files=0)
        self.docs = {s: {**json.loads(v3.encode(self.base)), 'v3': self.meta.copy()} for s in ack.URL}
        self.status = {s: dict(version=1, surface=s, active=True, **self.meta) for s in ack.URL}
        def serve(request):
            self.assertEqual(request.method, 'GET')
            self.assertNotIn('authorization', request.headers)
            for s in ack.URL:
                raw = json.dumps(self.docs[s], indent=2).encode()
                status = dict(self.status[s])
                if s == 'pages':
                    raw = gzip.compress(raw, mtime=0)
                    status = {'reader_contract': 'pdf-reading-v3-v1', 'sidecar_sha256': ack.digest(raw), **status}
                if str(request.url) in (ack.URL[s], ack.PROJECTION[s]):
                    data = raw if str(request.url) == ack.PROJECTION[s] else v3.encode(status)
                    return httpx.Response(200, stream=httpx.ByteStream(data))
            self.fail('unexpected URL')
        self.http = httpx.Client(transport=httpx.MockTransport(serve))
        self.addCleanup(self.http.close)
        self.guard = Mock()

    def execute(self, apply=True):
        return ack.run(self.pins, hub=self.obj, s3=ack.S3ClaimStore(self.obj), http=self.http, apply=apply, guard=self.guard)

    def test_preview_apply_completed(self):
        before = self.obj.raw.copy()
        with patch.object(self.http, 'stream', wraps=self.http.stream) as stream:
            self.assertEqual(self.execute(False)['status'], 'verified_only')
            self.assertEqual(self.obj.raw, before)
            self.assertFalse(self.obj.puts)
            self.guard.assert_not_called()
            start = datetime.now(timezone.utc) - timedelta(seconds=1)  # observer timestamps have second precision
            result = self.execute()
            self.assertEqual(result['status'], 'applied')
            self.assertFalse(result['retirement_authorized'])
            self.assertEqual([k for k in before if before[k] != self.obj.raw[k]], [self.path])
            after = json.loads(self.obj.raw[self.path])
            self.assertEqual(after, {**self.h, 'acks': dict.fromkeys(ack.URL, True), 'receipts': result['consumers']})
            for surface, receipt in result['consumers'].items():
                self.assertIs(receipt['projection_verified'], True)
                self.assertEqual(receipt['checked_url'], ack.URL[surface])
                self.assertGreaterEqual(ack.timestamp(receipt['checked_at']), start)
            self.pins['expected_promotion_sha256'] = result['promotion_sha256']
            self.assertEqual(self.execute()['status'], 'already_acknowledged')
            self.assertEqual(stream.call_count, 12)  # both statuses AND independent projections each time
            self.assertEqual(len(self.obj.puts), 1)
            self.assertEqual(self.obj.raw[self.path], v3.encode(after))
            del self.docs['hf']['f']['book']['fb']
            with self.assertRaises(ack.Rejected):
                self.execute(False)

    def test_status_without_full_projection_fails_each_site(self):
        for s, doc in self.docs.items():
            row = doc['f']['book']
            for target, changes in ((row, {'fb': 'other'}), (row, {'s': 2.0}), (row, {'new': 0}),
                                    (doc, {'v': True}), (doc, {'f': {}}), (doc, {'extra': 1}),
                                    (doc['v3'], {'files': False}), (doc['v3'], {'catalog_sha256': 'a'*64}),
                                    (doc['v3'], {'generation': 'b'*64}), (self.status[s], {'active': 1}),
                                    (self.status[s], {'generation': 'b'*64})):
                with self.subTest(s=s, changes=changes), patch.dict(target, changes), self.assertRaises(ack.Rejected):
                    self.execute()
            with patch.dict(doc), self.assertRaises(ack.Rejected):
                del doc['v3']
                self.execute()
        for field in ('sidecar_sha256', 'reader_contract'):
            with patch.dict(self.status['pages'], {field: 'incorrect'}), self.assertRaises(ack.Rejected):
                self.execute()
        self.assertFalse(self.obj.puts)

    def test_no_stale_generation_or_raw_pins(self):
        for field in self.pins:
            with self.subTest(field=field), patch.dict(self.pins, {field: '0'*64}), self.assertRaises(ack.Rejected):
                self.execute()
        self.obj.raw[self.ref['path']] += b' '
        with self.assertRaises(ValueError):
            self.execute()
        self.assertFalse(self.obj.puts)

    def test_pinned_but_invalid_history(self):
        for changes in ({'parent_generation': 'd'*64}, {'resources': []}, {'retention_days': 29},
                        {'created_at': 'not UTC time'}, {'acks': dict.fromkeys(ack.URL, True)},
                        {'acks': {'pages': 0, 'hf': 0}}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.obj.raw[self.path] = raw = v3.encode({**self.h, **changes})
                self.pins['expected_promotion_sha256'] = ack.digest(raw)
                self.execute()
        self.assertFalse(self.obj.puts)

    def test_drift_after_observation_no_put(self):
        verify = ack.observe_exact
        for key in (v3.POINTER, self.ref['path'], self.path):
            previous = self.obj.raw[key]
            def drift(*args):
                result = verify(*args)
                self.obj.raw[key] += b'\n'
                return result
            with self.subTest(key=key), patch.object(ack, 'observe_exact', drift), self.assertRaises(ValueError):
                self.execute()
            self.obj.raw[key] = previous
        self.guard.side_effect = [None, RuntimeError('main moved')]
        with self.assertRaises(RuntimeError):
            self.execute()
        self.assertFalse(self.obj.puts)

    def test_no_replay_after_unknown_conflict_or_readback_mismatch(self):
        for mode in ('lost', '412', 'bad bytes', 'bad etag', 'stale hub'):
            with self.subTest(mode=mode):
                self.obj.mode = mode
                self.obj.raw[self.path] = v3.encode(self.h)
                self.obj.puts.clear()
                with self.assertRaises(ack.Rejected if mode == '412' else ack.WriteUnconfirmed):
                    self.execute()
                self.assertEqual(len(self.obj.puts), 1)
                self.assertEqual(self.obj.puts[0]['Key'], self.path)
                self.assertEqual(self.obj.raw[self.path] == v3.encode(self.h), mode == '412')

    def test_get_must_be_bounded_and_strong(self):
        for mode in ('weak', 'oversize'):
            with self.subTest(mode=mode), self.assertRaises(ValueError):
                self.obj.mode = mode
                self.execute()
        self.assertFalse(self.obj.puts)
        self.obj.meta.config.retries = {'total_max_attempts': 2}
        with self.assertRaises(ValueError):
            self.execute()

    def test_schema_and_safe_error_output(self):
        for value in ({**self.pins, 'checked_at': 'old'}, {}, {**self.pins, 'expected_generation': 'x'}):
            with self.assertRaises(ValueError):
                ack.parse_pins(json.dumps(value))
        self.assertEqual(ack.parse_pins(json.dumps(self.pins)), self.pins)
        with tempfile.TemporaryDirectory() as tmp, patch.object(v3, 'CentralHubStore', side_effect=OSError('SENSITIVE')):
            out = Path(tmp)/'report'
            with self.assertRaises(SystemExit) as error:
                ack.main(['--resource-json', json.dumps(self.pins), '--output', str(out)])
            self.assertNotIn('SENSITIVE', str(error.exception))
            self.assertFalse(out.exists())
            self.assertEqual(list(Path(tmp).iterdir()), [])

    def test_atomic_report_failure_after_write_never_replays(self):
        s3 = ack.S3ClaimStore(self.obj)
        with (tempfile.TemporaryDirectory() as tmp, patch.object(v3, 'CentralHubStore', return_value=self.obj),
              patch.object(ack, 'S3ClaimStore', return_value=s3), patch.object(ack.httpx, 'Client', return_value=self.http),
              patch.object(ack, '_owner', return_value=('123', '1', 'a'*40)), patch.object(ack, 'GitHub'),
              patch.dict(os.environ, GH_TOKEN='unused')):
            out = Path(tmp)/'report'
            argv = ['--resource-json', json.dumps(self.pins), '--output', str(out), '--apply']
            with patch.object(os, 'link', side_effect=OSError('SENSITIVE')), self.assertRaisesRegex(SystemExit, 'do not replay'):
                ack.main(argv)
            self.assertEqual(len(self.obj.puts), 1)
            self.assertEqual(list(Path(tmp).iterdir()), [])
            out.write_bytes(b'prior')
            with self.assertRaisesRegex(SystemExit, 'new report'):
                ack.main(argv)
            self.assertEqual(out.read_bytes(), b'prior')
            self.assertEqual(len(self.obj.puts), 1)

    def test_writer_requires_exact_manual_main(self):
        head = '1'*40
        env = dict(GITHUB_ACTIONS='true', GITHUB_REPOSITORY='anftm/pipeline', GITHUB_RUN_ID='123',
                   GITHUB_WORKFLOW='Reader/桶 · Publish v3 Reading Generation', GITHUB_RUN_ATTEMPT='1',
                   GITHUB_REF='refs/heads/main', GITHUB_SHA=head, GITHUB_WORKFLOW_SHA=head, GH_TOKEN='unused',
                   GITHUB_WORKFLOW_REF='anftm/pipeline/.github/workflows/reader-v3-publish.yml@refs/heads/main',
                   GITHUB_EVENT_NAME='workflow_dispatch', READER_V3_WRITE_PROTOCOL=v3.PROTOCOL)
        with patch.dict(os.environ, env, clear=True), patch.object(ack, 'GitHub') as api:
            ack.writer_guard()
            api.return_value.check_main.assert_called_once_with(head)
            for key in ('GITHUB_RUN_ATTEMPT', 'GITHUB_EVENT_NAME', 'GITHUB_REF', 'GITHUB_WORKFLOW_REF',
                        'GITHUB_WORKFLOW_SHA', 'GITHUB_REPOSITORY', 'READER_V3_WRITE_PROTOCOL'):
                with self.subTest(key=key), patch.dict(os.environ, {key: '2'}), self.assertRaises((ValueError, RuntimeError)):
                    ack.writer_guard()
            api.return_value.check_main.side_effect = RuntimeError('stale checkout')
            with self.assertRaises(RuntimeError):
                ack.writer_guard()


if __name__ == '__main__':
    unittest.main()
