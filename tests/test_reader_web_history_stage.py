import gzip
import io
import json
import os
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from botocore.awsrequest import AWSResponse
from botocore.exceptions import ClientError
from botocore.hooks import HierarchicalEmitter
import yaml

from scripts import reader_web_history_stage as s


def ident(raw):
    return len(raw), s.sha(raw)


class Lane(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.objects = {s.CATALOG: b'catalog'}
        self.hub = Mock(read_bytes=self.hub_get)
        self.client = Mock(get_object=self.get_object, put_object=Mock(side_effect=self.put),
                           meta=SimpleNamespace(events=HierarchicalEmitter(),
                                                config=SimpleNamespace(retries={'total_max_attempts': 1})))
        self.guard = Mock()
        self.original = b'original'
        self.src = 'VoiceOfML/MLMRL-Hub'
        pins, files, before, current = [], [], {}, {}
        for i in range(17):
            key = f'{self.src}\0{i}.html'
            pin = dict(key_sha256=s.sha(key.encode()), source_sha256=s.sha(self.original), source_bytes=8)
            row = dict(repo=self.src, path=f'{i}.html', key=key, source_sha256=pin['source_sha256'],
                       source_revision='06527a7019d61acc986be78b6e0e828ebf1d027a', mode='document-stream',
                       bucket=s.B, extension='html')
            for side in ('old', 'new'):
                body = f'{i}:{side}'.encode()
                root = 'documents/web/html/' + s.sha(body)
                path = root + '/document.html'
                n, h = ident(body)
                man = dict(version=1, kind='web-document-stream', path='document.html', source_extension='html',
                           source_sha256=pin['source_sha256'], bytes=n, sha256=h)
                raw = s.v3.encode(man)
                self.objects[path] = body
                self.objects[root + '/document-manifest.json'] = raw
                pin[side + '_manifest_sha256'] = s.sha(raw)
                route = {'m': 'h', 'b': s.B, 'p': path}
                if side == 'old':
                    pin.update(old_root=root, old_bytes=n, old_sha256=h)
                    before[key] = route
                else:
                    current[key] = route
                    row.update(object=path, manifest=root+'/document-manifest.json', bytes=n, sha256=h)
            pins.append(pin)
            files.append(row)
        historical = {'unchanged': {'s': 0}}
        candidate = s.v3.encode(dict(v=1, f=current | historical))
        self.packed = gzip.compress(candidate, compresslevel=9, mtime=0)
        self.objects[s.INDEX] = s.v3.encode(dict(version=1, kind='web-document-stream-index', files=files, failures=[]))
        for key, routes in [(s.OLD, before | historical), (s.SIDECAR, current)]:
            self.objects[key] = gzip.compress(s.v3.encode(dict(v=1, f=routes)), mtime=0)
        addr = s.sha(self.packed)
        self.path = f'reader-index/snapshots/{addr}/reader_assets.json.gz'
        stack.enter_context(patch.multiple(s, BEFORE=ident(self.objects[s.OLD]), CURRENT=ident(self.objects[s.SIDECAR]),
                            live_index=lambda raw, pin=ident(self.objects[s.INDEX]): s.checked(raw, pin),
                            LIVE_INDEX_BYTES=len(self.objects[s.INDEX]), PARENT=ident(self.objects[s.CATALOG]),
                            SEMANTIC=s.sha(candidate), AFTER=ident(self.packed), cohort=lambda: pins,
                            REF=dict(bucket=s.B, path=self.path, bytes=len(self.packed), sha256=addr, role='runtime')))

    def hub_get(self, bucket, path):
        self.assertEqual(bucket, s.B)
        if path not in self.objects:
            raise FileNotFoundError
        return self.objects[path]

    def get_object(self, Bucket, Key):
        self.assertEqual(Bucket, s.BUCKET)
        if Key not in self.objects:
            raise ClientError({'Error': {'Code': 'NoSuchKey'}, 'ResponseMetadata': {'HTTPStatusCode': 404}}, 'GetObject')
        raw = self.objects[Key]
        return dict(Body=io.BytesIO(raw), ContentLength=len(raw), ETag='"tag"', ResponseMetadata={'HTTPStatusCode': 200})

    def put(self, **kwargs):
        request = SimpleNamespace(method='PUT', url=f'https://s3.hf.co/{s.B}/{self.path}',
                                  headers={'If-None-Match': b'*'})
        self.client.meta.events.emit('before-send.s3.PutObject', request=request)
        self.assertEqual(kwargs, dict(Bucket=s.BUCKET, Key=self.path, ContentType='application/gzip',
                                      IfNoneMatch='*', ContentLength=len(self.packed), Body=self.packed))
        self.assertNotIn(self.path, self.objects)
        self.objects[self.path] = kwargs['Body']
        return dict(ETag='"tag"', ResponseMetadata={'HTTPStatusCode': 200, 'RetryAttempts': 0})

    def fetch(self, url):
        self.assertTrue(url.startswith(f'https://huggingface.co/datasets/{self.src}/resolve/06527a7019d61acc986be78b6e0e828ebf1d027a/'))
        f = io.BytesIO(self.original)
        f.status, f.headers = 200, {}
        return f

    def execute(self, mode='stage'):
        if mode == 'inspect-target':
            return s.inspect_target(lambda: s.Reads(self.client), lambda: self.hub)
        return s.run(mode, s.Reads(self.client), self.hub, guard=self.guard,
                     originals=lambda rows: s.verify_originals(rows, self.fetch))

    def test_prepare_then_one_verified_put_then_verify_only(self):
        initial = dict(self.objects)
        self.assertEqual(self.execute('prepare')['status'], 'prepared-absent')
        self.assertEqual(self.objects, initial)
        self.assertEqual(self.execute()['status'], 'staged-verified')
        self.assertEqual(self.execute()['status'], 'verified-existing')
        self.assertEqual(self.objects, initial | {self.path: self.packed})
        self.client.put_object.assert_called_once()

    def test_no_write_on_drift_and_wrong_original(self):
        for key in (s.CATALOG, s.INDEX, s.OLD, s.SIDECAR, next(k for k in self.objects if k.endswith('manifest.json'))):
            raw = self.objects[key]
            self.objects[key] = bytes(len(raw))
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.execute()
            self.objects[key] = raw
        self.original = b'BADBYTES'
        with self.assertRaises(ValueError):
            self.execute()
        self.client.put_object.assert_not_called()

    def test_divergent_lanes_never_write(self):
        self.hub.read_bytes = Mock(return_value=self.packed)
        with self.assertRaisesRegex(ValueError, 'only on S3'):
            self.execute()
        self.objects[self.path] = bytes(len(self.packed))
        with self.assertRaisesRegex(ValueError, 'conflict'):
            self.execute()
        self.objects[self.path] = self.packed
        self.hub.read_bytes.return_value = b'bad'
        with self.assertRaisesRegex(ValueError, 'checksum'):
            self.execute()
        self.client.put_object.assert_not_called()

    def test_lost_ack_and_post_write_drift_observe_only(self):
        def lost(**kw):
            self.put(**kw)
            raise TimeoutError
        self.client.put_object.side_effect = lost
        with self.assertRaises(s.WriteUnconfirmed):
            self.execute()
        # Even if original prerequisites disappear, inspection must reach both lanes.
        del self.objects[s.CATALOG], self.objects[s.INDEX], self.objects[s.SIDECAR]
        result = self.execute('inspect-target')
        self.assertEqual((result['s3'], result['hub_runtime'], result['status']),
                         ('verified', 'verified', 'target-verified'))
        self.assertEqual(result['parent'], 'not-requested')
        self.assertEqual(result['remote_writes'], 0)
        self.client.put_object.assert_called_once()

    def test_bad_readback_etag_is_not_success(self):
        def put(**kw):
            return self.put(**kw) | {'ETag': '"other"'}
        self.client.put_object.side_effect = put
        with self.assertRaises(s.WriteUnconfirmed):
            self.execute()
        self.client.put_object.assert_called_once()

    def test_real_botocore_signed_put_without_network(self):
        with patch.dict(os.environ, {'HF_S3_ACCESS_KEY_ID': 'test', 'HF_S3_SECRET_ACCESS_KEY': 'test'}, clear=True):
            client = s.S3ClaimStore()._client
        self.assertFalse(hasattr(s.GetOnly(client), 'put_object'))
        seen = []
        def send(request):
            self.assertEqual(request.url, 'https://s3.hf.co/vomebook/reader-assets-v2/' + self.path)
            self.assertEqual(request.headers['If-None-Match'], b'*')
            self.assertIn(b'if-none-match', request.headers['Authorization'])
            self.assertEqual(request.body.read(), self.packed)
            seen.append(request.url)
            return AWSResponse(request.url, 200, {'ETag': '"tag"'}, SimpleNamespace(stream=lambda: iter(())))
        with patch.object(client._endpoint.http_session, 'send', send):
            self.assertEqual(s.create_once(client, self.packed), '"tag"')
        self.assertEqual(len(seen), 1)

    def test_inspection_reports_each_lane_on_partial_readback(self):
        self.assertEqual(self.execute('inspect-target')['status'], 'target-absent')
        self.hub.read_bytes = Mock(side_effect=PermissionError)
        result = self.execute('inspect-target')
        self.assertEqual((result['status'], result['s3'], result['hub_runtime']),
                         ('target-unconfirmed', 'absent', 'unconfirmed'))
        self.hub.read_bytes = Mock(return_value=self.packed)
        self.assertEqual(self.execute('inspect-target')['status'], 'target-unconfirmed')
        self.objects[self.path] = b'conflict'
        result = self.execute('inspect-target')
        self.assertEqual((result['status'], result['s3'], result['hub_runtime']),
                         ('target-unconfirmed', 'unconfirmed', 'verified'))
        self.client.put_object.assert_not_called()

    def test_inspection_starts_each_lane_even_if_other_client_unavailable(self):
        broken = Mock(side_effect=FileNotFoundError)
        res = s.inspect_target(broken, lambda: self.hub)
        self.assertEqual((res['s3'], res['hub_runtime']), ('unconfirmed', 'absent'))
        res = s.inspect_target(lambda: s.Reads(self.client), broken)
        self.assertEqual((res['s3'], res['hub_runtime']), ('absent', 'unconfirmed'))

    def test_local_presend_failure_is_not_a_put(self):
        self.client.meta.config.retries = {'total_max_attempts': 2}
        with self.assertRaisesRegex(ValueError, 'single-attempt'):
            self.execute()
        self.client.put_object.assert_not_called()

    def test_second_guard_stops_create(self):
        self.guard.side_effect = [None, ValueError('lost reservation')]
        with self.assertRaises(ValueError):
            self.execute()
        self.client.put_object.assert_not_called()


class FrozenBoundary(unittest.TestCase):
    def test_real_pins(self):
        pins = s.cohort()
        self.assertEqual(len({x['key_sha256'] for x in pins}), 17)
        self.assertEqual(sum(x['source_bytes'] for x in pins), 5279682)
        self.assertNotEqual(s.AFTER, s.CURRENT)

    def test_dispatch_and_non_reusable_run_reservation(self):
        with patch.object(s, 'writer_guard'), patch.dict(os.environ, dict(GITHUB_RUN_NUMBER='12', READER_PAUSED='true',
                          GC_APPLY='false', WEB_HISTORY_STAGE_RUN_NUMBER='12'), clear=True):
            s.central_guard('stage')
            os.environ['GITHUB_RUN_NUMBER'] = '13'
            with self.assertRaises(ValueError):
                s.central_guard('stage')
            s.central_guard('prepare')
            os.environ['READER_PAUSED'] = 'false'
            s.central_guard('inspect-target')
            with self.assertRaises(ValueError):
                s.central_guard('prepare')
        path = Path(__file__).resolve().parents[1] / '.github/workflows/reader-v3-publish.yml'
        job = yaml.load(path.read_text(), Loader=yaml.BaseLoader)['jobs']['publish']
        step, = [x for x in job['steps'] if 'scripts.reader_web_history_stage' in x.get('run', '')]
        self.assertEqual(step['if'], "inputs.operation == 'stage-web-history'")
        self.assertIn("'false:{}') mode=prepare", step['run'])
        self.assertIn("'false:{\"target_only\":true}') mode=inspect-target", step['run'])
        self.assertNotIn("'true:{\"target_only\":true}'", step['run'])
        generic, = [x for x in job['steps'] if x.get('id') == 'operation']
        self.assertIn("inputs.operation != 'stage-web-history'", generic['if'])
