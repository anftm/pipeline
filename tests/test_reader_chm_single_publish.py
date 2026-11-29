"""Small private S3 fixture, real CHM planner, journal and catalog-first coordinator."""
import gzip
import io
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from botocore.exceptions import ClientError

from scripts import reader_chm_single_publish as pub
from scripts import reader_image_history_publish_journal as journal

p, v3, legacy = pub.pin, pub.v3, pub.legacy
B, encode, sha = p.B, v3.encode, pub.sha


class Client:
    def __init__(self):
        self.meta = SimpleNamespace(config=SimpleNamespace(retries={'total_max_attempts': 1}))
        self.objects, self.gets = {}, []

    def add(self, bucket, key, raw):
        tag = '"' + sha(raw)[:16] + '"'
        self.objects[bucket.split('/')[1], key] = raw, tag
        return pub.version(raw, tag)

    def get_object(self, Bucket, Key, IfMatch=None):
        self.gets.append(Key)
        if (Bucket, Key) not in self.objects:
            raise ClientError({'Error': {'Code': 'NoSuchKey'}, 'ResponseMetadata': {'HTTPStatusCode': 404}}, 'GetObject')
        raw, tag = self.objects[Bucket, Key]
        if IfMatch and IfMatch != tag:
            raise ValueError('fixture IfMatch failed')
        return {'Body': io.BytesIO(raw), 'ContentLength': len(raw), 'ETag': tag,
                'ResponseMetadata': {'HTTPStatusCode': 200}}
    # Deliberately no put_object/delete/list method.


class SingleTests(unittest.TestCase):
    def setUp(self):
        self.client = c = Client()
        add = lambda path, raw: c.add(B, path, raw)
        self.reads = pub.Reads(c)
        self.key = 'Owner/Books\0书.chm'
        keysha = sha(self.key.encode())
        root = 'chapters/ebook/chm/' + 'a' * 64 + '/' + '1' * 16
        proc = 'reader-index/processing/stream-upload-' + 'a' * 32 + '.json'
        row = {'key': self.key, 'repo': 'Owner/Books', 'path': '书.chm', 'mode': 'chapter-stream', 'extension': 'chm',
               'source_extension': 'chm', 'source_sha256': 'a' * 64, 'source_revision': '2' * 40,
               'bucket': B, 'root': root, 'manifest': root + '/chapter-manifest.json', 'processing_roots': [proc]}
        index = encode({'version': 1, 'kind': 'ebook-chapter-stream-index', 'files': [row], 'failures': []})
        parts = [dict(path=name, bytes=len(body), sha256=add(root + '/' + name, body).sha256)
                 for name, body in [('chapter.xhtml', b'<p>fixture</p>'), ('search.gz', b'index')]]
        manifest = add(row['manifest'], encode({'chapters': parts[:1], 'search_index': parts[1]}))
        processing = add(proc, encode({'kind': 'reader-processing-roots', 'status': 'processing',
                             'release_policy': 'explicit-publisher-handoff', 'resources': [{'root': root, 'bucket': B}]}))
        base = {'v': 1, 'f': {}}
        self.before = gzip.compress(encode(base), mtime=0)
        before = add(legacy.SIDECAR, self.before)
        basepath = f'reader-index/snapshots/{before.sha256}/reader_assets.json.gz'
        raw = encode(pub.life.catalog_generation(base, now=p.NOW)[0])
        parent = add(legacy.CATALOG, raw)
        target = dict(base, f={self.key: pub.planner._route(row)})
        self.after = gzip.compress(encode(target), mtime=0)
        out = io.BytesIO()
        result = pub.planner.plan(io.BytesIO(raw), out, selection=pub.planner.ChmSelection(sha(index), keysha),
            index_wire=index, before_sidecar=self.before, after_sidecar=self.after,
            now=p.NOW, expected_parent_sha256=parent.sha256)
        self.cat_after = out.getvalue()
        self.snapshot = result['snapshot']['path']
        reading = {'kind': 'reader-reading-catalog', 'version': 3, 'files': {}, 'parent_generation': None,
                   'base_sidecar': v3.metadata(B, basepath, self.before)}
        first = v3.commit_catalog(None, reading, None, apply=False)['pointer']
        self.original = encode(first)
        vref = first['catalog']['path']
        successor = {k: v for k, v in reading.items() if k != 'generation'}
        successor.update(parent_generation=first['generation'], base_sidecar=v3.metadata(B,
                         f'reader-index/snapshots/{sha(self.after)}/reader_assets.json.gz', self.after))
        last = v3.commit_catalog(None, successor, first, apply=False)['pointer']
        s = pub.search
        fixed = {(B, basepath): add(basepath, self.before), (B, vref): add(vref, encode(reading)),
                 (B, p.INDEX): add(p.INDEX, index),
                 (s.BUCKET, s.KEY): c.add(s.BUCKET, s.KEY, s.make_pointer(p.SEARCH_GEN, None, '1' * 32)),
                 (s.BUCKET, p.SEARCH_MANIFEST): c.add(s.BUCKET, p.SEARCH_MANIFEST,
                     encode({'source_revisions': {row['repo']: p.SEARCH_REV}}))}
        pins = patch.multiple(p, BASE=basepath, KEY=keysha, FIXED=fixed, PROCESSING={proc: processing.sha256},
            MANIFEST_SHA=manifest.sha256, BEFORE=before, PARENT=parent, POINTER=add(v3.POINTER, self.original),
            READING=vref, GEN=first['generation'], NEXT_GEN=last['generation'], NEXT_POINTER=sha(encode(last)),
            SNAPSHOT=self.snapshot, CAT_TARGET=(sha(self.cat_after), len(self.cat_after)),
            SIDE_TARGET=(sha(self.after), len(self.after)))
        pins.start(); self.addCleanup(pins.stop)

    def test_prepare_uses_real_coordinator_and_returns_no_permit(self):
        before = dict(self.client.objects)
        with patch.object(legacy, 'publish_route_transition', wraps=legacy.publish_route_transition) as protocol:
            report = pub.run(self.reads)
        protocol.assert_called_once()
        self.assertEqual(report['observation']['state'], 'unclaimed-parents')
        self.assertEqual(report['observation']['snapshot'], 'absent')
        self.assertEqual(report['legacy_replay']['target_sha256'], p.CAT_TARGET[0])
        self.assertEqual(report['projected_pointer']['generation'], p.NEXT_GEN)
        self.assertFalse(any(report[name] for name in ('remote_writes', 'consumer_acceptance_proved',
            'publication_authorized', 'processing_released', 'recovery_authorized', 'deletion_authorized')))
        self.assertEqual(self.client.objects, before)
        self.assertIn('never use', report['clock_scope'])

    def test_crash_boundaries_inspection_never_runs_coordinator(self):
        seal = legacy.transition_seal(pub.KIND, p.PARENT, p.BEFORE, p.CAT_TARGET, p.SIDE_TARGET, self.original)
        self.client.add(B, self.snapshot, self.after)
        def claim(record):
            self.client.add(B, journal._path(p.PARENT.sha256), journal._encode(p.PARENT.sha256, record))
        def state():
            return pub.run(self.reads, inspect=True)['observation']['state']
        with patch.object(legacy, 'publish_route_transition', side_effect=AssertionError('must not resume')):
            claim(legacy.Record(seal, 'catalog-permitted'))
            self.assertEqual(state(), 'spent-catalog-no-replay')
            with self.assertRaisesRegex(ValueError, 'inspect only'):
                pub.run(self.reads)
            cat = self.client.add(B, legacy.CATALOG, self.cat_after)
            self.assertEqual(state(), 'catalog-observed-no-replay')
            claim(legacy.Record(seal, 'sidecar-permitted', cat.etag))
            self.assertEqual(state(), 'spent-sidecar-no-replay')
            side = self.client.add(B, legacy.SIDECAR, self.after)
            self.assertEqual(state(), 'sidecar-observed-no-replay')
            claim(legacy.Record(seal, 'legacy-observed', cat.etag, side.etag))
            self.assertEqual(state(), 'legacy-observed-no-v3-admission')
            claim(legacy.Record(seal, 'legacy-observed', cat.etag, '"other"'))
            self.assertEqual(state(), 'inspect-only-diverged')
            claim(legacy.Record('a' * 64, 'catalog-permitted'))
            self.assertEqual(state(), 'inspect-only-diverged')

    def test_pins_bundle_processing_and_same_bytes_changed_etag_block(self):
        bucket = B.split('/')[1]
        for path in [next(iter(p.PROCESSING)), p.INDEX, p.BASE, next(k for _, k in self.client.objects if k.endswith('chapter.xhtml'))]:
            with self.subTest(path=path), patch.dict(self.client.objects, {(bucket,path): (b'corrupt', '"bad"')}):
                with self.assertRaisesRegex(ValueError, 'bytes differ|full-object'):
                    pub.run(self.reads)
        with patch.dict(self.client.objects, {(bucket,p.BASE): (self.before, '"changed"')}):
            with self.assertRaisesRegex(ValueError, 'ETag'):
                pub.run(self.reads)
        self.client.add(B, self.snapshot, b'conflict')
        self.assertEqual(pub.run(self.reads, inspect=True)['observation']['state'], 'inspect-only-diverged')
        with self.assertRaisesRegex(ValueError, 'inspect only'):
            pub.run(self.reads)

    def test_closing_observation_detects_drift(self):
        orig = pub.review_legacy
        def drift(*args):
            result = orig(*args)
            self.client.add(B, pub.promotion.PREFIX + p.POINTER.sha256 + '.json', b'prior attempt')
            return result
        with patch.object(pub, 'review_legacy', side_effect=drift), self.assertRaisesRegex(ValueError, 'changed during'):
            pub.run(self.reads)

    def test_cli_scope_and_apply_refused_before_client_creation(self):
        args = ['--resource-json', json.dumps({'key_sha256': p.KEY}), '--output', 'new-test-report.json']
        with patch.object(pub, 'ConditionalCheckpointStore', side_effect=AssertionError('must not open transport')):
            for field in ['external_writers_stopped', 'plan_path', 'reviewed']:
                with self.assertRaisesRegex(ValueError, 'only the full'):
                    pub.main([args[0], json.dumps({'key_sha256': p.KEY, field: True}), *args[2:]])
            with patch('sys.stderr', new_callable=io.StringIO):
                for mode in (['--apply'], ['--recover', 'legacy-resume']):
                    with self.assertRaises(SystemExit): pub.main(args + mode)
            with self.assertRaisesRegex(ValueError, 'duplicate'):
                pub.main([args[0], '{"key_sha256":"wrong","key_sha256":"' + p.KEY + '"}', *args[2:]])

    def test_spool_refuses_tmp_and_restores_tempdir(self):
        with self.assertRaisesRegex(ValueError, 'workspace spool'):
            with pub._spool('/tmp'): self.fail('tmp not allowed')
        original = tempfile.tempdir
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as work:
            with pub._spool(work):
                self.assertEqual(Path(tempfile.gettempdir()).parent, Path(work))
            self.assertFalse(list(Path(work).iterdir()))
        self.assertEqual(tempfile.tempdir, original)


if __name__ == '__main__': unittest.main()
