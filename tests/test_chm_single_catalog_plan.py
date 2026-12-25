import copy
import gzip
import hashlib
import io
import json
import unittest
from unittest.mock import patch

from scripts import build_reader_assets_v2_sidecar as builder, chm_single_catalog_plan as chm
from scripts import publish_reader_v3 as reader, reader_gc_graph as gc, reader_gc_stream as stream
from scripts import reader_image_history_catalog as catalog, reader_lifecycle as life


B = chm.BUCKET
KEY = 'Owner/Books\0历史/书.CHM'
ROOT = 'chapters/ebook/chm/' + 'a' * 64 + '/' + '1' * 16
MANIFEST = ROOT + '/chapter-manifest.json'
NOW = '2026-11-29T02:00:00Z'
EXTRA = 'documents/web/html/extra/document.html'


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def pack(value):
    return gzip.compress(reader.encode(value), mtime=0)


class AdditionTests(unittest.TestCase):
    def setUp(self):
        self.row = {'key': KEY, 'repo': 'Owner/Books', 'path': '历史/书.CHM', 'source_revision': 'c' * 40,
                    'extension': 'chm', 'source_extension': 'chm', 'mode': 'chapter-stream',
                    'bucket': B, 'source_sha256': 'a' * 64, 'root': ROOT, 'manifest': MANIFEST}
        self.index = {'kind': 'ebook-chapter-stream-index', 'version': 1, 'files': [self.row], 'failures': []}
        self.before = {'v': 1, 'f': {'other': {'s': 2, 'm': 'h', 'b': B, 'p': EXTRA}}, 'opaque': [True]}
        self.after = copy.deepcopy(self.before)
        builder.add_index(self.after['f'], self.index, {'chm': 'e'}, B, chapters=True)
        self.parent, self.old = life.catalog_generation(self.before, now=NOW)
        self.prior = self.parent['generations'][self.old]
        self.prior['references'].append({'bucket': life.PDF_OCR_INPUT_BUCKET, 'path': MANIFEST})
        self.old_snapshot = f'reader-index/generations/{self.old}/reader_assets.json.gz'
        self.prior['snapshot'] = {'bucket': B, 'path': self.old_snapshot, 'sha256': sha(pack(self.before)),
                                  'bytes': len(pack(self.before))}
        self.parent['retired_generations'] = {'2' * 32: {'opaque': [1, '历史']}}
        self.past = '3' * 32
        self.historical = 'documents/text/past/document.txt'
        self.parent['generations'][self.past] = {'generation': self.past, 'status': 'superseded',
                                                 'references': [{'bucket': B, 'path': self.historical}]}

    def plan(self, **opts):
        raw, index = map(reader.encode, (self.parent, self.index))
        args = dict(selection=chm.ChmSelection(sha(index), sha(KEY.encode())), index_wire=index,
                    before_sidecar=pack(self.before), after_sidecar=pack(self.after),
                    expected_parent_sha256=sha(raw), now=NOW)
        self.target = io.BytesIO()
        return chm.plan(io.BytesIO(raw), self.target, **(args | opts))

    def reject(self, pattern, **opts):
        with self.assertRaisesRegex(ValueError, pattern):
            self.plan(**opts)
        self.assertEqual(self.target.getvalue(), b'')

    def test_stream_history_and_actual_consumers(self):
        with patch.object(catalog.retirement, 'record', side_effect=AssertionError('no retirement')):
            result = self.plan()
        raw = self.target.getvalue()
        new = result['generation']
        parsed, digest = stream.catalog_json([raw], deduplicate_references=False)
        identity, _ = stream.catalog_identity([raw])
        self.assertEqual(digest, result['target_sha256'])
        self.assertEqual(identity['current'], new)
        self.assertEqual(identity['bound_sidecar_sha256'], sha(reader.encode(self.after)))
        current = parsed['generations'][new]
        expected_refs = self.prior['references'] + [{'bucket': B, 'path': MANIFEST}]
        self.assertCountEqual(current['references'], expected_refs)
        _, expected_id = life.catalog_generation(self.after, self.parent, references=expected_refs, now=NOW)
        self.assertEqual(new, expected_id)
        self.assertEqual(current['snapshot'], {'bucket': B, 'path': f'reader-index/generations/{new}/reader_assets.json.gz',
                                               'sha256': sha(pack(self.after)), 'bytes': len(pack(self.after))})
        expected = copy.deepcopy(self.parent)
        expected['generations'][self.old].update(status='superseded', superseded_at=NOW)
        expected['current']['generation'] = new
        out = json.loads(raw)
        del out['generations'][new]
        self.assertEqual(out, expected)
        self.assertIsNone(result['retirement_hint'])
        self.assertFalse(result['publication_authorized'] or result['deletion_authorized'])
        # Exercise the GC's default deduplicating read and reference walk, not just json.loads.
        graph = gc.ReferenceGraph(None)
        graph.files = {B: {EXTRA, MANIFEST, self.historical, self.old_snapshot, current['snapshot']['path']},
                       life.PDF_OCR_INPUT_BUCKET: {MANIFEST}}
        graph.ordered = {b: sorted(paths) for b, paths in graph.files.items()}
        graph.process(gc.CATALOG_REF, stream.catalog_json([raw])[0])
        self.assertFalse(graph.blockers or graph.deferred)
        self.assertTrue({(B, MANIFEST), (life.PDF_OCR_INPUT_BUCKET, MANIFEST), (B, EXTRA),
                         (B, self.historical), (B, self.old_snapshot), (B, current['snapshot']['path'])} <= graph.references)
        v3 = {'version': 3, 'kind': 'reader-reading-catalog', 'files': {}}
        v3['generation'] = reader.text.digest(v3)
        decoded, _ = stream.graph_json([pack(self.after)], compressed=True)
        self.assertEqual(reader.project_sidecar(decoded, v3)['f'], self.after['f'])

    def test_exact_delta_and_bindings(self):
        self.reject('exact catalog parent', expected_parent_sha256=None)
        self.reject('parent digest', expected_parent_sha256='0' * 64)
        self.reject('index wire', selection=chm.ChmSelection('0' * 64, sha(KEY.encode())))
        self.reject('missing or ambiguous', selection=chm.ChmSelection(sha(reader.encode(self.index)), '0' * 64))
        self.reject('already present', before_sidecar=pack(self.after))
        self.reject('duplicate sidecar', after_sidecar=gzip.compress(b'{"v":1,"f":{},"f":{}}'))
        for change in (lambda a: a.update(opaque=[1]), lambda a: a['f'].pop('other'),
                       lambda a: a['f'].update(other2=a['f'][KEY]), lambda a: a['f']['other'].update(m='p'),
                       lambda a: a['f'][KEY].update(c=EXTRA), lambda a: a['f'][KEY].update(cb=life.PDF_OCR_INPUT_BUCKET),
                       lambda a: a['f'][KEY].update(f=EXTRA), lambda a: a['f'][KEY].update(s=2.0)):
            other = copy.deepcopy(self.after)
            change(other)
            self.reject('exact one-key', after_sidecar=pack(other))
        self.prior['references'].append({'bucket': B, 'path': MANIFEST})
        self.reject('already referenced')
        self.prior['references'] = []
        self.reject('cover the before')
        self.prior['sidecar_sha256'] = '0' * 64
        self.reject('bind the before')

    def test_canonical_row_gates(self):
        for changes in ({'bucket': 'foreign'}, {'repo': 'Other/Repo'}, {'path': 'not.chm'}, {'fallback': EXTRA},
                        {'extension': 'epub'}, {'source_extension': 'mobi'}, {'mode': 'html'},
                        {'source_revision': None}, {'source_sha256': 'd' * 64}, {'root': ROOT + '/..'},
                        {'manifest': MANIFEST + '.bak'}):
            with self.subTest(changes=changes):
                self.index['files'] = [self.row | changes]
                self.reject('exact canonical CHM|exact source bundle')
        self.index['files'] = [self.row, self.row]
        self.reject('ambiguous')
        self.index['files'] = [self.row]
        self.index['failures'] = [{'key': KEY}]
        self.reject('canonical failure')

    def test_sidecar_alias_not_a_new_ref(self):
        self.before['f']['other'].update(p=MANIFEST)
        self.after['f']['other'].update(p=MANIFEST)
        self.reject('add exactly')

    def test_original_replacement_rejects_no_removed_or_foreign_removed(self):
        for removed in (frozenset(), (life.PDF_OCR_INPUT_BUCKET, EXTRA)):
            target = io.BytesIO()
            with self.assertRaisesRegex(ValueError, 'removed route reference'):
                catalog.plan_route_transition(io.BytesIO(b''), target, now=NOW, removed=removed,
                    verified_delta=('x', 'y', {(B, EXTRA)}, {(B, EXTRA), (B, MANIFEST)}), after_sidecar=pack(self.after))
            self.assertEqual(target.getvalue(), b'')
