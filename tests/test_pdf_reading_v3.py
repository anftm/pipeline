"""Local fixtures for v3 validation precedence and bundle formats."""

import hashlib
import json
from pathlib import Path
import struct
import tempfile
import unittest
from xml.etree import ElementTree as ET

import pymupdf

from scripts import pdf_reading_v3 as v3, pdf_text_layer as text, shared
from tests.test_pdf_text_layer import raw_page


SOURCE = 'a' * 64
BUCKET = shared.READER_ASSETS_BUCKET
SVG = '<svg xmlns="http://www.w3.org/2000/svg" width="100pt" height="200">{}</svg>'


def ref(path, raw=b'fixture', *, bucket=BUCKET, role='runtime'):
    return {'bucket': bucket, 'path': path, 'sha256': hashlib.sha256(raw).hexdigest(),
            'bytes': len(raw), 'role': role}


def dataset(path='书/Title.DJVU'):
    return {'kind': 'dataset-source', 'repo': 'VoiceOfML/books', 'path': path,
            'revision': 'b' * 40, 'sha256': SOURCE, 'bytes': 512 * 1024 * 1024, 'role': 'runtime'}


def source_key(primary):
    return primary['repo'] + '\0' + primary['path']


class ResourceValidationTests(unittest.TestCase):
    def test_vector_checks_markup_before_dimensions_and_keeps_parse_errors(self):
        valid = SVG.format('<defs><path id="p" d="M0 0"/></defs><use href="#p" fill="url(\'#p\')"/>')
        self.assertEqual(v3.validate_vector_svg(valid.encode()), [100., 200.])
        cases = [
            (b'<!invalid', ValueError, 'size or declarations'),
            (b'<svg xmlns="http://www.w3.org/2000/svg">', ET.ParseError, 'no element found'),
            (b'<svg width="100" height="200"/>', ValueError, 'not a vector SVG'),
            (SVG.format('<image style="x"/>').encode(), ValueError, 'unsupported vector SVG element'),
            (SVG.format('<use onLoad="x" href="external"/>').replace('100pt', 'bad').encode(),
             ValueError, 'active SVG attribute'),
            (SVG.format('<use href="url(external)"/>').encode(), ValueError, 'external SVG dependency'),
            (SVG.format('<path fill="URL(external)"/>').encode(), ValueError, 'external SVG paint dependency'),
            (SVG.format('').replace('100pt', 'inf').encode(), ValueError, 'invalid SVG dimensions'),
        ]
        for raw, error, message in cases:
            with self.subTest(raw=raw), self.assertRaisesRegex(error, message):
                v3.validate_vector_svg(raw)

    def test_qualified_paths_and_sha_before_size_and_role(self):
        prefix = f'documents/pdf/book_1/{SOURCE}/'
        for path in ['objects/book', 'objects/a%20b', 'objects/a\x7fb', 'derived/子', prefix + 'document.pdf',
                     prefix + 'document-manifest.json', prefix + 'symbol-conversion.json']:
            with self.subTest(path=path):
                value = ref(path)
                self.assertIs(v3.resource(value), value)
        bad = {**ref('objects/book'), 'sha256': None, 'bytes': True, 'role': 'remote'}
        with self.assertRaisesRegex(ValueError, 'qualified resource bucket'):
            v3.resource({**bad, 'bucket': 'other', 'path': None})
        for path in [None, 'objects/', 'objects/./book', 'derived/../book', 'objects/a\\b', 'objects/a\n',
                     'objects/a?b', 'objects/a#b', prefix + 'other.json']:
            with self.subTest(path=path), self.assertRaisesRegex(ValueError, 'qualified resource path'):
                v3.resource({**bad, 'path': path})
        with self.assertRaisesRegex(ValueError, 'invalid SHA-256'):
            v3.resource(bad)
        with self.assertRaisesRegex(ValueError, 'qualified resource size'):
            v3.resource({**bad, 'sha256': SOURCE})
        with self.assertRaisesRegex(ValueError, 'qualified resource role'):
            v3.resource({**bad, 'sha256': SOURCE, 'bytes': 1})

    def test_pinned_dataset_paths_and_identity_are_checked_before_hashes(self):
        primary = dataset()
        self.assertIs(v3.validate_dataset_primary(primary, source_key(primary), SOURCE), primary)
        self.assertEqual(v3.primary_kind(primary), 'djvu')
        with self.assertRaisesRegex(ValueError, '^invalid dataset primary$'):
            v3.validate_dataset_primary({**primary, 'bucket': BUCKET, 'sha256': None}, None, None)
        for path in ['', '/book.pdf', 'a//b.pdf', 'a/../b.pdf', 'a/./b.pdf', 'a\\b.pdf', 'a%20b.pdf',
                     'a?b.pdf', 'a#b.pdf', 'a\x1fb.pdf', 'a\x7fb.pdf', 'a\ud800b.pdf', 'a.epub']:
            bad = {**dataset(path), 'sha256': None}
            with self.subTest(path=path), self.assertRaisesRegex(ValueError, 'pinned dataset primary identity'):
                v3.validate_dataset_primary(bad, source_key(bad), None)
        for changes in [{'repo': 'VoiceOfML/..'}, {'revision': 'main'}, {'bytes': True},
                        {'bytes': primary['bytes'] + 1}]:
            bad = {**primary, 'sha256': None, **changes}
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, 'pinned dataset primary identity'):
                v3.validate_dataset_primary(bad, source_key(bad), None)
        with self.assertRaisesRegex(ValueError, 'pinned dataset primary identity'):
            v3.validate_dataset_primary({**primary, 'sha256': None}, 'wrong', None)
        with self.assertRaisesRegex(ValueError, 'invalid SHA-256'):
            v3.validate_dataset_primary(primary, source_key(primary), None)

    def test_text_manifest_validates_text_coverage_then_optional_resources_in_order(self):
        part = {'start': 1, 'end': 33, 'resource': ref('objects/partition.json')}
        index = {'version': 1, 'kind': 'pdf-text-layer-index', 'complete': True, 'revision': 'raw',
                 'source_sha256': SOURCE, 'generation': SOURCE, 'page_count': 33,
                 'partitions': [part], 'review': ref('objects/review.json'), 'book_text': {}, 'parent': None}
        self.assertIs(v3.validate_text_manifest(index), index)
        with self.assertRaisesRegex(ValueError, 'noncontiguous text partitions'):
            v3.validate_text_manifest({**index, 'partitions': [{'start': True}], 'review': None})
        with self.assertRaisesRegex(ValueError, 'incomplete text partition coverage'):
            v3.validate_text_manifest({**index, 'partitions': [], 'review': None})
        with self.assertRaisesRegex(ValueError, 'qualified resource bucket'):
            v3.validate_text_manifest({**index, 'book_text': 'bad', 'search_partitions': None})
        with self.assertRaisesRegex(ValueError, 'invalid search partition coverage'):
            v3.validate_text_manifest({**index, 'search_partitions': [part], 'parent': 'bad'})
        with self.assertRaisesRegex(ValueError, 'incomplete search partition coverage'):
            v3.validate_text_manifest({**index, 'search_partitions': [], 'parent': 'bad'})
        with self.assertRaises(TypeError):
            v3.validate_text_manifest({**index, 'search_partitions': None})


class LocalBundleTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.bundle = Path(tmp.name)
        self.reads = []

    def read(self, resource):
        self.reads.append(resource['path'])
        return (self.bundle / resource['path']).read_bytes()

    def decoded(self, resource):
        return v3.decode((self.bundle / resource['path']).read_bytes())

    def put(self, path, payload, *, bucket=BUCKET, role='runtime'):
        raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
        target = self.bundle / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(raw)
        return ref(path, raw, bucket=bucket, role=role)

    def layers(self, count):
        return [text.from_page({**raw_page(f'Text 🐈 {page}'), 'page': page}, SOURCE, 'en')
                for page in range(1, count + 1)]

    def text_bundle(self, count=1, **options):
        layers = self.layers(count)
        index = v3.build_text_bundle(layers, [{'p': layer['page']} for layer in layers],
                                     Path('objects/example'), self.bundle, **options)
        return index, self.decoded(index), layers

    def test_text_bundle_keeps_search_partitions_and_book_projection(self):
        index, manifest, layers = self.text_bundle(33, parent=ref('objects/parent.json'))
        self.assertEqual(manifest['parent']['path'], 'objects/parent.json')
        self.assertEqual([(p['start'], p['end']) for p in manifest['search_partitions']], [(1, 32), (33, 33)])
        last = self.decoded(manifest['search_partitions'][-1]['resource'])
        self.assertEqual(last['pages'], [{'page': 33, 'text': layers[-1]['text'],
                                          'text_generation': layers[-1]['generation']}])
        book = self.decoded(manifest['book_text'])
        self.assertEqual((book['version'], book['offset_unit']), (2, 'unicode-codepoint'))
        region, = layers[0]['regions']
        self.assertEqual(book['pages'][0]['text_spans'], [
            {'start': region['start'], 'end': region['end'], 'box': region['box'],
             'region_id': region['id'], 'precision': region['mapping_precision']}])
        verified = []
        self.assertEqual(v3.verify_text_bundle(index, self.read, SOURCE, 33, verified_layers=verified), manifest)
        self.assertEqual(verified, layers)

    def test_search_byte_limit_counts_utf8_and_keeps_oversized_page_alone(self):
        def layer(page, value):
            return text.from_page({'version': 1, 'kind': 'pdf-ocr-page', 'source': 'native',
                                   'width': 100, 'height': 200, 'page': page, 'text': value}, SOURCE)

        def search_size(page):
            projection = {'page': page['page'], 'text': page['text'], 'text_generation': page['generation']}
            return len(json.dumps(projection, ensure_ascii=False).encode('utf-8'))

        second = layer(2, '界')
        limit = v3.SEARCH_PARTITION_BYTES
        cats, padding = divmod(limit - search_size(layer(1, '')) - search_size(second), 4)
        first = layer(1, '🐈' * cats + 'a' * padding)
        oversized = layer(3, '🐈' * (limit // 4))
        self.assertEqual(search_size(first) + search_size(second), limit)
        self.assertGreater(search_size(oversized), limit)
        layers = [first, second, oversized, layer(4, 'last')]
        index = v3.build_text_bundle(layers, [{'p': p} for p in range(1, 5)],
                                     Path('objects/example'), self.bundle)
        manifest = v3.verify_text_bundle(index, self.read, SOURCE, 4)
        self.assertEqual([(p['start'], p['end']) for p in manifest['search_partitions']], [(1, 2), (3, 3), (4, 4)])

    def test_build_writes_page_before_rejecting_its_raw_reference(self):
        bad_ref = {**ref('objects/raw.json'), 'sha256': None}
        layer = text.from_page(raw_page(), SOURCE, 'en', raw_resource=bad_ref)
        with self.assertRaisesRegex(ValueError, 'invalid SHA-256'):
            v3.build_text_bundle([layer], [{'p': 1}], Path('objects/example'), self.bundle)
        self.assertEqual([p.name for p in self.bundle.rglob('*') if p.is_file()], ['page-000001.json.gz'])

    def test_verify_pages_stops_after_appending_layer_with_bad_geometry(self):
        index, manifest, layers = self.text_bundle(2)
        partition = manifest['partitions'][0]['resource']
        verified = []
        with self.assertRaisesRegex(ValueError, 'text layer/PDF page geometry mismatch'):
            v3.verify_text_bundle(index, self.read, SOURCE, 2, verified_layers=verified,
                                  page_geometries=[{'width': 100, 'height': 100}])
        self.assertEqual(verified, layers[:1])
        self.assertEqual(self.reads, [index['path'], partition['path'],
                                     self.decoded(partition)['pages'][0]['resource']['path']])
        self.reads.clear()
        with self.assertRaisesRegex(ValueError, 'text layer index source mismatch'):
            v3.verify_text_bundle(index, self.read, 'c' * 64, 2, verified_layers=verified)
        with self.assertRaisesRegex(ValueError, 'verified text page storage must be empty'):
            v3.verify_text_bundle(index, self.read, SOURCE, 2, verified_layers=verified)
        self.assertEqual(self.reads, [index['path']] * 2)
        self.reads.clear()
        with self.assertRaisesRegex(ValueError, 'read workers must be between 1 and 8'):
            v3.verify_text_bundle(index, self.read, SOURCE, 2, read_workers=True)
        self.assertEqual(self.reads, [index['path'], partition['path']])

    def test_verify_text_search_quality_book_then_review(self):
        _, manifest, _ = self.text_bundle()
        bad_search = self.put('objects/bad-search.json', {})
        bad_book = self.decoded(manifest['book_text'])
        bad_book['pages'][0]['text_spans'] = []
        bad_book = self.put('objects/bad-book.json', bad_book)
        bad_review = self.put('objects/bad-review.json', {}, role='review')
        bad = {**manifest, 'revision': 'effective', 'book_text': bad_book, 'review': bad_review,
               'search_partitions': [{'start': 1, 'end': 1, 'resource': bad_search}]}
        for message, last_ref, fix in [
            ('search partition differs', bad_search, 'search_partitions'),
            ('text index quality claim mismatch', manifest['search_partitions'][0]['resource'], 'revision'),
            ('search index differs', bad_book, 'book_text'),
            ('invalid review manifest', bad_review, 'review'),
        ]:
            with self.subTest(message=message):
                index = self.put('objects/modified-manifest.json', bad)
                with self.assertRaisesRegex(ValueError, message):
                    v3.verify_text_bundle(index, self.read, SOURCE, 1)
                self.assertEqual(self.reads[-1], last_ref['path'])
                bad[fix] = manifest[fix]

    def test_verify_review_scope_and_evidence_are_separate(self):
        raw_ref = ref('objects/raw-layer.json', role='provenance')
        layer = text.from_page(raw_page(''), SOURCE, 'en', raw_resource=raw_ref)
        evidence = {'p': 1, 'i': 'objects/evidence.png', 'is': SOURCE, 'ib': 1}
        index = v3.build_text_bundle([layer], [evidence], Path('objects/example'), self.bundle, include_search=False)
        manifest = self.decoded(index)
        self.assertNotIn('search_partitions', manifest)
        self.assertEqual(v3.verify_text_bundle(index, self.read, SOURCE, 1), manifest)
        self.assertNotIn(raw_ref['path'], self.reads)
        self.assertNotIn(evidence['i'], self.reads)
        with self.assertRaises(FileNotFoundError):
            v3.verify_text_bundle(index, self.read, SOURCE, 1, verify_evidence=True)
        self.assertEqual(self.reads[-1], evidence['i'])
        review = self.decoded(manifest['review'])
        task, = review['tasks']
        task.update(issues=[], text_layer=None)
        task['id'] = text.digest({key: value for key, value in task.items() if key != 'id'})
        review_ref = self.put('objects/modified-review.json', review, role='review')
        index = self.put('objects/modified-manifest.json', {**manifest, 'review': review_ref})
        with self.assertRaisesRegex(ValueError, 'review task scope mismatch'):
            v3.verify_text_bundle(index, self.read, SOURCE, 1, verify_evidence=True)
        self.assertEqual(self.reads[-1], review_ref['path'])

    def direct_pdf(self):
        with pymupdf.open() as document:
            document.new_page(width=100, height=200)
            pdf = document.tobytes(no_new_id=True)
        primary = self.put('objects/example/document.pdf', pdf)
        spec = {'source_sha256': primary['sha256'], 'source_key': 'repo\0book.pdf', 'primary': primary,
                'previews': [{'invalid': 'ignored'}], 'require_complete_preview': True}
        return spec, *v3.build_reading(spec, self.read, self.bundle)

    def test_pdf_build_remains_direct_and_recipe_includes_the_spec(self):
        spec, index, manifest = self.direct_pdf()
        mapping = self.decoded(manifest['page_map'])
        self.assertEqual(manifest['generation'], text.digest({
            'version': 3, 'spec': spec, 'page_map': mapping, 'reading_policy': 'pdf-primary-only-v1'}))
        self.assertEqual(manifest['preview'], {'page_count': 1, 'complete': False, 'ready_pages': 0,
                                               'partitions': [], 'status': 'skipped'})
        self.assertEqual(v3.verify_reading(index, self.read), manifest)
        self.assertEqual(set(self.reads), {spec['primary']['path'], index['path'], manifest['page_map']['path']})

    def test_djvu_build_ignores_legacy_preview_inputs_in_its_recipe(self):
        # A single DjVu INFO chunk supplies native geometry without DjVuLibre.
        info = struct.pack('>HH', 100, 200) + b'\x18\x00\x2c\x01\x00\x01'
        form = b'DJVUINFO' + struct.pack('>I', len(info)) + info
        raw = b'AT&TFORM' + struct.pack('>I', len(form)) + form
        source = hashlib.sha256(raw).hexdigest()
        primary = {**dataset(), 'sha256': source, 'bytes': len(raw)}
        clean = {'source_sha256': source, 'source_key': source_key(primary), 'primary': primary}
        spec = {**clean, 'previews': [None], 'require_complete_preview': True,
                'vector_previews': True, 'render_manifest': 'unused'}

        def read(resource):
            return raw if resource == primary else self.read(resource)

        index, manifest = v3.build_reading(spec, read, self.bundle)
        self.assertEqual((index, manifest), v3.build_reading(clean, read, self.bundle))
        mapping = self.decoded(manifest['page_map'])
        self.assertEqual(manifest['generation'], text.digest({
            'version': 3, 'spec': clean, 'page_map': mapping, 'reading_policy': 'djvu-primary-only-v1'}))
        self.assertEqual(mapping['source_format'], 'djvu')
        self.assertEqual(v3.verify_reading(index, read), manifest)

    def test_djvu_bucket_and_dataset_limits_keep_their_different_errors(self):
        _, _, manifest = self.direct_pdf()
        primary = {**ref(f'objects/aa/{SOURCE}/{"f" * 16}/document.djvu'), 'sha256': SOURCE}
        invalid = {**manifest, 'source_sha256': SOURCE, 'page_count': 10001,
                   'primary': {'kind': 'djvu', 'status': 'ready', 'resource': primary}}
        with self.assertRaisesRegex(ValueError, 'DjVu primary/source identity mismatch'):
            v3.validate_reading_manifest(invalid)
        invalid['page_count'] = 10000
        invalid['preview'] = {**invalid['preview'], 'page_count': 10000}
        self.assertIs(v3.validate_reading_manifest(invalid), invalid)
        invalid['page_count'] = 10001
        pinned = dataset()
        invalid['primary']['resource'] = pinned
        invalid['source_key'] = source_key(pinned)
        with self.assertRaisesRegex(ValueError, 'DjVu primary exceeds browser resource limits'):
            v3.validate_reading_manifest(invalid)

    def test_preview_partition_resources_and_text_reference_precede_policy(self):
        _, _, manifest = self.direct_pdf()
        preview = {'complete': True, 'page_count': 1, 'ready_pages': 0, 'status': 'skipped',
                   'partitions': [{'start': 1, 'end': 1, 'complete': False, 'resource': None}]}
        with self.assertRaisesRegex(ValueError, 'invalid qualified resource bucket'):
            v3.validate_reading_manifest({**manifest, 'preview': preview})
        preview['partitions'][0]['resource'] = ref('objects/preview.json')
        with self.assertRaisesRegex(ValueError, 'incomplete advertised preview'):
            v3.validate_reading_manifest({**manifest, 'preview': preview})
        preview['complete'] = False
        with self.assertRaisesRegex(ValueError, 'invalid qualified resource bucket'):
            v3.validate_reading_manifest({**manifest, 'preview': preview, 'text_layer': 'bad'})
        with self.assertRaisesRegex(ValueError, 'cannot have skipped preview images'):
            v3.validate_reading_manifest({**manifest, 'preview': preview})

    def historical_preview(self):
        spec, _, manifest = self.direct_pdf()
        page_map = manifest['page_map']
        geometry, = self.decoded(page_map)['pages']
        image = self.put('objects/preview.svg', SVG.format('<path d="M0 0"/>').encode())
        page = {'page': 1, 'page_identity': geometry['identity'], 'codec': 'svg',
                'resource': image, 'width': 100, 'height': 200}
        data = {'version': 3, 'kind': 'pdf-preview-partition', 'source_sha256': spec['source_sha256'],
                'page_map_sha256': page_map['sha256'], 'start': 1, 'end': 1, 'pages': [page]}
        preview = {'page_count': 1, 'complete': True, 'ready_pages': 1, 'partitions': []}
        manifest['preview'] = preview
        manifest['components']['preview'] = 'ready'
        return manifest, data

    def with_preview_partition(self, manifest, data):
        part = self.put('objects/preview-partition.json', data)
        manifest['preview']['partitions'] = [{'start': 1, 'end': 1, 'complete': True, 'resource': part}]
        return self.put('objects/historical-manifest.json', manifest), part

    def test_historical_previews_are_verified_on_request_with_ordered_gates(self):
        manifest, data = self.historical_preview()
        index, part = self.with_preview_partition(manifest, data)
        page, = data['pages']
        self.assertEqual(v3.verify_reading(index, self.read, read_workers=1), manifest)
        self.assertEqual(self.reads[-2:], [part['path'], page['resource']['path']])
        page['page'] = True
        page['page_identity'] = 'bad'
        page['resource'] = None
        index, part = self.with_preview_partition(manifest, data)
        self.reads.clear()
        self.assertEqual(v3.verify_reading(index, self.read, verify_historical_previews=False), manifest)
        self.assertNotIn(part['path'], self.reads)
        with self.assertRaisesRegex(ValueError, 'preview partition page coverage mismatch'):
            v3.verify_reading(index, self.read, read_workers=1)
        page['page'] = 1
        index, part = self.with_preview_partition(manifest, data)
        with self.assertRaisesRegex(ValueError, 'preview/PDF page identity mismatch'):
            v3.verify_reading(index, self.read, read_workers=1)
        self.assertEqual(self.reads[-1], part['path'])


if __name__ == '__main__':
    unittest.main()
