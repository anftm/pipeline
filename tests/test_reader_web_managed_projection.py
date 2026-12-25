"""Synthetic wire evidence for the pure managed Web Reader comparator."""

from copy import deepcopy
import gzip
from hashlib import sha256
import json
import unittest
from unittest.mock import patch

from scripts import publish_reader_v3 as reader
from scripts import reader_web_managed_projection as projection
from scripts.reader_web_exact_legacy import route

WEB = 'fixture/books\0one.mht'
OTHER_WEB = 'fixture/books\0two.html'
BOOK = 'fixture/books\0book.epub'
PDF = 'fixture/books\0book.pdf'
FAILED = 'fixture/books\0failed.pdf'
LEGACY = 'fixture/books\0legacy.pdf'
OCR = 'fixture/books\0ocr.pdf'
PAGES = reader.shared.READER_ASSETS_BUCKET
BOOK_PATH = f'chapters/ebook/epub/{"a" * 64}/0123456789abcdef/chapter-manifest.json'
EPUB_PATH = f'native/ebook/chm/{"b" * 64}/document.epub'
DERIVED = 'derived/pdf/' + 'c' * 32


def pack(value):
    return gzip.compress(reader.encode(value), mtime=0)


def snapshot(raw):
    return reader.metadata(reader.ASSETS, f'reader-index/snapshots/{sha256(raw).hexdigest()}/reader_assets.json.gz', raw)


def target(catalog_fields):
    generation = reader.text.digest(catalog_fields)
    raw = reader.encode({**catalog_fields, 'generation': generation})
    return pointer_for(generation, raw), raw


def pointer_for(generation, raw):
    ref = reader.metadata(reader.ASSETS, f'reader-index/v3/generations/{generation}/catalog.json', raw)
    return {'version': 1, 'kind': 'reader-reading-pointer', 'generation': generation,
            'catalog': ref, 'resources': [ref]}


class ManagedProjectionTests(unittest.TestCase):
    def setUp(self):
        self.reviewed = {
            WEB: route({'object': 'documents/web/mht/' + 'a' * 64 + '/document.html'}),
            OTHER_WEB: route({'object': 'documents/web/html/' + 'b' * 64 + '/document.html'}),
        }
        self.base = {'v': 1, 'f': {**deepcopy(self.reviewed),
            BOOK: {'s': 2, 'm': 'e', 'p': BOOK_PATH, 'b': reader.ASSETS,
                   'c': BOOK_PATH, 'cb': reader.ASSETS, 'f': EPUB_PATH, 'fb': reader.ASSETS},
            PDF: {'s': 2, 'm': 'p', 'p': DERIVED + '/document.pdf', 'b': PAGES},
            FAILED: {'s': 4, 'om': 'failed', 'oe': 'fixture diagnostics'},
        }}
        source = 'c' * 64
        self.reading_path = f'objects/cc/{source}/0123456789abcdef/reading-manifest.json'
        self.catalog = {'version': 3, 'kind': 'reader-reading-catalog', 'parent_generation': 'd' * 64,
                        'files': {PDF: {'resource': reader.metadata(PAGES, self.reading_path, b'fixture manifest'),
                                        'source_sha256': source, 'reading_generation': 'e' * 64}}}
        self.bind_base()

    def bind_base(self):
        self.base_packed = pack(self.base)
        self.catalog['base_sidecar'] = snapshot(self.base_packed)
        self.pointer, self.catalog_raw = target(self.catalog)
        self.meta = {'generation': self.pointer['generation'], 'catalog_sha256': self.pointer['catalog']['sha256'],
                     'files': 1}
        self.pages = {**self.base, 'v3': dict(self.meta), 'f': {**deepcopy(self.base['f']),
                      PDF: {'s': 2, 'm': 'p', 'p': self.reading_path, 'b': PAGES}}}
        self.hf = {key: deepcopy(self.pages[key]) for key in ('v', 'v3', 'f')}
        self.hf['f'][FAILED] = {'s': 4}
        del self.hf['f'][BOOK]['fb']
        self.status = {surface: {'version': 1, 'surface': surface, 'active': True, **self.meta}
                       for surface in ('pages', 'hf')}

    def inputs(self):
        pages_sidecar = pack(self.pages)
        return {'pointer': self.pointer, 'catalog_raw': self.catalog_raw, 'base_packed': self.base_packed,
                'expected_parent': self.catalog['parent_generation'], 'pages_status': reader.encode({**self.status['pages'], 'reader_contract': 'pdf-reading-v3-v1',
                                               'sidecar_sha256': sha256(pages_sidecar).hexdigest()}),
                'pages_sidecar': pages_sidecar,
                'hf_status': json.dumps(self.status['hf'], indent=2).encode(),
                'hf_sidecar': json.dumps(self.hf, indent=2).encode(),
                'reviewed_routes': self.reviewed}

    def check(self, **changes):
        return projection.compare(**(self.inputs() | changes))

    def reject(self, reason, **changes):
        with self.assertRaisesRegex(ValueError, reason) as caught:
            self.check(**changes)
        self.assertIsNone(caught.exception.__context__)
        return str(caught.exception)

    def repin(self, catalog_fields):
        pointer, raw = target(catalog_fields)
        return {'pointer': pointer, 'catalog_raw': raw}

    def repin_base(self, raw):
        return {'base_packed': raw, **self.repin(self.catalog | {'base_sidecar': snapshot(raw)})}

    def test_exact_projection_with_hf_trimmed_failure_diagnostics(self):
        before = deepcopy(self.inputs())
        result = {'catalog_file_count': 1, 'route_count': 5, 'space_filtered_route_count': 0}
        self.assertEqual(self.check(), result)
        self.assertEqual(self.inputs(), before)
        self.pages['f'][FAILED]['oe'] = 'another diagnostic'
        self.pages['f'][BOOK]['note'] = 'not a routing field'
        self.assertEqual(self.check(), result)

    def test_distinct_projections_keep_legacy_pages_row_and_space_ocr_normalization(self):
        self.base['extra'] = 'Pages keeps this, Space does not'
        self.base['f'][LEGACY] = {'s': 2, 'm': 'p', 'p': DERIVED + '/document.pdf'}
        self.base['f'][BOOK]['om'] = ''
        self.base['f'][BOOK]['o'] = DERIVED + '/ocr-manifest.json'
        self.base['f'][BOOK]['ob'] = PAGES
        self.base['f'][OCR] = {'s': 4, 'o': DERIVED + '/ocr-manifest.json', 'om': ''}
        # A raw base row that Space filters out is still replaced by the catalog overlay.
        del self.base['f'][PDF]['b']
        self.bind_base()
        del self.hf['f'][LEGACY]
        self.hf['f'][OCR] = {'s': 3, 'm': 'p', 'b': PAGES, 'o': DERIVED + '/ocr-manifest.json', 'om': ''}
        self.assertEqual(self.check(), {'catalog_file_count': 1, 'route_count': 7, 'space_filtered_route_count': 1})
        with patch.dict(self.hf['f'], {LEGACY: self.pages['f'][LEGACY]}):
            self.reject('HF Reader sidecar route keys')
        with patch.dict(self.hf['f'], {OCR: self.pages['f'][OCR]}):
            self.reject('HF Reader sidecar routing')
        with patch.dict(self.hf, {'extra': self.pages['extra']}):
            self.reject('HF Reader sidecar metadata')
        with patch.dict(self.hf['f'][OCR]):
            del self.hf['f'][OCR]['om']
            self.reject('HF Reader sidecar routing')
        with patch.dict(self.pages['f']):
            del self.pages['f'][LEGACY]
            self.reject('Pages Reader sidecar route keys')

    def test_each_consumer_requires_exact_status_fields_and_types(self):
        for surface in ('pages', 'hf'):
            for field, invalid in (('surface', 'hf' if surface == 'pages' else 'pages'),
                                   ('version', True), ('version', 1.0), ('version', 2),
                                   ('active', 1), ('active', False), ('generation', 'f' * 64),
                                   ('catalog_sha256', 'f' * 64), ('files', 5), ('files', True), ('files', 1.0)):
                with self.subTest(surface=surface, field=field, invalid=invalid), \
                        patch.dict(self.status[surface], {field: invalid}):
                    label = 'Pages Reader receipt' if surface == 'pages' else 'HF Reader status'
                    self.reject(f'{label} {field} mismatch')
            with self.subTest(surface=surface), patch.dict(self.status[surface], {'extra': 0}):
                self.reject('status fields|receipt fields')

    def test_pages_reader_receipt_binds_contract_and_exact_packed_bytes(self):
        wire = self.inputs()
        bad = json.loads(wire['pages_status']) | {'reader_contract': 'other-contract'}
        self.reject('Pages Reader receipt reader_contract mismatch', pages_status=reader.encode(bad))
        differently_packed = gzip.compress(reader.encode(self.pages), mtime=1)
        self.assertNotEqual(differently_packed, wire['pages_sidecar'])
        self.assertEqual(gzip.decompress(differently_packed), gzip.decompress(wire['pages_sidecar']))
        self.reject('Pages Reader receipt sidecar_sha256 mismatch', pages_sidecar=differently_packed)

    def test_each_sidecar_requires_version_and_exact_metadata(self):
        for surface, sidecar in (('Pages', self.pages), ('HF', self.hf)):
            for changes, reason in (({'v': True}, 'version'), ({'v': 1.0}, 'version'),
                                    ({'v3': self.meta | {'files': True}}, 'metadata'),
                                    ({'v3': self.meta | {'files': 1.0}}, 'metadata'),
                                    ({'v3': self.meta | {'generation': 'f' * 64}}, 'metadata'),
                                    ({'v3': self.meta | {'catalog_sha256': 'f' * 64}}, 'metadata'),
                                    ({'extra': []}, 'metadata')):
                with self.subTest(surface=surface, changes=changes), patch.dict(sidecar, changes):
                    self.reject(f'{surface} Reader sidecar .*{reason}')
            with self.subTest(surface=surface), patch.dict(sidecar):
                del sidecar['v3']
                self.reject(f'{surface} Reader sidecar metadata')

    def test_pages_metadata_uses_js_number_semantics_only_for_extras(self):
        self.base['extra'] = [1.0, -0.0, 0.125, {'large': 2**53 + 1, 'flag': True}]
        self.bind_base()
        normalized = [1, 0, 0.125, {'large': 2**53, 'flag': True}]
        self.pages['extra'] = normalized
        self.assertEqual(self.check()['route_count'], 5)
        for extra in ([1, 0, 0.125, {'large': 2**53, 'flag': 1}],
                      [1, 0, 0.25, normalized[-1]], ['1', *normalized[1:]]):
            with self.subTest(extra=extra), patch.dict(self.pages, {'extra': extra}):
                self.reject('Pages Reader sidecar metadata')

    def test_preserves_optional_nulls_on_pages_but_not_hf(self):
        self.base['f'][BOOK].update(pd=None, pdb=None, o=None, ob=None, om=None)
        self.base['f'][FAILED]['o'] = None
        self.bind_base()
        for field in ('pd', 'pdb', 'o', 'ob', 'om'):
            del self.hf['f'][BOOK][field]
        self.assertEqual(self.check()['space_filtered_route_count'], 0)
        for key in (BOOK, FAILED):
            with self.subTest(key=key), patch.dict(self.pages['f'][key]):
                del self.pages['f'][key]['o']
                self.reject('Pages Reader sidecar routing')
            with self.subTest(key=key), patch.dict(self.hf['f'][key], {'o': None}):
                self.reject('HF Reader sidecar routing')

    def test_compares_full_route_map_including_unrelated_aliases(self):
        for surface, sidecar in (('Pages', self.pages), ('HF', self.hf)):
            for field in ('p', 'c', 'cb', 'f', 'fb'):
                with self.subTest(surface=surface, field=field), patch.dict(sidecar['f'][BOOK], {field: 'different'}):
                    self.reject(f'{surface} Reader sidecar routing')
            with self.subTest(surface=surface), patch.dict(sidecar['f'], {'alias': sidecar['f'][BOOK]}):
                self.reject(f'{surface} Reader sidecar route keys')
            with self.subTest(surface=surface), patch.dict(sidecar['f']):
                del sidecar['f'][FAILED]
                self.reject(f'{surface} Reader sidecar route keys')

    def test_validates_route_types_even_on_failed_or_overlaid_rows(self):
        for surface, sidecar in (('Pages', self.pages), ('HF', self.hf)):
            for key, changes, reason in ((FAILED, {'s': 4.0}, 'status'), (BOOK, {'s': 2.0}, 'status'),
                                         (BOOK, {'s': True}, 'status'), (FAILED, {'p': False}, 'field p'),
                                         (BOOK, {'f': ''}, 'field f'), (BOOK, {'b': []}, 'field b'),
                                         (FAILED, {'om': False}, 'field om')):
                with self.subTest(surface=surface, changes=changes), patch.dict(sidecar['f'][key], changes):
                    self.reject(f'{surface} Reader sidecar route {reason}')
            with self.subTest(surface=surface), patch.dict(sidecar['f'], {BOOK: ['not a route']}):
                self.reject(f'{surface} Reader sidecar route status')
        with patch.dict(self.base['f'][FAILED], {'s': 4.0}):
            self.reject('target base snapshot route status', **self.repin_base(pack(self.base)))
        with patch.dict(self.base['f'], {PDF: {'s': 2, 'p': None}}):
            self.reject('target base snapshot route field p', **self.repin_base(pack(self.base)))

    def test_exact_overlay_and_reviewed_entries_on_both_surfaces(self):
        for surface, sidecar in (('Pages', self.pages), ('HF', self.hf)):
            for key, reason in ((PDF, 'catalog overlay entry'), (OTHER_WEB, 'reviewed Web route')):
                with self.subTest(surface=surface, key=key), patch.dict(sidecar['f'][key], {'note': 'extra'}):
                    self.reject(f'{surface} Reader sidecar lacks an exact {reason}')
                with self.subTest(surface=surface, key=key), patch.dict(sidecar['f']):
                    del sidecar['f'][key]
                    self.reject(f'{surface} Reader sidecar lacks an exact {reason}')

    def test_requires_exact_reviewed_routes_in_target_projection(self):
        self.reject('reviewed Web routes are required', reviewed_routes={})
        self.reject('target projection lacks an exact reviewed Web route',
                    reviewed_routes={'missing': self.reviewed[WEB]})
        self.reject('invalid reviewed Web route', reviewed_routes={WEB: self.reviewed[WEB] | {'s': 2.0}})
        self.reject('target projection lacks an exact reviewed Web route',
                    reviewed_routes={WEB: self.reviewed[OTHER_WEB]})
        with patch.dict(self.base['f']):
            del self.base['f'][OTHER_WEB]
            self.reject('target projection lacks an exact reviewed Web route', **self.repin_base(pack(self.base)))

    def test_binds_catalog_to_pointer_and_checks_canonical_bytes(self):
        with patch.dict(self.pointer, {'version': True}):
            self.reject('invalid target Reader pointer')
        with patch.dict(self.pointer['catalog'], {'bytes': len(self.catalog_raw) + 1}):
            self.reject('target catalog byte count mismatch')
        with patch.dict(self.pointer['catalog'], {'sha256': '0' * 64}):
            self.reject('target catalog SHA-256 mismatch')
        for bad in ({'path': 'reader-index/v3/alias/catalog.json'}, {'bucket': reader.shared.PDF_OCR_INPUT_BUCKET}, {'role': 'review'}):
            with self.subTest(bad=bad), patch.dict(self.pointer['catalog'], bad):
                self.reject('invalid target catalog resource')
        for generation, raw, reason in (
                (self.pointer['generation'], self.catalog_raw + b'\n', 'not canonical'),
                ('f' * 64, self.catalog_raw, 'generation mismatches pointer'),
                ('f' * 64, reader.encode(self.catalog | {'generation': 'f' * 64}), 'invalid target Reader catalog'),
        ):
            with self.subTest(reason=reason):
                self.reject(reason, pointer=pointer_for(generation, raw), catalog_raw=raw)
        self.reject('invalid target catalog version', **self.repin(self.catalog | {'version': 3.0}))
        self.reject('invalid target Reader catalog', **self.repin(self.catalog | {'files': {PDF: {}}}))

    def test_catalog_overlay_resource_size_must_be_a_pages_safe_integer(self):
        ref = self.catalog['files'][PDF]['resource']
        ref['bytes'] = 2**53 - 1
        self.bind_base()
        self.assertEqual(self.check()['catalog_file_count'], 1)
        ref['bytes'] += 1
        self.bind_base()
        self.reject('target Reader catalog resource size exceeds Pages safe integer bound')

    def test_catalog_requires_the_reviewed_non_self_parent(self):
        for parent in (None, True, 'BAD', 'f' * 64, self.pointer['generation']):
            with self.subTest(parent=parent):
                self.reject('target catalog parent generation differs', expected_parent=parent)
        for fields in ({k: v for k, v in self.catalog.items() if k != 'parent_generation'},
                       self.catalog | {'parent_generation': None},
                       self.catalog | {'parent_generation': 'f' * 64}):
            self.reject('target catalog parent generation differs', **self.repin(fields))
        raw = reader.encode(self.catalog | {'generation': self.pointer['generation'],
                                           'parent_generation': self.pointer['generation']})
        self.reject('target catalog parent generation differs', expected_parent=self.pointer['generation'],
                    pointer=pointer_for(self.pointer['generation'], raw), catalog_raw=raw)

    def test_binds_target_base_snapshot_and_preserves_suppressions(self):
        self.reject('requires a pinned base snapshot', **self.repin(self.catalog | {'base_sidecar': None}))
        self.reject('target base snapshot byte count mismatch', base_packed=self.base_packed + b'\0')
        self.reject('target base snapshot SHA-256 mismatch', base_packed=b'x' + self.base_packed[1:])
        base_ref = self.catalog['base_sidecar']
        for bad in ({'role': 'review'}, {'bucket': reader.shared.PDF_OCR_INPUT_BUCKET},
                    {'path': 'reader-index/snapshots/' + 'a' * 64 + '/reader_assets.json.gz'},
                    {'bytes': float(len(self.base_packed))}):
            with self.subTest(bad=bad):
                self.reject('invalid target base snapshot resource',
                            **self.repin(self.catalog | {'base_sidecar': base_ref | bad}))
        self.reject('base snapshot exposes a suppressed Reader route',
                    **self.repin(self.catalog | {'suppressed_sources': [BOOK]}))
        self.reject('invalid target base snapshot version', **self.repin_base(pack(self.base | {'v': True})))

    def test_rejects_bad_gzip_safely_after_valid_pins(self):
        for raw in (b'!? mock private header', self.base_packed[:-1]):
            self.assertNotIn('!?', self.reject('invalid target base snapshot gzip', **self.repin_base(raw)))
        for raw in (b'!? mock private header', self.inputs()['pages_sidecar'][:-1]):
            status = json.loads(self.inputs()['pages_status']) | {'sidecar_sha256': sha256(raw).hexdigest()}
            self.assertNotIn('!?', self.reject('invalid Pages Reader sidecar gzip', pages_sidecar=raw,
                                               pages_status=reader.encode(status)))

    def test_raw_byte_caps(self):
        for field, limit, label in (
                ('catalog_raw', 8 * 1024**2, 'target catalog'),
                ('base_packed', 5 * 1024**2, 'target base snapshot'),
                ('pages_status', 16 * 1024, 'Pages Reader receipt'),
                ('hf_status', 1024**2, 'HF Reader status'),
                ('pages_sidecar', 64 * 1024**2, 'Pages Reader sidecar'),
                ('hf_sidecar', 64 * 1024**2, 'HF Reader sidecar'),
        ):
            with self.subTest(field=field):
                self.reject(f'{label} .*exceeds byte limit', **{field: b'x' * (limit + 1)})
                self.reject(f'{label} must be bytes', **{field: 'not bytes'})

    def test_packed_expansion_has_an_independent_bound(self):
        # Exercise the bounded reads with small limits instead of allocating gzip bombs.
        self.assertEqual(projection.MAX_BASE_DECODED, 50 * 1024**2)
        self.assertEqual(projection.MAX_SIDECAR, 64 * 1024**2)
        with patch.object(projection, 'MAX_BASE_DECODED', len(reader.encode(self.base)) - 1):
            self.reject('target base snapshot expands beyond byte limit')
        raw = self.inputs()['pages_sidecar']
        expanded = len(gzip.decompress(raw))
        self.assertLess(len(raw), expanded)
        with patch.object(projection, 'MAX_SIDECAR', expanded - 1):
            self.reject('Pages Reader sidecar expands beyond byte limit')

    def test_strict_json_rejects_ambiguous_or_malformed_wire(self):
        for raw in (b'{"version":1,"version":1}', b'{"x":1e999}', b'{"x":NaN}', b'{"x":"\xff"}',
                    br'{"x":"\ud800"}', b'[' * 2000, b'{fixture-private-json'):
            with self.subTest(raw=raw[:17]):
                self.assertNotIn('fixture-private', self.reject('invalid HF Reader status JSON', hf_status=raw))
        self.reject('HF Reader sidecar must be a JSON object', hf_sidecar=b'[]')
        self.reject('invalid HF Reader sidecar JSON', hf_sidecar=b'{"v":1,"f":{"same":{},"same":{}}}')
        self.hf['f'][BOOK]['om'] = '\udfff'
        self.reject('invalid HF Reader sidecar JSON Unicode')
        self.base['f'][BOOK]['om'] = 'fixture diagnostic \U0001f4d6'
        self.bind_base()
        self.assertEqual(self.check(), {'catalog_file_count': 1, 'route_count': 5, 'space_filtered_route_count': 0})
        raw = self.catalog_raw[:-1] + b',"version":3}'
        self.reject('invalid target catalog JSON', pointer=pointer_for(self.pointer['generation'], raw), catalog_raw=raw)


if __name__ == '__main__':
    unittest.main()
