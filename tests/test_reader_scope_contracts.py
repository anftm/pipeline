"""Supplement the unchanged HEAD tests with synthetic, public-entrypoint fixtures."""
from contextlib import ExitStack, redirect_stderr, redirect_stdout
import gzip
import hashlib
from importlib import import_module
import io
import json
import os
from pathlib import Path
import runpy
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

from scripts import build_reader_assets_index as legacy, build_reader_assets_v2_sidecar as v2
from scripts import publish_reader_v3 as publication, reader_assets as assets, reader_bucket_store
from scripts import reader_gc_chm_window as chm, reader_gc_inputs as inputs, reader_lifecycle, scan_reader_assets as scan
from scripts import chm_gc_terminal_guard as terminal, reader_retired_processing as history
from tests.test_reader_gc_chm_window import MemoryStore as ChmStore
from tests.test_reader_gc_inputs import ROOT as INPUT_ROOT, Store as InputStore
from tests.test_reader_processing_cas import ConditionalStore
from tests import test_reader_retired_processing as retired_fixtures

A, P = v2.ASSETS_BUCKET, v2.PDF_BUCKET
OBJ = 'objects/aa/' + 'a' * 64 + '/' + 'b' * 16


class ValidationContracts(unittest.TestCase):
    def test_ready_entry_first_refusal(self):
        item = {'status': 'ready', 'path': 'staging/../document.pdf',
                'chapter_manifest': OBJ + '/wrong.json', 'fallback_path': '../bad',
                'chapter_bucket': 'foreign/chapter-bucket', 'reader_mode': 'nope', 'bytes': 0, 'sha256': 'wrong'}
        manifest = {'version': 1, 'files': {'book': item}}
        for expected, field, valid in (
                ('invalid reader staging path', 'path', OBJ + '/document.pdf'),
                ('invalid reader asset object path', 'fallback_path', OBJ + '/fallback.pdf'),
                ('invalid chapter bucket', 'chapter_bucket', A),
                ('invalid chapter manifest path', 'chapter_manifest', 'ebook-chapters/' + OBJ + '/chapter-manifest.json'),
                ('chapter manifest requires EPUB or PDF reader mode', 'reader_mode', 'pdf'),
                ('invalid byte count', 'bytes', 10), ('invalid digest', 'sha256', 'c' * 64)):
            with self.subTest(expected=expected), self.assertRaisesRegex(ValueError, expected):
                assets.validate_manifest(manifest)
            item[field] = valid
        self.assertIs(assets.validate_manifest(manifest), manifest)
        item.update(status='failed', path=None, chapter_bucket=P)
        self.assertIs(assets.validate_manifest(manifest), manifest)

    def test_chapter_toc_search_and_fallback_first_refusal(self):
        chapter = {'index': 2, 'path': 'chapters/../book.xhtml', 'bytes': 0, 'sha256': 'wrong'}
        toc = {'title': '章', 'chapter': 2, 'depth': 64, 'fragment': ''}
        search = {'path': 'other.json.gz', 'bytes': 12, 'sha256': 'd' * 64, 'text_profile': 'other'}
        manifest = {'version': 1, 'kind': 'epub-chapters', 'chapters': [chapter], 'toc': [toc],
                    'search_index': search, 'fallback': '../bad'}
        for expected, obj, field, valid in (
                ('EPUB chapters must be ordered', chapter, 'index', 1),
                ('invalid EPUB chapter path', chapter, 'path', 'chapters/book.xhtml'),
                ('invalid EPUB chapter metadata', chapter, 'bytes', 10),
                ('invalid EPUB chapter digest', chapter, 'sha256', 'e' * 64),
                ('invalid EPUB TOC entry', toc, 'chapter', 1),
                ('invalid EPUB search index metadata', search, 'path', 'epub-search-index.json.gz'),
                ('unsupported EPUB search text profile', search, 'text_profile', 'dom-text-v1'),
                ('invalid reader asset object path', manifest, 'fallback', OBJ + '/document.epub')):
            with self.subTest(expected=expected), self.assertRaisesRegex(ValueError, expected):
                assets.validate_chapter_manifest(manifest)
            obj[field] = valid
        self.assertIs(assets.validate_chapter_manifest(manifest), manifest)

    def test_v1_bucket_and_fallback_fields_are_byte_stable(self):
        pdf, epub, sheet = [OBJ + '/' + name for name in ('document.pdf', 'document.epub', 'document.html')]
        chapters = 'ebook-chapters/' + OBJ + '/chapter-manifest.json'
        manifest = {'files': {
            '表': {'status': 'ready', 'reader_mode': 'html', 'source_extension': 'xlsx', 'path': sheet, 'bucket': A},
            'epub': {'status': 'ready', 'reader_mode': 'foliate', 'path': epub, 'bucket': A,
                     'chapter_manifest': chapters, 'chapter_bucket': A, 'fallback_path': pdf},
            'legacy': {'status': 'ready', 'reader_mode': 'epub', 'path': epub, 'chapter_manifest': chapters},
            'pdf': {'status': 'ready', 'reader_mode': 'pdf', 'path': pdf, 'bucket': P},
            'failed': {'status': 'failed'}, 'not-published': {'status': 'processing'},
        }}
        ocr = {'files': {'表': {'status': 'ready', 'ocr_manifest': OBJ + '/ocr.json'}}}
        expected = {'v': 1, 'f': {
            '表': {'s': 2, 'm': 'h', 'p': sheet, 'b': A},
            'epub': {'s': 2, 'm': 'e', 'p': epub, 'c': chapters, 'b': A, 'cb': A, 'f': pdf},
            'legacy': {'s': 2, 'm': 'e', 'p': epub, 'c': chapters},
            'pdf': {'s': 2, 'm': 'p', 'p': pdf}, 'failed': {'s': 4},
        }}
        self.assertEqual(legacy.encode_index(manifest, ocr_manifest=ocr),
                         gzip.compress(assets.canonical_json(expected), compresslevel=9, mtime=0))

    def test_declined_ocr_merge_keeps_the_existing_route(self):
        path = OBJ + '/document.pdf'
        key = 'fixture/reader\0book.pdf'
        manifest = {'files': {key: {'status': 'ready', 'reader_mode': 'pdf', 'path': path}}}
        ocr = {'status': 'ready', 'ocr_manifest': OBJ + '/ocr-manifest.json'}
        route = {'s': 2, 'm': 'p', 'p': path}
        # The current resolver returns a mapping for ready OCR; inject its
        # optional None result here to exercise the caller's contract.
        with patch.object(legacy.shared, 'merge_pdf_ocr_sidecar_entry', return_value=None) as merge:
            self.assertEqual(legacy.build_index(manifest, ocr_manifest={'files': {key: ocr, 'absent': ocr}}),
                             {'v': 1, 'f': {key: route}})
        self.assertEqual(merge.call_args_list, [call(route, ocr), call(None, ocr)])

    def test_manifest_envelopes_and_orphan_path_identity(self):
        orphan = OBJ + '/orphan.epub'
        for bad, expected in (
                ({'version': 9}, 'unsupported reader manifest version'),
                ({'version': 1, 'files': []}, 'files must be an object'),
                ({'version': 1, 'files': {}, 'orphans': []}, 'orphans must be an object'),
                ({'version': 1, 'files': {'book': 1}}, 'file entries must be objects'),
                ({'version': 1, 'files': {}, 'orphans': {orphan: {'path': OBJ + '/foreign.epub'}}}, 'orphan path mismatch')):
            with self.subTest(expected=expected), self.assertRaisesRegex(ValueError, expected):
                assets.validate_manifest(bad)
        valid = {'version': 1, 'files': {
            'staged': {'path': 'staging/fixture/document.pdf'},
            'chapter': {'path': 'ebook-chapters/' + OBJ + '/chapter-manifest.json'},
        }, 'orphans': {orphan: {'path': orphan}}}
        self.assertIs(assets.validate_manifest(valid), valid)

    def test_chapter_optional_envelopes(self):
        chapter = {'index': 1, 'path': 'chapters/b.xhtml', 'bytes': 1, 'sha256': 'a' * 64}
        valid = {'version': 1, 'kind': 'epub-chapters', 'chapters': [chapter]}
        for change, message in (({'version': 2}, 'unsupported EPUB chapter manifest version'),
                                ({'chapters': []}, 'invalid EPUB chapter manifest'),
                                ({'toc': {}}, 'invalid EPUB TOC'),
                                ({'search_index': []}, 'invalid EPUB search index metadata')):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, '^' + message + '$'):
                assets.validate_chapter_manifest({**valid, **change})
        self.assertIs(assets.validate_chapter_manifest(valid), valid)

    def test_html_reuse_identity_and_special_source_contracts(self):
        revision, key = 'a' * 40, 'fixture/reader\0b.html'
        identity = assets.reusable_object_key('sha', 'profile', extension='html', source_revision=revision, key=key)
        self.assertEqual(identity, f'sha\0profile\0{revision}\0{key}')
        context = hashlib.sha256(f'{revision}\0{key}'.encode()).hexdigest()[:16]
        self.assertEqual(assets.object_profile_path('profile', extension='html', source_revision=revision, key=key),
                         'profile-' + context)
        self.assertEqual(assets.conversion_dependencies('chm', 'epub'),
                         {'kind': 'chm-expanded-html', 'lifetime': 'runner', 'final_mode': 'epub'})
        repo, pdf = 'fixture/reader', 'book.pdf'
        with patch.object(assets, 'KNOWN_GBK_PDFS', {(repo, pdf)}):
            self.assertEqual(assets.source_conversion_contract(repo, pdf, 'pdf'), assets.GBK_PDF_CONTRACT)
            self.assertEqual(assets.bucket_conversion_contract(repo, pdf, 'pdf'), assets.GBK_PDF_CONTRACT)
            self.assertEqual(assets.bucket_conversion_contract(repo, 'other.pdf', 'pdf')[0], 'pdf-staging-v1')

    def test_metadata_decode_skips_only_malformed_compact_rows(self):
        plain = [{'Repo': 'fixture/reader'}]
        self.assertIs(assets.decode_search_payload(plain), plain)
        self.assertEqual(assets.decode_search_payload(None), [])
        data = {'rp': ['fixture/reader'], 'fd': [[]], 'rc': [None, [], [0, 'book', 'chm', 0, 7, 0]]}
        self.assertEqual(assets.decode_search_payload(data), [
            {'Repo': 'fixture/reader', 'File': 'book', 'Extension': 'chm', 'Folder': [], 'Size': 7}])


class V2BuildContracts(unittest.TestCase):
    CONTROLS = (
        ['documents/text/index.json'] * 5
        + [f'{prefix}/{ext}/index.json' for prefix, extensions in (
            ('documents/web', 'html htm mht mhtml'), ('documents/office', 'doc docx odt rtf'),
            ('documents/spreadsheet', 'xls xlsx csv ods'), ('documents/pdf', 'ppt pptx pps wps ps caj kdh nh pdz tif tiff'),
            ('chapters/ebook', 'epub mobi azw3 fb2 chm')) for ext in extensions.split()]
        + ['pages/image/index.json', 'pages/image/index-v2.json', 'media/audio/index.json',
           'media/video/index.json', 'media/swf/index.json']
    )

    def test_mixed_format_sidecar_exact_mapping_and_read_order(self):
        chapters = 'chapters/ebook/chm/x/chapter-manifest.json'
        fixture = {
            'documents/text/index.json': [dict(key='md', extension='markdown', object='documents/text/x/source.md')],
            'documents/office/docx/index.json': [None, dict(key='bad-type', extension='docx', object=7),
                dict(key='bad-extension', extension='ods', object='invalid'),
                dict(key='docx', extension='docx', object='documents/office/x/document.html')],
            'documents/spreadsheet/csv/index.json': [dict(key='csv', extension='csv', object='documents/spreadsheet/x/document.html')],
            'documents/pdf/ppt/index.json': [dict(key='ppt', extension='ppt', object='documents/pdf/x/document.pdf')],
            'chapters/ebook/chm/index.json': [dict(key='chm', extension='chm', manifest=chapters, fallback='native/ebook/x/document.epub')],
            'pages/image/index.json': [dict(key='photo', extension='tif', manifest='pages/image/old.json'),
                                       dict(key='tiff', extension='TIFF', manifest='pages/image/legacy.json'),
                                       dict(key='invalid-tiff', extension='tif', manifest=7),
                                       dict(key='ignored', extension='png', manifest='pages/image/ignored.json')],
            'pages/image/index-v2.json': [None, dict(key='ignored-invalid', mode='image', path=1),
                                         dict(key='photo', mode='image', path='pages/image/photo.webp')],
            'media/video/index.json': [None, dict(key='no-media-object', object=7),
                                       dict(key='audio', mode='audio', object='media/audio/asx/x/audio.mp3')],
            'derived': [None, dict(key='no-new-path'), dict(key='photo', new_path='derived/dropped/document.pdf'),
                        dict(key='pdf', new_path='derived/live/document.pdf')],
        }
        optional_prefixes = ('documents/web/', 'documents/spreadsheet/', 'documents/pdf/')
        def read(fs, bucket, path):
            if path not in fixture and path.startswith(optional_prefixes):
                raise FileNotFoundError(path)
            return {'files': fixture.get(path, [])}
        with patch.object(v2, 'read_json', side_effect=read) as read_mock:
            sidecar = v2.build(None, A, P, 'derived', 'unused-render', 'unused-ocr')
        expected = {}
        for key, mode, path in (
                ('md', 'k', 'documents/text/x/source.md'), ('docx', 'h', 'documents/office/x/document.html'),
                ('csv', 'h', 'documents/spreadsheet/x/document.html'), ('ppt', 'p', 'documents/pdf/x/document.pdf'),
                ('chm', 'e', chapters), ('photo', 'i', 'pages/image/photo.webp'), ('tiff', 'i', 'pages/image/legacy.json'),
                ('audio', 'a', 'media/audio/asx/x/audio.mp3'), ('pdf', 'p', 'derived/live/document.pdf')):
            expected[key] = {'s': 2, 'm': mode, 'p': path, 'b': P if key == 'pdf' else A}
        expected['chm'].update(c=chapters, cb=A, f='native/ebook/x/document.epub')
        self.assertEqual(sidecar, {'v': 1, 'f': expected})
        self.assertEqual(list(sidecar['f']), sorted(expected))
        self.assertEqual(read_mock.call_args_list, [call(None, A, path) for path in self.CONTROLS] + [call(None, P, 'derived')])

    def test_required_reads_fail_first_and_optional_reads_only_suppress_absence(self):
        for bad_path, error in (('documents/web/htm/index.json', OSError),
                                ('documents/office/docx/index.json', FileNotFoundError),
                                ('pages/image/index-v2.json', FileNotFoundError)):
            def read(fs, bucket, path):
                if path == bad_path or path == 'pages/image/index.json':
                    raise (error if path == bad_path else FileNotFoundError)(path)
                return {'files': []}
            with self.subTest(path=bad_path), patch.object(v2, 'read_json', side_effect=read) as read_mock:
                with self.assertRaisesRegex(error, bad_path):
                    v2.build(None, A, P, 'derived', 'render', 'ocr')
                self.assertEqual(read_mock.call_args_list,
                                 [call(None, A, path) for path in self.CONTROLS[:self.CONTROLS.index(bad_path) + 1]])

    def test_image_fallback_only_for_missing_new_index(self):
        image = {'key': 'legacy', 'mode': 'pages', 'manifest': 'pages/image/legacy.json'}
        for have_legacy in (False, True):
            def read(fs, bucket, path):
                if path == 'pages/image/index.json' and have_legacy:
                    return {'files': [image]}
                if path.startswith('pages/image/') and (have_legacy or path.endswith('/index.json')):
                    raise FileNotFoundError(path)
                return {'files': []}
            with self.subTest(have_legacy=have_legacy), patch.object(v2, 'read_json', side_effect=read):
                self.assertEqual(v2.build(None, A, P, 'derived', 'render', 'ocr')['f'],
                    {'legacy': {'s': 2, 'm': 'i', 'p': image['manifest'], 'b': A}} if have_legacy else {})


class HistoricalProofContracts(unittest.TestCase):
    def test_invalid_owner_inputs_reject_before_listing_and_present_owners_skip_history(self):
        store = Mock()
        path = 'reader-index/processing/text-' + '1' * 32 + '.json'
        for invalid, error in ((path, 'invalid processing root list'),
                               (['reader-index/processing/../x.json'], 'invalid processing root path')):
            with self.subTest(error=error), self.assertRaisesRegex(ValueError, error):
                v2.historical_processing_guard([{'files': [{'processing_roots': invalid}]}], {}, store, None)
        store.list_files.assert_not_called()
        store.list_files.return_value = {path}
        self.assertEqual(v2.historical_processing_guard([{'files': [None, {'processing_roots': [path]}]}], {}, store, None),
                         (None, {'missing': 0, 'verified_retirements': 0}, set()))
        store.list_files.assert_called_once_with(A, ('reader-index/processing/',))
        store.read_bytes.assert_not_called()

    def test_pin_presence_and_generation_reread_precede_legacy_owner_checks(self):
        fixture = retired_fixtures.HistoricalProcessingEvidenceTests()
        fixture.setUp()
        store = Mock()
        store.list_files.return_value = set()
        store.read_bytes.side_effect = lambda bucket, path: retired_fixtures.receipt_fixture(path)
        pointer, catalog = {'generation': 'fixture'}, {'base_sidecar': {'p': 1}}
        with ExitStack() as stack:
            stack.enter_context(patch.object(history, 'RECEIPT_REGISTRY', retired_fixtures.synthetic_receipt_registry()))
            stack.enter_context(patch.object(history, 'load_receipt', return_value={fixture.path: fixture.row}))
            mock_owner = stack.enter_context(patch.object(history.VerifiedReceipt, 'verify_owner'))
            base = stack.enter_context(patch.object(publication, 'pinned_base', return_value=fixture.sidecar))
            stack.enter_context(patch.object(publication, 'project_sidecar', return_value=fixture.sidecar))
            observer = stack.enter_context(patch.object(publication, 'observe_consumer', return_value={
                'generation': 'fixture', 'projection_verified': True}))
            current = stack.enter_context(patch.object(publication, 'current', side_effect=[
                ({}, {}), (pointer, catalog), ({'generation': 'drift'}, catalog)]))
            index, projection = [{'files': [fixture.entry]}], fixture.sidecar
            with self.assertRaisesRegex(ValueError, 'requires a pinned Reader generation'):
                v2.historical_processing_guard(index, projection, store, None)
            base.assert_not_called()
            with self.assertRaisesRegex(ValueError, 'generation changed'):
                v2.historical_processing_guard(index, projection, store, None)
            self.assertEqual([item.args[1] for item in observer.call_args_list], ['hf', 'pages'])
            self.assertEqual(current.call_count, 3)
            mock_owner.assert_not_called()

    def test_invalid_archived_original_stops_before_recovery(self):
        fixture = retired_fixtures.HistoricalProcessingEvidenceTests()
        fixture.setUp()
        store = Mock()
        store.list_files.return_value = set()
        store.read_bytes.side_effect = lambda bucket, path: retired_fixtures.receipt_fixture(path)
        broken = {**fixture.row, 'supersession': {**fixture.row['supersession'], 'original_record_base64': '???'}}
        with patch.multiple(history, RECEIPT_REGISTRY=retired_fixtures.synthetic_receipt_registry(),
                            load_receipt=Mock(return_value={fixture.path: broken})), \
             patch.multiple(publication, current=Mock(return_value=({'generation': 'fixture'}, {'base_sidecar': {'p': 1}})),
                            pinned_base=Mock(return_value=fixture.sidecar), project_sidecar=Mock(return_value=fixture.sidecar),
                            observe_consumer=Mock(return_value={'generation': 'fixture', 'projection_verified': True})):
            with self.assertRaisesRegex(ValueError, 'no original record for safe handoff'):
                v2.historical_processing_guard([{'files': [fixture.entry]}], {'v': 1, 'f': {}}, store, None)


class SidecarHandoffContracts(unittest.TestCase):
    PATH = 'reader-index/processing/text-' + 'c' * 32 + '.json'
    ROOT = 'documents/text/txt/' + 'd' * 64
    GENERATION = 'e' * 32

    def exercise_apply(self, *, sidecar_drift=False, owner_drift=False, late_appearance=False, persistent=False):
        events = []
        entry = {'key': 'fixture/reader\0book.txt', 'object': self.ROOT + '/source.txt', 'processing_roots': [self.PATH]}
        owners = {'files': [entry]}
        index = {'v': 1, 'f': {entry['key']: {'s': 2, 'm': 't', 'p': entry['object'], 'b': A}}}
        store = ConditionalStore()
        store.set(self.PATH, reader_lifecycle.processing_record([{'bucket': A, 'root': self.ROOT}], 'fixture-upload', {}))
        store.list_files = Mock(side_effect=[set(), {self.PATH}] if late_appearance else
                                [set(), set()] if persistent else [{self.PATH}])
        store.read_bytes = Mock(wraps=store.read_bytes)
        store.put_object = Mock(wraps=store.put_object)
        virtual = {**reader_lifecycle.processing_record([{'bucket': A, 'root': self.ROOT}], 'fixture-upload', {}),
                   'status': 'released', 'generation': 'a' * 32}
        verify_retired = Mock(return_value=virtual if persistent == 'archived' else None,
            side_effect=None if persistent else AssertionError('a newly present root cannot use historical retirement evidence'))
        phase = Mock()
        phase.attach_mock(store.list_files, 'list_roots')
        phase.attach_mock(store.read_bytes, 'read')
        phase.attach_mock(store.put_object, 'conditional_put')

        def owner_index(path, token, *, bucket):
            if path != 'derived':
                raise FileNotFoundError(path)
            self.assertEqual(bucket, P)
            events.append('owner-index')
            return {'files': []} if owner_drift and events.count('owner-index') == 2 else owners

        with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
            args = SimpleNamespace(apply=True, assets_bucket=A, pdf_bucket=P,
                                   derived_manifest='derived', render_manifest='render', ocr_manifest='ocr',
                                   output=Path(directory) / 'fixture.json.gz')
            stack.enter_context(patch.dict(os.environ, {'HF_TOKEN': 'fixture'}))
            stack.enter_context(patch.multiple(v2, arguments=Mock(return_value=args), HfFileSystem=Mock(),
                build=Mock(side_effect=[index, {'v': 1, 'f': {}} if sidecar_drift else index]),
                read_bucket_json=owner_index))
            hub = Mock()
            hub.read_graph_json.return_value = ({'redirect_sidecar_pending': False}, 'fixture')
            stack.enter_context(patch.multiple(reader_bucket_store, HubBucketStore=Mock(return_value=hub),
                                               S3BucketStore=Mock(return_value=store)))
            stack.enter_context(patch.object(publication, 'current', return_value=({}, {})))
            stack.enter_context(patch('httpx.Client'))
            v2_patches = {
                'historical_processing_guard': Mock(return_value=(verify_retired, {'missing': 1}, {self.PATH})),
                'batch_bucket_files': Mock(), 'publish_catalog': Mock(return_value=self.GENERATION),
            }
            for name, mock in v2_patches.items():
                phase.attach_mock(mock, name)
            stack.enter_context(patch.multiple(v2, **v2_patches))
            if sidecar_drift or owner_drift:
                expected = 'canonical indexes changed' if sidecar_drift else 'processing owner index changed'
                with self.assertRaisesRegex(RuntimeError, expected):
                    v2.main()
                self.assertEqual(phase.mock_calls, [])
                self.assertEqual(len(events), 1 if sidecar_drift else 2)
                return
            if late_appearance:
                with self.assertRaisesRegex(RuntimeError, 'historically absent processing root appeared'):
                    v2.main()
                self.assertEqual([name for name, *_ in phase.mock_calls], [
                    'historical_processing_guard', 'batch_bucket_files', 'publish_catalog', 'list_roots', 'list_roots'])
                store.put_object.assert_not_called()
                store.read_bytes.assert_not_called()
            elif persistent:
                self.assertEqual(v2.main(), 0)
                self.assertEqual([name for name, *_ in phase.mock_calls], [
                    'historical_processing_guard', 'batch_bucket_files', 'publish_catalog', 'list_roots', 'list_roots'])
                store.put_object.assert_not_called()
                store.read_bytes.assert_not_called()
                verify_retired.assert_called_once_with(self.PATH, [entry])
                return
            else:
                self.assertEqual(v2.main(), 0)
                self.assertEqual([name for name, *_ in phase.mock_calls], [
                    'historical_processing_guard', 'batch_bucket_files', 'publish_catalog', 'list_roots', 'read',
                    'conditional_put', 'read', 'conditional_put', 'read'])
                self.assertEqual(json.loads(gzip.decompress(args.output.read_bytes())), index)
                self.assertEqual(v2.publish_catalog.call_args.args[0], index)
                release, = [kw for _, kw in store.put_object.call_args_list if kw['Key'] == self.PATH]
                self.assertEqual(release['IfMatch'], '"version-1"')
                recorded = json.loads(store.files[self.PATH])
                self.assertEqual((recorded['status'], recorded['generation']), ('released', self.GENERATION))
                self.assertEqual(store.read_bytes.call_args, call(A, self.PATH))
            verify_retired.assert_not_called()

    def test_rebuilt_sidecar_and_owner_readback_each_block_upload(self):
        self.exercise_apply(sidecar_drift=True, owner_drift=True)
        self.exercise_apply(owner_drift=True)

    def test_catalog_precedes_exact_version_release_and_readback(self):
        self.exercise_apply()

    def test_reappearing_absent_root_blocks_release_after_publication(self):
        self.exercise_apply(late_appearance=True)

    def test_retired_or_virtually_protected_root_is_not_recreated(self):
        for persistent in ('retired', 'archived'):
            with self.subTest(persistent=persistent):
                self.exercise_apply(persistent=persistent)


class CollectorContracts(unittest.TestCase):
    def test_chm_release_delegates_before_mutable_cursor_and_never_falls_back(self):
        store = Mock()
        store.read_bytes.return_value = b'fixture terminal release'
        with patch.object(terminal, 'verify', side_effect=[True, ValueError('invalid release')]) as verify:
            self.assertTrue(chm.require_clear(store))
            with self.assertRaisesRegex(ValueError, 'invalid release'):
                chm.require_clear(store)
        self.assertEqual(verify.call_args_list, [call(store), call(store)])
        self.assertEqual(store.read_bytes.call_args_list, [call(A, terminal.PREFIX + 'gc-release.json')] * 2)
        store.list_files.assert_not_called()

    def test_chm_guard_requires_independent_control_reads_inventory_and_bucket_identity(self):
        for stage, message in (('unreadable', 'independently list and read'),
                               ('invalid-journal', 'invalid maintenance journal'),
                               ('unlistable', 'independently list and read'),
                               ('invalid-inventory', 'invalid inventory'),
                               ('unidentified-bucket', 'bucket availability is unverified')):
            with self.subTest(stage=stage):
                store = ChmStore()
                if stage == 'unreadable':
                    store.read_bytes = None
                elif stage == 'invalid-journal':
                    store.files[(A, chm.maintenance.DURABLE_JOURNAL)] = b'[]'
                elif stage == 'unlistable':
                    store.list_files = None
                elif stage == 'invalid-inventory':
                    store.list_files = lambda *_: {7}
                else:
                    store._location = None
                with self.assertRaisesRegex(RuntimeError, message):
                    chm.require_clear(store)
                store.client.head_bucket.assert_not_called()

    def test_markers_do_not_skip_bucket_probe_or_force_plan_read(self):
        store = ChmStore()
        store.files[(A, chm.PLAN)] = b'fixture plan not to be read'
        store.client.head_bucket.side_effect = OSError('fixture unavailable')
        with patch.object(store, 'read_bytes', wraps=store.read_bytes) as read:
            with self.assertRaisesRegex(RuntimeError, 'CHM bucket availability is unverified'):
                chm.require_clear(store)
        store.client.head_bucket.assert_called_once()
        self.assertEqual(read.call_count, 2)
        self.assertFalse(any(args[1] == chm.PLAN for args, _ in read.call_args_list))

    def test_ccrd_control_self_link_is_not_walked_again(self):
        store = InputStore()
        control = 'control/retained/fixture.json'
        ref = {'bucket': inputs.CCRD, 'path': control, 'role': 'provenance', 'sha256': 'a' * 64, 'bytes': 1}
        store.put(inputs.CCRD, control, {'kind': 'ccrd-ocr-retention', 'version': 1, 'resources': [ref]})
        with patch.object(store, 'read_bytes', wraps=store.read_bytes) as read:
            self.assertEqual(inputs.ccrd_pinned_roots(store), set())
            self.assertEqual(read.call_args_list, [call(inputs.CCRD, control)] * 2)  # read, then independent readback

    def test_ccrd_control_transitive_input_pin_checks_size_hash_and_control_readback(self):
        store = InputStore()
        book, generation = 'a' * 64, 'b' * 64
        path = f'text/exports/{book}/{generation}/manifest.json'
        control = 'control/retained/fixture.json'
        export = {'version': 1, 'kind': 'ccrd-ocr-text-export', 'complete': True,
                  'book_id': book, 'generation': generation, 'page_count': 1, 'pages': [{}],
                  'text': {'bucket': inputs.CCRD, 'path': 'text/objects/fixture.txt', 'role': 'runtime',
                           'sha256': 'c' * 64, 'bytes': 1},
                  'retained_reader_resources': [
                      {'bucket': inputs.INPUT, 'path': INPUT_ROOT + '/page-000001.png', 'role': 'review',
                       'sha256': 'd' * 64, 'bytes': 3},
                      {'bucket': P, 'path': 'objects/aa/not-input/page-000001.png', 'role': 'review',
                       'sha256': 'e' * 64, 'bytes': 3},
                  ]}
        store.put(inputs.CCRD, path, export)
        raw = store.read_bytes(inputs.CCRD, path)
        ref = {'bucket': inputs.CCRD, 'path': path, 'role': 'runtime',
               'sha256': hashlib.sha256(raw).hexdigest(), 'bytes': len(raw)}
        root = {'version': 1, 'kind': 'ccrd-ocr-retention', 'resources': [ref]}
        for change in ({'bytes': 1}, {'sha256': 'f' * 64}):
            store.put(inputs.CCRD, control, {**root, 'resources': [{**ref, **change}]})
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, 'CCRD input pin checksum mismatch'):
                inputs.ccrd_pinned_roots(store)
        store.put(inputs.CCRD, control, root)
        original = store.read_bytes(inputs.CCRD, control)
        self.assertEqual(inputs.ccrd_pinned_roots(store), {INPUT_ROOT})
        with patch.object(store, 'read_bytes', side_effect=[original, raw, original + b' ']) as read:
            with self.assertRaisesRegex(RuntimeError, 'CCRD input pins changed during verification'):
                inputs.ccrd_pinned_roots(store)
            self.assertEqual(read.call_args_list, [call(inputs.CCRD, control), call(inputs.CCRD, path), call(inputs.CCRD, control)])
        self.assertEqual(store.deleted, [])


class InputPlanningContracts(unittest.TestCase):
    def test_missing_and_invalid_journal_do_not_scan_other_inputs(self):
        store = InputStore()
        with patch.object(store, 'read_bytes', wraps=store.read_bytes) as read, \
             patch.object(store, 'list_files', wraps=store.list_files) as listing:
            self.assertEqual(inputs.plan(store), {'journal_roots': 0, 'ccrd_pinned_roots': 0, 'skipped': {},
                                                  'roots': [], 'planned_objects': 0, 'planned_bytes': 0})
            store.put(A, inputs.JOURNAL, {'version': 2, 'kind': 'reader-v3-retirement'})
            with self.assertRaisesRegex(ValueError, 'invalid retirement journal'):
                inputs.plan(store)
            self.assertEqual(read.call_args_list, [call(A, inputs.JOURNAL)] * 2)
            listing.assert_not_called()

    def test_first_skip_reason_page_selection_and_limit(self):
        store = InputStore()
        journal, registry, pages = {}, {}, []
        variants = [('1', {}, 'foreign/bucket'), ('2', {'released_at': 'broken'}, None),
                    ('3', {'released_at': '2020-01-01T00:00:00'}, None),
                    ('4', {}, None), ('5', {'released_at': '2020-01-01T00:00:00Z'}, None), ('6', {}, None)]
        for char, override, wrong_bucket in variants:
            source = char * 64
            root = f'objects/{source[:2]}/{source}/' + 'a' * 16 + '/ocr-input'
            item = {'bucket': wrong_bucket or inputs.INPUT, 'root': root,
                    'source_sha256': source, 'ocr_manifest_sha256': 'b' * 64, **override}
            journal[root] = item
            registry[char] = {**item, 'status': 'ready'}
            if char in {'5', '6'}:
                path = root + '/page-000001.png'
                pages.append(path)
                store.put(inputs.INPUT, path, b'fixture')
                for sibling in ('page-0000001.png', 'page-000001.jxl', 'nested/page-000001.png'):
                    store.put(inputs.INPUT, root + '/' + sibling, b'retain')
        store.put(A, inputs.JOURNAL, {'version': 1, 'kind': 'reader-v3-retirement', 'retired_input_roots': journal})
        store.put(A, inputs.REGISTRY, {'files': registry})
        # Even if this is claimed as a pin, the invalid journal identity is the first rejection.
        with patch.object(inputs, 'ccrd_pinned_roots', return_value={min(journal)}), \
             patch.object(store, 'list_files', wraps=store.list_files) as listing:
            report = inputs.plan(store, limit=1)
        self.assertEqual(report['skipped'], {'invalid-journal-root': 1, 'invalid-release-time': 2, 'already-empty': 1})
        self.assertEqual((report['planned_objects'], report['planned_bytes']), (1, len(b'fixture')))
        selected, = report['roots']
        self.assertEqual(selected['pages'], pages[:1])
        self.assertEqual(len(selected['retained']), 3)
        self.assertEqual(listing.call_args_list, [call(inputs.INPUT, (root + '/',)) for root in sorted(journal)[3:5]])
        self.assertEqual(store.deleted, [])

    def test_invalid_or_changed_retirement_fails_before_registry_or_pins(self):
        store = InputStore()
        for payload, error, message in (({'kind': 'foreign'}, ValueError, 'invalid retirement journal'),
                                        ({'kind': 'reader-v3-retirement', 'version': 1}, RuntimeError, 'retirement changed')):
            store.put(A, inputs.JOURNAL, payload)
            with self.subTest(message=message), patch.object(store, 'read_bytes', wraps=store.read_bytes) as read:
                with self.assertRaisesRegex(error, message):
                    inputs.eligible_identity(store, INPUT_ROOT, {'root': INPUT_ROOT})
                read.assert_called_once_with(A, inputs.JOURNAL)

    def test_cli_reports_verified_readback_and_does_not_retry_unknown_write(self):
        from scripts import reader_gc_store

        path = INPUT_ROOT + '/page-000001.png'
        current = {'bucket': inputs.INPUT, 'root': INPUT_ROOT, 'source_sha256': 'a' * 64,
                   'ocr_manifest_sha256': 'c' * 64}
        with tempfile.TemporaryDirectory() as directory:
            for mode in ('invalid', 'plan', 'unchanged', 'unknown-before', 'unknown-after', 'verified'):
                with self.subTest(mode=mode), ExitStack() as stack:
                    store = InputStore()
                    store.put(A, inputs.JOURNAL, {'version': 1, 'kind': 'reader-v3-retirement',
                                                  'retired_input_roots': {INPUT_ROOT: current}})
                    store.put(A, inputs.REGISTRY, {'files': {'fixture/reader\0book.pdf': {**current, 'status': 'ready'}}})
                    store.put(inputs.INPUT, path, b'synthetic input')
                    output = Path(directory) / f'{mode}.json'
                    checkpoint_snapshot = []
                    original_delete = store.delete

                    def record(bucket, name, payload):
                        checkpoint_snapshot.append(json.loads(json.dumps(payload)))
                        store.put(bucket, name, payload)

                    def delete(bucket, batch):
                        if mode in {'unknown-after', 'verified'}:
                            original_delete(bucket, batch)
                        if mode.startswith('unknown-'):
                            raise OSError('ambiguous synthetic acknowledgment')

                    store.put_json = Mock(side_effect=record)
                    options = (['--limit=-1'] if mode == 'invalid' else [] if mode == 'plan' else ['--apply'])
                    stack.enter_context(patch('sys.argv', ['gc-inputs', '--output', str(output), *options]))
                    stack.enter_context(patch.dict(os.environ, {'GITHUB_RUN_ID': 'fixture'}))
                    stack.enter_context(patch.object(inputs, 'assert_collector_context'))
                    fence = Mock()
                    stack.enter_context(patch.object(inputs, 'GitHubProducerFence', return_value=fence))
                    guard = stack.enter_context(patch.object(inputs.reader_gc_chm_window, 'require_clear', return_value=True))
                    factory = stack.enter_context(patch.object(reader_gc_store, 'CollectionStore', return_value=store))
                    remove = stack.enter_context(patch.object(store, 'delete', side_effect=delete))
                    if mode == 'invalid':
                        with redirect_stderr(io.StringIO()) as stderr, self.assertRaises(SystemExit) as exc:
                            inputs.main()
                        self.assertEqual(exc.exception.code, 2)
                        self.assertIn('limit must be non-negative', stderr.getvalue())
                        factory.assert_not_called()
                        self.assertFalse(output.exists())
                        continue
                    unknown = mode.startswith('unknown-')
                    if unknown:
                        with self.assertRaisesRegex(OSError, 'ambiguous synthetic acknowledgment'):
                            inputs.main()
                    elif mode == 'unchanged':
                        with self.assertRaisesRegex(RuntimeError, 'OCR inputs remain after deletion'):
                            inputs.main()
                    else:
                        inputs.main()
                    local = json.loads(output.read_bytes())
                    self.assertEqual(local['planned_objects'], 1)
                    self.assertEqual(local['root_samples'][0]['pages'], 1)
                    if mode == 'plan':
                        self.assertFalse(local['applied'])
                        guard.assert_not_called()
                        remove.assert_not_called()
                        store.put_json.assert_not_called()
                        continue
                    remove.assert_called_once_with(inputs.INPUT, [path])
                    self.assertEqual(fence.check.call_count, 2 if unknown else 3)
                    self.assertEqual((inputs.INPUT, path) in store.objects, mode not in {'unknown-after', 'verified'})
                    self.assertEqual(store.put_json.call_args.args[:2], (A, 'reader-index/gc/fixture/inputs.json'))
                    first = next(s for s in checkpoint_snapshot if s['roots'][0].get('status') == 'submitted')
                    self.assertEqual(first['roots'][0]['batches'], [{'paths': [path], 'status': 'submitted'}])
                    self.assertEqual(local['complete'], mode == 'verified')
                    self.assertEqual(local['deleted']['objects'], int(mode == 'verified'))
                    last = checkpoint_snapshot[-1]['roots'][0]['batches'][0]
                    self.assertEqual(last['status'], 'submitted' if unknown else {
                        'unchanged': 'accepted', 'verified': 'verified-deleted'}[mode])


class ScannerContracts(unittest.TestCase):
    def test_cli_rechecks_only_mapped_bucket_dependencies_and_preserves_active_keys(self):
        repo, relpath = 'fixture/reader', 'Folder/图 书.epub'
        key = assets.asset_key(repo, relpath)
        chapter = 'ebook-chapters/' + OBJ + '/chapter-manifest.json'
        dep, artifact = 'ebook-chapters/' + OBJ + '/chapters/book.xhtml', OBJ + '/document.epub'
        profile, mode, _ = assets.bucket_conversion_contract(repo, relpath, 'epub', 42)
        old = assets.asset_key(repo, 'removed.txt')
        item = {'status': 'ready', 'profile': profile, 'reader_mode': mode, 'path': artifact, 'bucket': A,
                'chapter_manifest': chapter, 'chapter_bucket': A, 'sha256': 'e' * 64, 'source_sha256': 'a' * 64, 'bytes': 13}
        feed = {'rp': [repo], 'fd': [['Folder']], 'rc': [
            [0, '图 书', 'epub', 0, 42, 0], [0, 'Old', 'djvu', 0, 13, 0], [0, 'PDF', 'pdf', 0, 13, 0],
        ]}
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            for stem, obj in (('search', feed), ('revs', {repo: 'a' * 40}),
                              ('manifest', {'version': 1, 'files': {key: item, old: {'status': 'failed'}}})):
                (work / (stem + '.json')).write_text(json.dumps(obj), encoding='utf-8')
            for available in (False, True):
                output = work / f'queue-{available}.json'
                argv = ['scan-fixture', '--search-data', str(work / 'search.json'), '--revisions', str(work / 'revs.json'),
                        '--manifest', str(work / 'manifest.json'), '--output', str(output),
                        '--bucket-migrate', '--extension', '.EPUB', '--path', relpath]
                store = Mock()
                store.existing_files.side_effect = [{artifact, chapter}, {dep} if available else set()]
                store.manifest_references.return_value = {chapter: {dep}}
                with self.subTest(available=available), patch('sys.argv', argv), \
                        patch.object(scan, 'S3BucketStore', return_value=store), patch.object(scan, 'HfApi') as api:
                    self.assertEqual(scan.main(), 0)
                    api.assert_not_called()
                self.assertEqual(store.existing_files.call_args_list, [call(A, {artifact, chapter}), call(A, {dep})])
                store.manifest_references.assert_called_once()
                data = json.loads(output.read_bytes())
                self.assertEqual(data['active_keys'], sorted([key, assets.asset_key(repo, 'Folder/Old.djvu'),
                                                               assets.asset_key(repo, 'Folder/PDF.pdf')]))
                self.assertEqual(data['stale_keys'], [old])
                self.assertTrue(data['bucket_migration'])
                self.assertFalse(data['authoritative_snapshot'])
                self.assertEqual([row['key'] for row in data['items']], [] if available else [key])
                if not available:
                    row = data['items'][0]
                    self.assertEqual(row['path'], relpath)
                    self.assertEqual(row['source_revision'], 'a' * 40)
                    self.assertTrue(row['source_url'].endswith('/' + 'a' * 40 + '/Folder/%E5%9B%BE%20%E4%B9%A6.epub'))

    def test_bucket_candidates_and_active_keys_ignore_only_scoped_or_unsupported_items(self):
        repo = 'fixture/reader'
        records = [dict(Repo=repo, File=stem, Extension=ext, Folder=folder) for stem, ext, folder in (
            ('Book', 'html', ['A']), ('copy', 'html', ['A.FILES']), ('Book', 'djvu', ['A']), ('unmapped', 'docx', []))]
        profile, mode, _ = assets.bucket_conversion_contract(repo, 'A/Book.html', 'html')
        file = {'status': 'ready', 'path': OBJ + '/document.html', 'profile': profile, 'reader_mode': mode, 'bucket': A}
        key = assets.asset_key(repo, 'A/Book.html')
        manifest = {'files': {key: file}}
        self.assertEqual(scan.bucket_paths_to_check(records, manifest), {file['path']})
        self.assertEqual(scan.bucket_paths_to_check(records, manifest, exact_path='ignored.html'), set())
        self.assertEqual(scan.build_queue(records, {}, manifest), [])
        self.assertEqual(scan.build_queue(records, {repo: 'a' * 40}, manifest, exact_path='ignored.html'), [])
        self.assertEqual(scan.active_keys(records), sorted([key, assets.asset_key(repo, 'A/Book.djvu'),
                                                            assets.asset_key(repo, 'unmapped.docx')]))

    def test_context_specific_html_orphans_are_not_offered_for_reuse(self):
        source = {'source_sha256': 'a' * 64, 'profile': 'html-profile', 'path': OBJ + '/document.html',
                  'source_revision': 'b' * 40, 'source_extension': 'html', 'sha256': 'c' * 64,
                  'bytes': 13, 'reader_mode': 'html'}
        key = 'fixture/reader\0book.html'
        object_identity = f'{source["source_sha256"]}\0html-profile\0{source["source_revision"]}\0{key}'
        self.assertEqual(scan.reusable_objects({'files': {key: source}, 'orphans': {source['path']: source}}),
                         {object_identity: {field: source[field] for field in ('path', 'sha256', 'bytes', 'reader_mode')}})

    def test_legacy_remote_manifest_is_validated_and_missing_is_not_downloaded(self):
        api = Mock()
        repo = 'fixture/reader'
        api.file_exists.return_value = False
        self.assertEqual(scan.remote_manifest(api, repo), {'version': 1, 'files': {}})
        api.hf_hub_download.assert_not_called()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            manifest = {'version': 1, 'files': {}, 'orphans': {OBJ: {'path': OBJ}}}
            path.write_text(json.dumps(manifest), encoding='utf-8')
            api.hf_hub_download.return_value = str(path)
            api.file_exists.return_value = True
            self.assertEqual(scan.remote_manifest(api, repo), manifest)
        api.hf_hub_download.assert_called_once_with(repo_id=repo, repo_type='dataset', filename='manifest.json')

    def test_scanner_argument_refusal_precedes_input_reads(self):
        for options, message in ((['--limit', '-1', '--clean-rebuild', '--repo', 'fixture/reader', '--shard-count', '0'],
                                  'limit must be non-negative'),
                                 (['--clean-rebuild', '--repo', 'fixture/reader', '--shard-count', '0'],
                                  'clean rebuild cannot be combined'),
                                 (['--shard-count', '0'], 'invalid reader asset shard')):
            with self.subTest(message=message), patch('sys.argv', ['scan-fixture', *options]), \
                    patch.object(scan, 'load_json') as read:
                with self.assertRaisesRegex(ValueError, message):
                    scan.main()
                read.assert_not_called()


class DirectCliContracts(unittest.TestCase):
    """Exercise the direct-script imports used by workflows, not just package main()."""

    def setUp(self):
        self.scripts = Path(assets.__file__).parent
        self.enterContext(patch.object(sys, 'path', [str(self.scripts), *sys.path]))
        self.work = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.stdout = self.enterContext(redirect_stdout(io.StringIO()))

    def write_json(self, name, value):
        path = self.work / name
        path.write_bytes(assets.canonical_json(value))
        return str(path)

    def run_script(self, name, args, *, exit_code=0):
        path = str(self.scripts / (name + '.py'))
        with patch.object(sys, 'argv', [path, *args]):
            if exit_code is None:
                return runpy.run_path(path, run_name='__main__')
            with self.assertRaises(SystemExit) as exc:
                runpy.run_path(path, run_name='__main__')
            self.assertEqual(exc.exception.code, exit_code)

    def test_legacy_index_cli_encodes_exact_gzip_with_or_without_optional_ocr(self):
        key, path, ocr_path = 'fixture/reader\0书.pdf', OBJ + '/document.pdf', OBJ + '/ocr-manifest.json'
        source = self.write_json('assets.json', {'version': 1, 'files': {
            key: {'status': 'ready', 'reader_mode': 'pdf', 'path': path, 'bucket': A}}})
        pdf = self.write_json('pdf.json', {'version': 1, 'files': {
            'historic': {'status': 'ready', 'path': OBJ + '/page-manifest.json'}}})
        ocr = self.write_json('ocr.json', {'version': 1, 'files': {
            key: {'status': 'ready', 'ocr_manifest': ocr_path, 'classification': 'text'}}})
        for optional in (False, True):
            with self.subTest(optional=optional):
                output = self.work / 'output' / f'index-{optional}.json.gz'
                args = [source, '--output', str(output)]
                route = {'s': 2, 'm': 'p', 'p': path}
                if optional:
                    args += ['--pdf-manifest', pdf, '--ocr-manifest', ocr]
                    route.update(o=ocr_path, om='text', ob=P)
                self.run_script('build_reader_assets_index', args)
                expected = gzip.compress(assets.canonical_json({'v': 1, 'f': {key: route}}), compresslevel=9, mtime=0)
                self.assertEqual(output.read_bytes(), expected)
        self.assertEqual(self.stdout.getvalue().splitlines(), ['wrote 1 reader asset mapping(s)'] * 2)

    def test_scanner_cli_reads_the_canonical_bucket_without_dataset_fallback(self):
        repo, revision = 'fixture/reader', 'a' * 40
        key = assets.asset_key(repo, 'book.docx')
        feed = self.write_json('feed.json', [{'Repo': repo, 'File': 'book', 'Extension': 'docx'}])
        revisions = self.write_json('revisions.json', {repo: revision})
        output = self.work / 'output' / 'queue.json'
        hub = type('HfApi', (), {})()
        hub.file_exists = Mock(side_effect=AssertionError('canonical bucket must not fall back to a dataset'))
        bucket = import_module('reader_bucket')
        graph = import_module('reader_gc_graph')
        with patch.dict(os.environ, {'HF_TOKEN': ''}), \
             patch('huggingface_hub.HfApi', return_value=hub) as api, \
             patch.object(bucket, 'read_json', return_value={'version': 1, 'files': {'stale': {'status': 'failed'}}}) as read, \
             patch.object(graph, 'S3BucketStore') as s3:
            self.run_script('scan_reader_assets', ['--search-data', feed, '--revisions', revisions, '--output', str(output)])
        api.assert_called_once_with(token=None)
        read.assert_called_once_with('reader-index/manifest.json', '')
        s3.assert_not_called()
        hub.file_exists.assert_not_called()
        queue = json.loads(output.read_bytes())
        self.assertTrue(queue['authoritative_snapshot'])
        self.assertEqual(queue['active_keys'], [key])
        self.assertEqual(queue['stale_keys'], ['stale'])
        item, = queue['items']
        self.assertEqual((item['key'], item['path'], item['source_revision']), (key, 'book.docx', revision))

    def test_input_cli_checks_the_terminal_release_before_any_apply_report_or_mutation(self):
        store = Mock()
        gc_store = import_module('reader_gc_store')
        gc_fence = import_module('reader_gc_fence')
        release = import_module('chm_gc_terminal_guard')
        output = self.work / 'output' / 'inputs.json'
        args = ['--output', str(output)]
        with patch.object(gc_store, 'CollectionStore', return_value=store), \
             patch.object(gc_fence, 'assert_collector_context') as context, \
             patch.object(gc_fence, 'GitHubProducerFence') as fence, \
             patch.object(release, 'verify', side_effect=ValueError('fixture release refused')) as verify:
            store.read_bytes.return_value = b'synthetic terminal release'
            with self.assertRaisesRegex(ValueError, 'fixture release refused'):
                self.run_script('reader_gc_inputs', [*args, '--apply'], exit_code=None)
            context.assert_called_once_with()
            fence.return_value.check.assert_called_once_with()
            verify.assert_called_once_with(store)
            store.read_bytes.assert_called_once_with(A, release.PREFIX + 'gc-release.json')
            self.assertFalse(output.exists())
            store.read_bytes.reset_mock(side_effect=True)
            store.read_bytes.side_effect = FileNotFoundError(inputs.JOURNAL)
            self.run_script('reader_gc_inputs', args, exit_code=None)
            store.read_bytes.assert_called_once_with(A, inputs.JOURNAL)
        store.list_files.assert_not_called()
        store.put_json.assert_not_called()
        store.delete.assert_not_called()
        report = json.loads(output.read_bytes())
        self.assertEqual((report['applied'], report['planned_objects'], report['root_samples']), (False, 0, []))

    def test_v2_cli_report_only_rejects_missing_token_and_non_object_indexes(self):
        output = self.work / 'output' / 'v2.json.gz'
        args = ['--output', str(output)]
        source = {'key': 'fixture/reader\0书.txt', 'extension': 'txt', 'object': 'documents/text/txt/x/source.txt'}
        text_uri = f'hf://buckets/{A}/documents/text/index.json'
        fs = Mock()

        def open_index(uri, mode):
            self.assertEqual(mode, 'rb')
            return io.BytesIO(assets.canonical_json({'files': [source] if uri == text_uri else []}))

        controls = [*[(A, path) for path in V2BuildContracts.CONTROLS], (P, 'reader-index/derived_pdf_manifest.json')]
        with patch('huggingface_hub.HfFileSystem', return_value=fs) as factory, \
             patch('huggingface_hub.batch_bucket_files') as upload, \
             patch.object(import_module('reader_bucket'), 'publish_catalog') as publish:
            with patch.dict(os.environ, {'HF_TOKEN': ''}), self.assertRaisesRegex(RuntimeError, 'HF_TOKEN is required'):
                self.run_script('build_reader_assets_v2_sidecar', args)
            factory.assert_not_called()
            with patch.dict(os.environ, {'HF_TOKEN': 'synthetic-fixture-only'}):
                fs.open.return_value = io.BytesIO(b'[]')
                with self.assertRaisesRegex(ValueError, f'invalid index: {A}/documents/text/index.json'):
                    self.run_script('build_reader_assets_v2_sidecar', args)
                self.assertFalse(output.exists())
                fs.open.assert_called_once_with(text_uri, 'rb')
                fs.open.reset_mock()
                fs.open.side_effect = open_index
                self.run_script('build_reader_assets_v2_sidecar', args)
            upload.assert_not_called()
            publish.assert_not_called()
        self.assertEqual(fs.open.call_args_list, [call(f'hf://buckets/{bucket}/{path}', 'rb') for bucket, path in controls])
        expected = {'v': 1, 'f': {source['key']: {'s': 2, 'm': 't', 'p': source['object'], 'b': A}}}
        self.assertEqual(output.read_bytes(), gzip.compress(assets.canonical_json(expected), compresslevel=9, mtime=0))
        self.assertIn('report-only; pass --apply to publish', self.stdout.getvalue())

    def test_v2_direct_apply_stops_at_audit_bucket_and_unknown_upload_boundaries(self):
        bucket = import_module('reader_bucket')
        stores = import_module('reader_bucket_store')
        distribution = import_module('publish_reader_v3')
        refresh = import_module('reader_page_refresh')
        stream = import_module('reader_gc_stream')
        for mode, error, reason in (('redirect', ValueError, 'fixture redirect audit failed'),
                                    ('alternate', ValueError, 'requires the canonical Reader bucket'),
                                    ('unknown', TimeoutError, 'fixture sidecar acknowledgement unknown')):
            with self.subTest(mode=mode), ExitStack() as stack:
                scope = 'fixture/other' if mode == 'alternate' else A
                output = self.work / f'{mode}.json.gz'
                args = ['--apply', '--assets-bucket', scope, '--output', str(output)]
                fixture_env = {'HF_TOKEN': 'synthetic-fixture-only'}
                hub, store, fs, audit_api = Mock(), Mock(), Mock(), Mock()
                hub.read_graph_json.return_value = ({}, 'fixture-identity')
                store.list_files.return_value = set()
                fs.open.side_effect = lambda *_: io.BytesIO(b'{"files":[]}')
                stack.enter_context(patch.dict(os.environ, fixture_env))
                stack.enter_context(patch('huggingface_hub.HfFileSystem', return_value=fs))
                stack.enter_context(patch('huggingface_hub.HfApi', return_value=audit_api))
                upload = stack.enter_context(patch('huggingface_hub.batch_bucket_files', side_effect=TimeoutError(reason)))
                stack.enter_context(patch.object(stores, 'HubBucketStore', return_value=hub))
                s3 = stack.enter_context(patch.object(stores, 'S3BucketStore', return_value=store))
                stack.enter_context(patch.object(distribution, 'current', return_value=({}, {'derived_pdf_redirects': {'fixture': {}}})))
                prepare = stack.enter_context(patch.object(refresh, 'prepare', side_effect=ValueError(reason) if mode == 'redirect' else None))
                read = stack.enter_context(patch.object(bucket, 'read_json', return_value={'files': []}))
                publish = stack.enter_context(patch.object(bucket, 'publish_catalog'))
                stack.enter_context(patch('httpx.Client'))
                with self.assertRaisesRegex(error, reason):
                    self.run_script('build_reader_assets_v2_sidecar', args)
                hub.read_graph_json.assert_called_once_with(A, 'reader-index/reader_catalog.json', parser=stream.catalog_identity)
                prepare.assert_called_once_with(hub, audit_api)
                if mode == 'unknown':
                    s3.assert_called_once_with()
                    store.list_files.assert_called_once_with(A, ('reader-index/processing/',))
                    upload.assert_called_once_with(A, add=[(str(output), v2.SIDECAR_PATH)], token=fixture_env['HF_TOKEN'])
                else:
                    s3.assert_not_called()
                    read.assert_not_called()
                    upload.assert_not_called()
                publish.assert_not_called()
                store.read_bytes.assert_not_called()
                store.put_object.assert_not_called()
