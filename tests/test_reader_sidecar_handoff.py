from pathlib import Path
import json
import os
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from scripts import build_reader_assets_v2_sidecar as sidecar
from scripts.reader_lifecycle import processing_record


class ReaderSidecarHandoffTests(unittest.TestCase):
    def test_active_redirects_audit_before_any_sidecar_handoff(self):
        from scripts import publish_reader_v3 as publication, reader_page_refresh as refresh
        with tempfile.TemporaryDirectory() as directory:
            args = Mock(apply=True, assets_bucket=sidecar.ASSETS_BUCKET, pdf_bucket='vomebook/reader-assets-v2',
                        derived_manifest='derived', render_manifest='render', ocr_manifest='ocr',
                        output=Path(directory) / 'candidate.gz')
            with patch.object(sidecar, 'arguments', return_value=args), patch.dict(os.environ, {'HF_TOKEN': 'fixture'}), \
                    patch.object(sidecar, 'HfFileSystem'), patch.object(sidecar, 'build', return_value={'v': 1, 'f': {}}), \
                    patch.object(publication, 'current', return_value=({'generation': 'a' * 64}, {'derived_pdf_redirects': {'x': 'y'}})), \
                    patch('scripts.reader_bucket_store.HubBucketStore', autospec=True) as hub, \
                    patch.object(refresh, 'prepare', side_effect=ValueError('audit failed')) as audit, \
                    patch.object(sidecar, 'batch_bucket_files') as upload, patch.object(sidecar, 'publish_catalog') as catalog:
                hub.return_value.read_graph_json.return_value = ({'redirect_sidecar_pending': False}, 'digest')
                with self.assertRaisesRegex(ValueError, 'audit failed'):
                    sidecar.main()
                audit.assert_called_once(); upload.assert_not_called(); catalog.assert_not_called()
                hub.return_value.read_graph_json.return_value = ({'redirect_sidecar_pending': True}, 'digest')
                with self.assertRaisesRegex(RuntimeError, 'reconciliation is pending'):
                    sidecar.main()
                audit.assert_called_once(); upload.assert_not_called(); catalog.assert_not_called()

    def test_s3_bucket_store_fs_reads_indexes_without_hf_resolver(self):
        class Store:
            objects = {('vomebook/reader-assets-v2', 'a.json'): b'{"files":[1]}'}

            def read_bytes(self, bucket, path):
                try:
                    return self.objects[(bucket, path)]
                except KeyError:
                    raise FileNotFoundError(path) from None

        with patch.dict(os.environ, {'HF_S3_ACCESS_KEY_ID': 'fixture',
                                     'HF_S3_SECRET_ACCESS_KEY': 'fixture'}), \
                patch('scripts.reader_bucket_store.S3BucketStore', return_value=Store()):
            fs = sidecar._BucketStoreFS.from_environment()
        self.assertIsInstance(fs, sidecar._BucketStoreFS)
        with fs.open('hf://buckets/vomebook/reader-assets-v2/a.json', 'rb') as stream:
            self.assertEqual(json.loads(stream.read()), {'files': [1]})
        self.assertEqual(fs.read_bucket_json('vomebook/reader-assets-v2', 'a.json'), {'files': [1]})
        with self.assertRaises(FileNotFoundError):
            fs.open('hf://buckets/vomebook/reader-assets-v2/missing.json', 'rb')
        with patch.dict(os.environ, {'HF_S3_ACCESS_KEY_ID': '', 'HF_S3_SECRET_ACCESS_KEY': ''}):
            self.assertIsNone(sidecar._BucketStoreFS.from_environment())

    def test_every_sidecar_workflow_supplies_authoritative_s3_credentials(self):
        root = Path(__file__).resolve().parents[1] / '.github' / 'workflows'
        checked = set()
        for path in root.glob('*.yml'):
            steps = path.read_text(encoding='utf-8').split('      - name: ')
            for step in steps:
                if 'python scripts/build_reader_assets_v2_sidecar.py --apply' in step:
                    self.assertIn('HF_S3_ACCESS_KEY_ID: ${{ secrets.HF_S3_ACCESS_KEY_ID }}', step, str(path))
                    self.assertIn('HF_S3_SECRET_ACCESS_KEY: ${{ secrets.HF_S3_SECRET_ACCESS_KEY }}', step, str(path))
                    checked.add(path.name)
        expected = {'reader-chapter-search-repair.yml', 'reader-chm-repair.yml', 'reader-ebook-stream.yml',
                    'reader-image-stream.yml', 'reader-media-stream.yml',
                    'reader-office-chapters.yml', 'reader-spreadsheet-stream.yml', 'reader-static-pdf-stream.yml',
                    'reader-web-stream.yml'}
        self.assertTrue(expected.issubset(checked), sorted(expected - checked))
        self.assertNotIn('reader-publish-text.yml', checked)

    def test_office_producer_releases_writer_lock_before_unify_runs(self):
        root = Path(__file__).resolve().parents[1] / ".github" / "workflows"
        source = (root / "reader-office-chapters.yml").read_text(encoding="utf-8")
        self.assertIn('group: reader-sidecar', source)
        self.assertIn('operation=unify -f apply=true', source)
        self.assertNotIn('gh run watch', source)

    def test_sidecar_handoff_scans_all_ebook_chapter_indexes_including_chm(self):
        indexes = sidecar.ebook_chapter_indexes("vomebook/reader-assets-v2")
        self.assertIn(("vomebook/reader-assets-v2", "chapters/ebook/chm/index.json"), indexes)
        self.assertEqual(len(indexes), 5)

    def test_stream_upload_roots_are_included_in_catalog_handoff(self):
        indexes = sidecar.stream_processing_indexes("vomebook/reader-assets-v2")
        self.assertEqual(len(indexes), 12)
        for path in ("documents/web/html/index.json", "documents/spreadsheet/csv/index.json", "media/audio/index.json",
                     "pages/image/index-v2.json"):
            self.assertIn(("vomebook/reader-assets-v2", path), indexes)

    def test_image_upload_protection_is_released_only_after_canonical_handoff(self):
        from scripts import reader_lifecycle, reader_stream_index
        bucket = 'vomebook/reader-assets-v2'
        root = 'pages/image/png/' + 'a' * 64
        entry = {'key': 'VoiceOfML/Test\0book.png', 'path': root + '/document.webp',
                 'root': root, 'source_revision': 'rev'}
        with tempfile.TemporaryDirectory() as directory:
            payload = reader_stream_index.publish_checkpoint(bucket, 'pages/image/index-v2-00.json',
                {'files': [], 'failures': []}, [entry], [], {}, Path(directory), None,
                apply=False, kind='image-stream-index')
            path = payload['files'][0]['processing_roots'][0]
            record = reader_lifecycle.processing_record([{'bucket': bucket, 'root': root}], 'reader-stream-upload', {})
            saved = []
            self.assertEqual(sidecar.release_processing_roots([payload], 'b' * 32,
                lambda _: record, lambda name, value: saved.append((name, value))), 1)
            self.assertEqual(next(value for name, value in saved if name == path)['status'], 'released')
            self.assertTrue(any(name.startswith('reader-index/gc/retirements/') for name, _ in saved))

    def test_static_pdf_conversion_indexes_are_included_in_handoff(self):
        indexes=sidecar.static_pdf_processing_indexes('vomebook/reader-assets-v2')
        self.assertEqual(len(indexes),9)
        for extension in ('ppt','pptx','pps','wps','ps','caj','kdh','nh','pdz'):
            self.assertIn(('vomebook/reader-assets-v2',f'documents/pdf/{extension}/index.json'),indexes)

    def test_asx_audio_uses_converter_mode_not_video_category(self):
        entry = {"key": "repo\0book.asx", "mode": "audio", "object": "media/audio/asx/hash/audio.mp3"}
        def read(_fs, _bucket, path):
            if path in {"render", "ocr"}:
                return {"files": {}}
            if path == "media/video/index.json":
                return {"files": [entry]}
            if path in {"pages/image/index.json", "pages/image/index-v2.json"}:
                return {"files": []}
            return {"files": []}
        with patch.object(sidecar, "read_json", side_effect=read):
            result = sidecar.build(None, "vomebook/reader-assets-v2", "vomebook/reader-assets-v2", "derived", "render", "ocr")
        self.assertEqual(result["f"][entry["key"]]["m"], "a")

    def test_chm_sidecar_supports_new_chapter_only_and_retains_legacy_fallback(self):
        bucket='vomebook/reader-assets-v2'
        root='chapters/ebook/chm/'+'a'*64+'/'+'b'*16
        fallback='native/ebook/chm/'+'a'*64+'/document.epub'
        old={'key':'repo\0old.chm','extension':'chm','manifest':root+'/chapter-manifest.json',
             'fallback':fallback,'object':fallback}
        new={'key':'repo\0new.chm','extension':'chm','manifest':root+'/chapter-manifest.json'}
        files={}
        sidecar.add_index(files,{'files':[old,new]},{'chm':'e'},bucket,chapters=True)
        self.assertEqual(files[old['key']]['f'],fallback)
        self.assertNotIn('f',files[new['key']])
        for entry in (old,new):
            self.assertEqual(files[entry['key']]['p'],entry['manifest'])
            self.assertEqual(files[entry['key']]['c'],entry['manifest'])

    def test_chm_reconversion_does_not_create_fallback_retirement_hint(self):
        from scripts import reader_lifecycle,reader_gc_retirement, pilot_epub_chapters
        bucket='vomebook/reader-assets-v2';fallback='native/ebook/chm/'+'a'*64+'/document.epub'
        old={'key':'repo\0book.chm','extension':'chm','manifest':'chapters/ebook/chm/'+'b'*64+'/'+'c'*16+'/chapter-manifest.json',
             'fallback':fallback,'object':fallback}
        new={'key':old['key'],'extension':'chm','manifest':'chapters/ebook/chm/'+'b'*64+'/'+'d'*16+'/chapter-manifest.json'}
        new=pilot_epub_chapters.preserve_existing_chm_fallback({'files':[old]},new)
        before={};after={}
        sidecar.add_index(before,{'files':[old]},{'chm':'e'},bucket,chapters=True)
        sidecar.add_index(after,{'files':[new]},{'chm':'e'},bucket,chapters=True)
        hint=reader_gc_retirement.record(reader_lifecycle.sidecar_references({'f':before}),
            reader_lifecycle.sidecar_references({'f':after}),'e'*32,'catalog-replacement')
        self.assertIsNotNone(hint)
        self.assertNotIn(fallback,[item['path'] for item in hint[1]['removed']])
        self.assertEqual(after[old['key']]['f'],fallback)

    def test_only_new_processing_roots_are_published_as_released(self):
        bucket = "vomebook/reader-assets-v2"
        root = "chapters/ebook/epub/" + "a" * 64 + "/" + "b" * 16
        path = "reader-index/processing/office-chapters-" + "c" * 32 + ".json"
        entry = {"key": "VoiceOfML/Test\0book.docx", "manifest": root + "/chapter-manifest.json",
                 "processing_roots": [path]}
        record = processing_record([{"bucket": bucket, "root": root}], "office-chapter-upload", {})
        values = {path: record}
        written = []
        count = sidecar.release_processing_roots(
            [{"files": [entry]}], "d" * 32, values.__getitem__,
            lambda name, value: (written.append(name), values.__setitem__(name, value)))
        self.assertEqual(count, 1)
        self.assertIn(path, written)
        receipt = next(name for name in written if name.startswith('reader-index/gc/retirements/'))
        self.assertEqual(values[receipt]['roots'], [{'bucket': bucket, 'root': root.rsplit('/', 1)[0]}])
        self.assertEqual(values[path]["status"], "released")
        self.assertEqual(values[path]["generation"], "d" * 32)

        written.clear()
        count = sidecar.release_processing_roots(
            [{"files": [entry]}], "e" * 32, values.__getitem__,
            lambda name, value: written.append(name))
        self.assertEqual(count, 0)
        self.assertEqual(written, [])

    def test_chapter_only_upload_handoff_cannot_touch_old_native_fallback(self):
        bucket='vomebook/reader-assets-v2'
        root='chapters/ebook/chm/'+'a'*64+'/'+'b'*16
        old='native/ebook/chm/'+'c'*64+'/document.epub'
        entry={'key':'VoiceOfML/Test\0book.chm','root':root,'manifest':root+'/chapter-manifest.json'}
        from scripts import reader_stream_index
        import tempfile
        with tempfile.TemporaryDirectory() as directory:
            result=reader_stream_index.publish_checkpoint(bucket,'chapters/ebook/chm/index.json',
                {'files':[{'key':'other','fallback':old}]},[entry],[],{},Path(directory),None,
                apply=False,kind='ebook-chapter-stream-index')
            current=next(x for x in result['files'] if x['key']==entry['key'])
            path=current['processing_roots'][0]
            record=processing_record([{'bucket':bucket,'root':root}],'reader-stream-upload',{})
            saved=[]
            sidecar.release_processing_roots([result],'d'*32,lambda _:record,lambda name,value:saved.append((name,value)))
            hints=[value for name,value in saved if name.startswith('reader-index/gc/retirements/')]
            self.assertEqual(len(hints),1)
            self.assertNotIn('native/ebook/',str(hints))
            self.assertEqual(next(x for x in result['files'] if x['key']=='other')['fallback'],old)

    def test_parallel_release_publishes_every_media_root_and_hint(self):
        bucket = "vomebook/reader-assets-v2"
        entries, values = [], {}
        for number in range(40):
            digest = f"{number:064x}"
            root = f"media/audio/mp3/{digest}"
            path = f"reader-index/processing/stream-upload-{number:032x}.json"
            entries.append({"key": f"VoiceOfML/Test\0audio-{number}.mp3",
                            "object": root + "/audio.webm", "processing_roots": [path]})
            values[path] = processing_record(
                [{"bucket": bucket, "root": root}], "reader-stream-upload", {"run_id": str(number)})
        written, lock = [], threading.Lock()

        def publish(name, value):
            with lock:
                written.append(name)
                values[name] = value

        count = sidecar.release_processing_roots([{"files": entries}], "d" * 32,
                                                 values.__getitem__, publish)
        self.assertEqual(count, 40)
        self.assertEqual(sum(name.startswith('reader-index/processing/') for name in written), 40)
        self.assertEqual(sum(name.startswith('reader-index/gc/retirements/') for name in written), 40)
        for entry in entries:
            path = entry["processing_roots"][0]
            self.assertEqual(values[path]["status"], "released")
            self.assertEqual(values[path]["generation"], "d" * 32)

    def test_verified_text_roots_use_the_same_explicit_catalog_handoff(self):
        bucket = "vomebook/reader-assets-v2"
        root = "documents/text/txt/" + "a" * 64
        path = "reader-index/processing/text-" + "b" * 32 + ".json"
        entry = {"key": "VoiceOfML/Test\0book.txt", "object": root + "/document.txt",
                 "processing_roots": [path]}
        record = processing_record([{"bucket": bucket, "root": root}], "text-utf8-upload", {})
        written = []
        count = sidecar.release_processing_roots(
            [{"files": [entry]}], "c" * 32, lambda _: record,
            lambda name, value: written.append((name, value)))
        self.assertEqual(count, 1)
        self.assertEqual(next(value for name, value in written if name == path)['status'], 'released')


if __name__ == "__main__":
    unittest.main()
