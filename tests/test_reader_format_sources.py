"""Automatic batches must progress past revision churn to actionable source keys."""
import base64
import copy
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from scripts import reader_format_sources as subject
from scripts import reader_assets, reader_image_avif as image_avif, reader_stream_index, search_publication_pointer
from scripts import reader_format_daily as daily, pilot_epub_chapters as chapters
from scripts import pilot_text_stream as text, pilot_web_stream as web
from scripts import pilot_image_page_stream as image, pilot_media_stream as media
from scripts import convert_reader_assets as converter

backlog = subject.backlog
REPO, OTHER = 'VoiceOfML/Test', 'VoiceOfML/Other'
OLD, NEW, GENERATION = 'a' * 40, 'b' * 40, '1' * 64
SHA_A, SHA_B = '2' * 64, '3' * 64


class SourcesTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.root = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.source, self.revisions, self.output = [self.root / name for name in ('search.json', 'commits.json', 'filtered.json')]
        self.pins = {REPO: NEW, OTHER: OLD}
        self.revisions.write_text(json.dumps(self.pins))
        self.rows, self.routes, self.indexes, self.metadata = [], {}, {}, {}
        self.pointer = search_publication_pointer.make_pointer(GENERATION, None, '4' * 32)
        self.reader_pointer = {'generation': '5' * 64}
        self.hub = Mock()
        self.hub.read_bytes.side_effect = lambda bucket, path: self.pointer if path == backlog.CURRENT else b'manifest'
        self.api = Mock()
        self.api.repo_info.side_effect = lambda repo, **kw: SimpleNamespace(sha=self.pins[repo])
        self.api.get_paths_info.side_effect = lambda repo, paths, **kw: [
            self.metadata[(repo, kw['revision'], path)] for path in paths
            if (repo, kw['revision'], path) in self.metadata]
        self.indexes['chapters/ebook/epub/index.json'] = self.index('ebook-chapter-stream-index')
        self.indexes['pages/image/index-v2.json'] = {
            'version': 1, 'kind': 'image-stream-index', 'files': [{'key': 'historical-image'}], 'failures': []}
        self.catalog = {'base_sidecar': {'sha256': '6' * 64}}
        self.stack.enter_context(patch.object(backlog.publication, 'current', return_value=(
            self.reader_pointer, self.catalog)))
        self.stack.enter_context(patch.object(backlog.publication, 'pinned_base', return_value={'f': self.routes}))
        self.stack.enter_context(patch.object(backlog.publication, 'project_sidecar', return_value={'f': self.routes}))
        self.stack.enter_context(patch.object(backlog.publication, 'observe_consumer', return_value={
            **self.reader_pointer, 'projection_verified': True}))
        self.stack.enter_context(patch.object(backlog.matrix, 'read_json', side_effect=lambda fs, bucket, path: self.indexes.get(path, {})))
        self.capture = self.stack.enter_context(patch.object(backlog, 'capture_search', side_effect=self.capture_search))
        def capture_generation(_hub, generation):
            if generation != GENERATION:
                raise ValueError('published search manifest identity differs')
            return b'manifest', self.published, self.pins
        self.capture_generation = self.stack.enter_context(
            patch.object(backlog, 'capture_generation', side_effect=capture_generation))

    @staticmethod
    def index(kind):
        return {'version': 1, 'kind': kind, 'files': [], 'failures': []}

    def capture_search(self, *args, **kwargs):
        return self.pointer, b'manifest', self.published, self.pins, {}

    def add(self, name, ext='docx', state='new', *, profile=None):
        key, path = REPO + '\0' + name + '.' + ext, name + '.' + ext
        self.rows.append([0, name, ext, 0, 1, 0])
        metadata = SimpleNamespace(path=path, lfs={'sha256': SHA_A if state == 'unchanged' else SHA_B}, blob_id=None)
        self.metadata[(REPO, NEW, path)] = metadata
        if ext in {'docx', 'epub', 'chm'}:
            chapter_ext = 'chm' if ext == 'chm' else 'epub'
            index_path, kind, mode = f'chapters/ebook/{chapter_ext}/index.json', 'ebook-chapter-stream-index', 'e'
        elif ext == 'jpg':
            index_path, kind, mode = 'pages/image/index-v2.json', 'image-stream-index', 'i'
        elif ext == 'mp3':
            index_path, kind, mode = 'media/audio/index.json', 'media-stream-index', 'a'
        elif ext in {'md', 'markdown'}:
            index_path, kind, mode = 'documents/text/index.json', 'text-stream-index', 'k'
        elif ext == 'xlsx':
            index_path, kind, mode = 'documents/spreadsheet/xlsx/index.json', 'spreadsheet-html-stream-index', 'h'
        else:
            index_path, kind, mode = f'documents/web/{ext}/index.json', 'web-document-stream-index', 'h'
        index = self.indexes.setdefault(index_path, self.index(kind))
        entry = {'key': key, 'source_revision': NEW if state == 'same' else OLD,
                 'source_sha256': SHA_A, 'source_extension': ext, 'bucket': backlog.READER_BUCKET,
                 'manifest': f'chapters/ebook/{ext}/{name}/chapter-manifest.json'}
        if profile is not None:
            entry['profile'] = profile
        if state in {'unchanged', 'changed', 'same', 'unknown', 'mismatch'}:
            index['files'].append(entry)
            self.routes[key] = {'s': 2, 'm': mode, 'b': backlog.READER_BUCKET, 'p': entry['manifest']}
        if state == 'unknown':
            del self.metadata[(REPO, NEW, path)]
        if state == 'mismatch':
            self.routes[key]['p'] = 'other'
        if state == 'failure':
            index['failures'].append({'key': key, 'source_revision': NEW})
        if state == 'pending':
            number = reader_stream_index.shard_for(key, 8)
            shard = self.index(kind)
            shard['files'].append({**entry, 'source_revision': NEW})
            self.indexes[f'chapters/ebook/epub/index-{number:02d}.json'] = shard
        return key

    def write_source(self):
        self.payload = {'v': 2, 'rp': [REPO, OTHER], 'fd': [[], ['unused']], 'rc': self.rows}
        self.published = copy.deepcopy(self.payload)
        # Normal fetch omits sizes, publication may normalize the OCR bit.
        for row in self.published['rc']:
            row[4], row[5] = 100, 1
            if row[2] in {'jpg', 'jpeg', 'png', 'bmp', 'webp', 'gif'}:
                row[4] = 2 * 1024 * 1024
        self.source.write_text(json.dumps(self.payload))

    def prepare(self, extension='docx', generation=GENERATION, **options):
        return subject.prepare(extension=extension, generation=generation, search_data=self.source,
                               revisions=self.revisions, output=self.output, hub=self.hub,
                               api=self.api, fs=Mock(), client=Mock(), **options)

    def test_inspection_scope_limits_profile_selector_work(self):
        self.assertEqual(subject._inspection_scope('epub', False), 'epub')
        self.assertEqual(subject._inspection_scope('azw3', False), 'ebook')
        self.assertEqual(subject._inspection_scope('chm', False), 'ebook')
        self.assertEqual(subject._inspection_scope('html', True), 'web')
        self.assertEqual(subject._inspection_scope('html', False), 'all')

    def test_missing_chm_route_is_blocked_before_worker_and_new_source_stays_selectable(self):
        orphan = self.add('orphan', 'chm', 'same', profile=chapters.CHM_PROFILE)
        original_route = self.routes.pop(orphan)
        self.write_source()
        details = {}
        summary, _ = backlog.inspect(hub=self.hub, api=self.api, fs=Mock(), client=Mock(),
                                     threshold=1, details_out=details)
        row = details['rows'][orphan]
        self.assertEqual(row['state'], 'route_or_index_mismatch')
        self.assertFalse(summary['publication_ready'])
        self.assertEqual(summary['remote_writes'], 0)
        self.assertEqual(summary['dispatches'], 0)
        decision = daily.plan(summary)['formats']['chm']
        self.assertEqual(decision['state'], 'blocked')
        self.assertIn('source_identity_unknown', decision['reasons'])
        self.assertEqual(decision['counts']['definite_backlog'], 0)
        self.assertEqual(self.prepare('chm')['selected_records'], 0)
        self.assertEqual(reader_assets.decode_search_payload(json.loads(self.output.read_text())), [])

        # Characterize the actual CHM worker: same profile/revision means no
        # attempt even if an erroneous first-conversion subset contained it.
        record = details['records'][orphan]
        with patch.object(chapters, 'unchanged_sources', return_value=set()):
            pending, worker_report = chapters.pending_chapter_sources(
                [record], self.indexes['chapters/ebook/chm/index.json'], 'chm', None)
        self.assertEqual(pending, [])
        self.assertEqual(worker_report['pending_total'], 0)

        api = Mock()
        api.active_children.return_value = []
        verify = Mock()
        controller = daily.Controller(api=api, refresh=lambda: summary, verify=verify,
                                      journal=self.root / 'daily-journal.json', expected_sha=OLD,
                                      enabled=True, known_writers=True, timeout_seconds=60)
        result = controller.run(summary)
        self.assertEqual(result['status'], 'blocked')
        self.assertEqual(result['batches'], 0)
        self.assertEqual(result['formats']['chm']['state'], 'blocked')
        api.dispatch.assert_not_called()
        verify.assert_not_called()

        fresh = self.add('actually-new', 'chm')
        self.write_source()
        details = {}
        mixed, _ = backlog.inspect(hub=self.hub, api=self.api, fs=Mock(), client=Mock(),
                                   threshold=1, details_out=details)
        self.assertEqual(details['rows'][fresh]['state'], 'not_mapped')
        self.assertEqual(daily.plan(mixed)['formats']['chm']['state'], 'blocked')
        self.output = self.root / 'only-new.json'
        self.assertEqual(self.prepare('chm')['selected_records'], 1)
        self.assertEqual(set(backlog.source_records(json.loads(self.output.read_text()), self.pins)), {fresh})

        # A restored fixture route clears the diagnostic; this is not an
        # implementation of, or authorization for, a production recovery.
        self.routes[orphan] = original_route
        restored, _ = backlog.inspect(hub=self.hub, api=self.api, fs=Mock(), client=Mock(), threshold=1)
        self.assertEqual(daily.plan(restored)['formats']['chm']['state'], 'triggered')
        self.assertFalse(restored['publication_ready'])

    def test_real_classification_to_sources_and_controller_for_all_63_formats(self):
        self.assertEqual(len(backlog.EXTENSIONS), 62)
        self.assertEqual(set(backlog.EXTENSIONS), set(daily.FORMATS))
        configs = {
            'image': ('pages/image/index-v2.json', 'image-stream-index', 'i', 'path'),
            'office-chapters': ('chapters/ebook/epub/index.json', 'ebook-chapter-stream-index', 'e', 'manifest'),
            'text': ('documents/text/index.json', 'text-stream-index', 't', 'object'),
        }
        keys = {}
        for ext, (family, _workflow, _mode) in backlog.EXTENSIONS.items():
            if family in configs:
                index_path, kind, mode, field = configs[family]
            elif family in {'ebook', 'chm'}:
                index_path, kind, mode, field = (f'chapters/ebook/{ext}/index.json',
                                                   'ebook-chapter-stream-index', 'e', 'manifest')
            elif family == 'media':
                media_kind = reader_assets.bucket_conversion_contract('', '', ext)[1]
                mode = {'audio': 'a', 'video': 'v'}[media_kind]
                index_path, kind, field = f'media/{media_kind}/index.json', 'media-stream-index', 'object'
            elif family in {'web', 'spreadsheet', 'static-pdf'}:
                prefix, kind, mode = {'web': ('web', 'web-document-stream-index', 'h'),
                                      'spreadsheet': ('spreadsheet', 'spreadsheet-html-stream-index', 'h'),
                                      'static-pdf': ('pdf', 'static-pdf-stream-index', 'p')}[family]
                index_path, field = f'documents/{prefix}/{ext}/index.json', 'object'
            else:
                self.fail('unhandled family: ' + family)
            index = self.indexes.setdefault(index_path, self.index(kind))
            path, mapped_path = f'shared.{ext}', f'mapped.{ext}'
            orphan, new, mapped = (f'{REPO}\0{path}', f'{OTHER}\0{path}', f'{REPO}\0{mapped_path}')
            keys[ext] = orphan, new, mapped
            self.rows.extend([[0, 'shared', ext, 0, 1, 0], [1, 'shared', ext, 0, 1, 0],
                              [0, 'mapped', ext, 0, 1, 0]])
            for repo, revision, source_path in ((REPO, NEW, path), (OTHER, OLD, path), (REPO, NEW, mapped_path)):
                self.metadata[(repo, revision, source_path)] = SimpleNamespace(
                    path=source_path, lfs={'sha256': SHA_A}, blob_id=None)
            # The output path is deliberately shared across formats and keys.
            # Only exact repo + source path may identify the orphan.
            def entry(key):
                return {'key': key, 'source_revision': NEW, 'source_sha256': SHA_A,
                        'source_extension': ext, 'bucket': backlog.READER_BUCKET,
                        field: 'shared/output', **({'profile': chapters.CHM_PROFILE} if ext == 'chm' else {})}
            index['files'].extend([entry(orphan), entry(mapped)])
            self.routes[mapped] = {'s': 2, 'm': mode, 'b': backlog.READER_BUCKET, 'p': 'shared/output'}
            if family == 'media' and reader_assets.is_native_browser_media_extension(ext):
                profile, media_mode, _output = reader_assets.bucket_conversion_contract('', '', ext, 100)
                index.setdefault('native_direct', []).append({
                    'key': new, 'repo': OTHER, 'path': path, 'extension': ext,
                    'mode': media_mode, 'profile': profile,
                    'proof': 'native-browser-media-codec-v1',
                    'source_revision': OLD, 'source_sha256': SHA_A, 'source_bytes': 100,
                })
        self.write_source()
        details = {}
        summary, _ = backlog.inspect(hub=self.hub, api=self.api, fs=Mock(), client=Mock(),
                                     threshold=1, details_out=details)
        decisions = daily.plan(summary)['formats']
        reports = {row['extension']: row for row in summary['formats']}
        self.assertFalse(summary['publication_ready'])
        self.assertEqual((summary['remote_writes'], summary['dispatches']), (0, 0))
        def native_direct_extension(ext):
            family = backlog.EXTENSIONS[ext][0]
            return ((family == 'image' and ext in image_avif.NATIVE_BROWSER_FORMATS)
                    or (family == 'media' and reader_assets.is_native_browser_media_extension(ext)))
        for ext, (orphan, new, mapped) in keys.items():
            with self.subTest(extension=ext):
                direct = native_direct_extension(ext)
                self.assertEqual([details['rows'][key]['state'] for key in (orphan, new, mapped)],
                                 ['route_or_index_mismatch',
                                  'native_direct' if direct else 'not_mapped', 'same_revision'])
                report = reports[ext]
                self.assertEqual((report['sources'], report['not_mapped'], report['native_direct'],
                                  report['source_identity_unknown'], report['source_content_unchanged'],
                                  report['definite_backlog']),
                                 (3, 0 if direct else 1, 1 if direct else 0, 1, 1, 0 if direct else 1))
                self.assertFalse(report['all_source_identities_checked'])
                self.assertFalse(report['trigger_ready'])
                self.assertEqual(decisions[ext]['state'], 'blocked')
                self.assertIn('source_identity_unknown', decisions[ext]['reasons'])
                if direct:
                    continue
                self.output = self.root / (ext + '-filtered.json')
                self.assertEqual(self.prepare(ext)['selected_records'], 1)
                self.assertEqual(set(backlog.source_records(json.loads(self.output.read_text()), self.pins)), {new})
        # With only the synthetic projection restored, each single real new
        # source independently qualifies for planning, not publication.
        for ext, (orphan, _new, mapped) in keys.items():
            self.routes[orphan] = dict(self.routes[mapped])
        restored, _ = backlog.inspect(hub=self.hub, api=self.api, fs=Mock(), client=Mock(), threshold=1)
        for ext, decision in daily.plan(restored)['formats'].items():
            with self.subTest(restored_extension=ext):
                direct = native_direct_extension(ext)
                self.assertEqual(decision['state'], 'complete' if direct else 'triggered')
                self.assertEqual(decision['counts']['definite_backlog'], 0 if direct else 1)
                if direct:
                    self.assertEqual(decision['counts']['native_direct'], 1)
        self.assertFalse(restored['publication_ready'])
        self.assertTrue(all(not row['trigger_ready'] for row in restored['formats']))

    def test_withdrawn_source_is_not_reconverted_even_with_threshold_one(self):
        withdrawn = self.add('intentionally-withdrawn')
        remaining = self.add('actual-new')
        self.catalog['suppressed_sources'] = [withdrawn]
        self.write_source()
        report = self.prepare()
        self.assertEqual(report['source_records'], 2)
        self.assertEqual(report['selected_records'], 1)
        self.assertEqual(set(backlog.source_records(json.loads(self.output.read_text()), self.pins)), {remaining})

    def test_reviewed_chm_profile_enters_queue_without_source_change(self):
        legacy = 'chm-epub-chapters-v9-source-text'
        current = 'chm-epub-chapters-v10-exact-sections'
        self.add('same-revision', 'chm', 'same', profile=legacy)
        self.add('same-content', 'chm', 'unchanged', profile=legacy)
        self.add('current', 'chm', 'same', profile=current)
        self.add('missing-profile', 'chm', 'same')
        self.add('unknown-profile', 'chm', 'same', profile='unreviewed')
        self.add('unknown-source', 'chm', 'unknown', profile=legacy)
        self.add('wrong-route', 'chm', 'mismatch', profile=legacy)
        broken = self.add('previous-failure', 'chm', 'same', profile=legacy)
        legacy_index = self.indexes['chapters/ebook/chm/index.json']
        legacy_index['failures'].append({'key': broken, 'source_revision': NEW})
        stale_failure = self.add('previous-v10-failure', 'chm', 'unchanged', profile=legacy)
        legacy_index['failures'].append({'key': stale_failure, 'source_revision': OLD, 'profile': current})
        with_fallback = self.add('fallback-preserved', 'chm', 'same', profile=legacy)
        next(e for e in legacy_index['files'] if e['key'] == with_fallback)['fallback'] = 'native/ebook/chm/fallback.epub'
        historical_match = self.add('fallback-matches-wrong-chapter', 'chm', 'same', profile=legacy)
        e = next(e for e in legacy_index['files'] if e['key'] == historical_match)
        e['object'] = self.routes[historical_match]['p']
        self.routes[historical_match].update(c='chapters/ebook/chm/different/chapter-manifest.json', cb=backlog.READER_BUCKET)
        self.write_source()
        proof_file = self.root / 'chm-proof.json'
        report = self.prepare('chm', profile_proof=proof_file)
        self.assertEqual(report['selected_records'], 2)
        payload = json.loads(self.output.read_text())
        self.assertEqual({r['File'] for r in reader_assets.decode_search_payload(payload)},
                         {'same-revision', 'same-content'})
        proof = json.loads(proof_file.read_text())
        self.assertEqual(proof['search_generation'], GENERATION)
        self.assertEqual(proof['reader_generation'], self.reader_pointer['generation'])
        self.assertEqual(proof['profile_keys'], {REPO + '\0' + name + '.chm': SHA_A
                                                for name in ('same-revision', 'same-content')})
        self.output = self.root / 'profile-disabled.json'
        new_key = self.add('actual-new', 'chm')
        self.write_source()
        self.assertEqual(self.prepare('chm', include_profile_upgrades=False)['selected_records'], 1)
        self.assertEqual(set(backlog.source_records(json.loads(self.output.read_text()), self.pins)), {new_key})

    def test_revision_churn_before_ten_new_sources_filters_by_key_for_office_and_sheet(self):
        for ext in ('docx', 'xlsx'):
            for number in range(12):
                self.add('a-unchanged-' + str(number), ext, 'unchanged')
            for number in range(10):
                self.add('z-new-' + str(number), ext)
            self.add('changed', ext, 'changed')
        self.write_source()
        for ext in ('docx', 'xlsx'):
            with self.subTest(ext=ext):
                self.output = self.root / (ext + '.json')
                report = self.prepare(ext)
                filtered = json.loads(self.output.read_text())
                self.assertEqual(report['selected_records'], 11)
                self.assertEqual(filtered['rp'], self.payload['rp'])
                self.assertEqual(filtered['fd'], self.payload['fd'])
                decoded = reader_assets.decode_search_payload(filtered)
                self.assertEqual({r['Extension'] for r in decoded}, {ext})
                self.assertEqual({r['File'] for r in decoded}, {'changed'} | {'z-new-' + str(n) for n in range(10)})
                planned = backlog.matrix.selected_records(
                    self.output, self.pins, 'office-chapters' if ext == 'docx' else 'spreadsheet', {ext})
                self.assertEqual(len(planned), 11)
                self.assertTrue(all(r['revision'] == NEW for r in planned))
                self.assertFalse(any('a-unchanged-' in r['key'] for r in planned))
        self.assertEqual(self.capture_generation.call_count, 2)  # Exactly one pinned capture per prepare.
        self.capture.assert_not_called()
        self.assertEqual(json.loads(self.revisions.read_text()), self.pins)
        self.assertEqual(json.loads(self.source.read_text()), self.payload)

    def test_failure_pending_unknown_mismatch_same_and_missing_index_are_excluded(self):
        for state in ('failure', 'unknown', 'mismatch', 'same', 'unchanged', 'new', 'changed'):
            self.add(state, state=state)
        self.add('pending', 'epub', 'pending')
        self.add('unverified', 'xlsx')
        del self.indexes['documents/spreadsheet/xlsx/index.json']
        self.write_source()
        self.prepare()
        self.assertEqual([r['File'] for r in reader_assets.decode_search_payload(json.loads(self.output.read_text()))], ['new', 'changed'])
        self.output = self.root / 'empty.json'
        self.assertEqual(self.prepare('xlsx')['selected_records'], 0)
        self.assertEqual(reader_assets.decode_search_payload(json.loads(self.output.read_text())), [])
        self.output = self.root / 'pending.json'
        self.assertEqual(self.prepare('epub')['selected_records'], 0)

    def test_failed_only_selects_recorded_and_unsupported_ebook_failures(self):
        failed = self.add('retry', 'epub', 'failure')
        unsupported = self.add('unsupported', 'epub', 'failure')
        index = self.indexes['chapters/ebook/epub/index.json']
        next(item for item in index['failures'] if item['key'] == failed)['source_revision'] = OLD
        next(item for item in index['failures'] if item['key'] == unsupported).update(
            profile='epub-chapters-v10-native-navigation',
            error="ProfileValidationError: profile bundle TOC anchor is missing or ambiguous")
        self.add('new', 'epub', 'new')
        self.write_source()
        report = self.prepare('epub', failed_only=True)
        self.assertEqual(report['selected_records'], 2)
        decoded = reader_assets.decode_search_payload(json.loads(self.output.read_text()))
        self.assertEqual({r['File'] for r in decoded}, {'retry', 'unsupported'})

    def test_real_48_new_39_changed_filter_keeps_only_known_source_changes(self):
        extensions = ('md', 'markdown', 'html', 'htm', 'mhtml', 'mht')
        for ext in extensions:
            for state, count in (('new', 48), ('changed', 39), ('unchanged', 13)):
                for number in range(count):
                    self.add(f'{state}-{number:02d}', ext, state)
        self.write_source()
        summary, _ = backlog.inspect(hub=self.hub, api=self.api, fs=Mock(), client=Mock())
        for ext in extensions:
            with self.subTest(ext=ext):
                row = next(row for row in summary['formats'] if row['extension'] == ext)
                self.assertEqual((row['not_mapped'], row['source_content_changed']), (48, 39))
                self.assertEqual(row['source_content_unchanged'], 13)
                self.assertTrue(row['all_source_identities_checked'])
                self.assertFalse(row['conversion_dependencies_checked'])
                self.output = self.root / (ext + '.json')
                self.assertEqual(self.prepare(ext)['selected_records'], 87)
                decoded = reader_assets.decode_search_payload(json.loads(self.output.read_text()))
                self.assertEqual({r['File'] for r in decoded},
                                 {f'new-{n:02d}' for n in range(48)} | {f'changed-{n:02d}' for n in range(39)})
                selected = (text.select_records(self.output, self.pins, ext, all_markdown_repos=True)
                            if ext in {'md', 'markdown'} else web.select_records(self.output, self.pins, ext))
                self.assertEqual(len(selected), 87)
                self.assertTrue(all(item['revision'] == NEW for item in selected))

    def test_changed_markdown_and_html_builds_recapture_current_dependencies(self):
        for ext in ('md', 'markdown', 'html', 'htm'):
            self.add('changed', ext, 'changed')
        self.write_source()
        for ext in ('md', 'markdown', 'html', 'htm'):
            with self.subTest(ext=ext):
                self.output = self.root / (ext + '.json')
                self.prepare(ext)
                markdown = ext in {'md', 'markdown'}
                selected = (text.select_records(self.output, self.pins, ext, all_markdown_repos=True)
                            if markdown else web.select_records(self.output, self.pins, ext))
                item = selected[0]
                builds = []
                for revision in (OLD, NEW):
                    image = b'\x89PNG\r\n\x1a\n' + revision.encode()
                    raw = ((f'# Changed {revision}\n![figure](figure.png)\n') if markdown else
                           f'<p>Changed {revision}</p><img src="figure.png">').encode()
                    urls = []
                    def download(url, target, *args, **kwargs):
                        urls.append(url)
                        data = image if url.endswith('.png') else raw
                        target.write_bytes(data)
                        return hashlib.sha256(data).hexdigest(), len(data)
                    with patch.object(text if markdown else converter,
                                      'download' if markdown else 'download_source', side_effect=download), \
                            patch.object(web, 'download_source', side_effect=download):
                        builder = text if markdown else web
                        entry, files = builder.build_one({**item, 'revision': revision},
                            self.root / (ext + revision), None, backlog.READER_BUCKET)
                    output = Path(files[entry['object']]).read_bytes()
                    self.assertIn(base64.b64encode(image), output)
                    self.assertEqual(entry['source_sha256'], hashlib.sha256(raw).hexdigest())
                    self.assertTrue(all('/' + revision + '/' in url for url in urls))
                    self.assertEqual(len(urls), 2)
                    builds.append(entry)
                self.assertNotEqual(builds[0]['object'], builds[1]['object'])
                self.assertEqual(builds[1]['source_revision'], NEW)

    def test_dependency_read_errors_fail_build_and_strict_web_batch(self):
        item = {'repo': REPO, 'path': 'changed.html', 'extension': 'html', 'revision': NEW}
        def download(url, target, **kwargs):
            data = b'<p>Changed body</p><img src="figure.png">' if url.endswith('.html') else b'PNG'
            target.write_bytes(data)
            return hashlib.sha256(data).hexdigest(), len(data)
        original_read = Path.read_bytes
        def read(path):
            if 'html-resources' in path.parts:
                raise OSError('dependency read failed')
            return original_read(path)
        with patch.object(converter, 'download_source', side_effect=download), \
                patch.object(web, 'download_source', side_effect=download), \
                patch.object(Path, 'read_bytes', read), \
                patch.object(reader_stream_index, 'read_index', return_value=self.index('web-document-stream-index')), \
                patch.object(reader_stream_index, 'publish_checkpoint') as checkpoint:
            with self.assertRaisesRegex(OSError, 'dependency read failed'):
                web.build_one(item, self.root / 'failed-web', None, backlog.READER_BUCKET)
            status = reader_stream_index.run_documents([item], bucket=backlog.READER_BUCKET,
                token=None, limit=10, retry_failures=False, strict=True, apply=False,
                prefix='documents/web', kind='web-document-stream-index', build=web.build_one,
                work=self.root / 'strict-web')
            self.assertEqual(status, 1)
            self.assertEqual(checkpoint.call_args.args[3], [])
            self.assertEqual(len(checkpoint.call_args.args[4]), 1)
            self.assertEqual(checkpoint.call_args.args[5], {})
        def markdown_download(url, target, token, **kwargs):
            if url.endswith('.png'):
                raise OSError('dependency read failed')
            target.write_bytes(b'# Changed body\n![figure](figure.png)\n')
        with patch.object(text, 'download', side_effect=markdown_download):
            with self.assertRaisesRegex((ValueError, OSError), 'dependency read failed'):
                text.build_one({**item, 'path': 'changed.md', 'extension': 'md'},
                               self.root / 'failed-md', None, backlog.READER_BUCKET)

    def test_full_inventory_and_pins_must_match_before_any_output(self):
        self.add('new')
        self.add('other-format', 'xlsx')
        self.write_source()
        original = self.source.read_bytes()
        for mutation in ('missing', 'extra', 'path', 'revision', 'generation'):
            with self.subTest(mutation=mutation):
                payload = copy.deepcopy(self.payload)
                if mutation == 'missing': payload['rc'].pop()
                if mutation == 'extra': payload['rc'].append([0, 'extra', 'docx', 0, 1, 0])
                if mutation == 'path': payload['fd'][0] = ['different']
                self.source.write_text(json.dumps(payload))
                self.revisions.write_text(json.dumps({**self.pins, REPO: OLD} if mutation == 'revision' else self.pins))
                with self.assertRaises(ValueError):
                    self.prepare(generation='f' * 64 if mutation == 'generation' else GENERATION)
                self.assertFalse(self.output.exists())
        self.source.write_bytes(original)

    def test_dataset_head_advance_preserves_pinned_revision_prepare(self):
        key = self.add('new')
        self.write_source()
        calls = []
        def repo_info(repo, **kw):
            calls.append((repo, kw))
            return SimpleNamespace(sha=kw.get('revision', 'f' * 40))
        self.api.repo_info.side_effect = repo_info
        report = self.prepare()
        self.assertEqual(report['selected_records'], 1)
        self.assertEqual(set(backlog.source_records(json.loads(self.output.read_text()), self.pins)), {key})
        self.assertEqual(len(calls), 4)
        self.assertTrue(all(kw['revision'] == self.pins[repo] for repo, kw in calls))
        self.api.repo_info.side_effect = lambda repo, **kw: SimpleNamespace(sha=OLD)
        self.output = self.root / 'stale-pin.json'
        with self.assertRaisesRegex(ValueError, 'pinned source revision'):
            self.prepare()
        self.assertFalse(self.output.exists())

    def boost_source(self, name_prefix, number, ext, state, size, shard):
        for candidate in range(1000):
            name = f'{name_prefix}-{number:02d}-{candidate}'
            path = f'{name}.{ext}'
            if reader_stream_index.shard_for(f'{REPO}\0{path}', 8) == shard:
                break
        else:
            self.fail('could not find a fixture key for shard')
        key = self.add(name, ext, state,
                       profile=reader_assets.NATIVE_MEDIA_PROFILE if ext == 'mp3' else None)
        self.metadata[(REPO, NEW, path)].size = size
        return key

    def test_boosted_subset_never_selects_browser_native_jpg_or_mp3(self):
        budget = 256 * 1024**2
        self.boost_source('regular', 0, 'jpg', 'new', budget // 3, 2)
        self.boost_source('regular', 1, 'jpg', 'changed', budget // 3, 2)
        self.boost_source('another-shard', 0, 'jpg', 'new', 10, 6)
        self.write_source()
        self.output = self.root / 'jpg.json'
        with self.assertRaisesRegex(ValueError, 'no actionable sources'):
            self.prepare('jpg', boost_limit=4)
        self.assertFalse(self.output.exists())

        # An unverified native media extension remains actionable; a codec
        # proof with the exact source revision makes it direct and skipped.
        budget = 512 * 1024**2
        proofs = []
        for prefix, number, size, shard in (('regular', 0, budget // 3, 2),
                                            ('regular', 1, budget // 3, 2),
                                            ('another-shard', 0, 10, 6)):
            key = self.boost_source(prefix, number, 'mp3', 'new', size, shard)
            repo, path = key.split('\0', 1)
            proofs.append({
                'key': key, 'repo': repo, 'path': path, 'extension': 'mp3',
                'mode': 'audio', 'profile': reader_assets.NATIVE_MEDIA_PROFILE,
                'proof': 'native-browser-media-codec-v1',
                'source_revision': NEW, 'source_sha256': SHA_B, 'source_bytes': 100,
            })
        self.indexes['media/audio/index.json']['native_direct'] = proofs
        self.write_source()
        self.output = self.root / 'mp3.json'
        with self.assertRaisesRegex(ValueError, 'no actionable sources'):
            self.prepare('mp3', boost_limit=4)
        self.assertFalse(self.output.exists())

    def test_boost_fails_closed_on_missing_or_mismatched_budget_metadata_without_legacy_fallback(self):
        self.boost_source('candidate', 0, 'jpg', 'new', 2 * 1024 * 1024 + 1, 3)
        self.write_source()
        with self.assertRaisesRegex(ValueError, 'boost limit outside'):
            self.prepare('jpg', boost_limit=99)
        with self.assertRaisesRegex(ValueError, 'no actionable sources'):
            self.prepare('jpg', boost_limit=4)
        self.assertFalse(self.output.exists())
        self.assertEqual(self.prepare('jpg')['selected_records'], 0)
        self.assertEqual(json.loads(self.output.read_text())['rc'], [])

    def test_pinned_generation_prepare_survives_pointer_advancing_to_new_generation(self):
        key = self.add('new')
        self.write_source()
        self.pointer = search_publication_pointer.make_pointer('9' * 64, None, '4' * 32)
        self.capture.reset_mock()
        self.capture_generation.reset_mock()
        report = self.prepare()
        self.capture_generation.assert_called_once_with(self.hub, GENERATION)
        self.capture.assert_not_called()
        self.assertEqual(report['selected_records'], 1)
        self.assertEqual(set(backlog.source_records(json.loads(self.output.read_text()), self.pins)), {key})

    def test_selected_not_mapped_requires_exact_metadata_hash(self):
        self.add('new')
        self.write_source()
        for value in (None, SimpleNamespace(path='new.docx', lfs=None, blob_id=None),
                      SimpleNamespace(path='new.docx', lfs={'sha256': 'bad'}, blob_id=OLD),
                      SimpleNamespace(path='foreign.docx', lfs=None, blob_id=OLD)):
            self.metadata.clear()
            if value is not None: self.metadata[(REPO, NEW, 'new.docx')] = value
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.prepare()
            self.assertFalse(self.output.exists())
        self.metadata[(REPO, NEW, 'new.docx')] = SimpleNamespace(path='new.docx', lfs=None, blob_id=OLD)
        self.assertEqual(self.prepare()['selected_records'], 1)
        self.assertTrue(all(call.kwargs['revision'] == NEW for call in self.api.get_paths_info.call_args_list))

    def test_details_out_preserves_pair_and_contains_unchanged_rows_after_checks(self):
        key = self.add('unchanged', state='unchanged')
        self.write_source()
        details = {}
        result = backlog.inspect(hub=self.hub, api=self.api, fs=Mock(), client=Mock(), details_out=details)
        self.assertEqual(len(result), 2)
        self.assertEqual(result[1]['kind'], 'reader-epub-content-backlog')
        self.assertEqual(details['rows'][key]['state'], 'content_unchanged')
        self.assertEqual(details['records'][key]['revision'], NEW)
        self.assertEqual(details['corpus'], self.published)
        self.api.repo_info.side_effect = lambda *a, **kw: SimpleNamespace(sha=OLD)
        untouched = {'sentinel': True}
        with self.assertRaises(ValueError):
            backlog.inspect(hub=self.hub, api=self.api, fs=Mock(), client=Mock(), details_out=untouched)
        self.assertEqual(untouched, {'sentinel': True})

    def test_refuses_overwrite_symlink_and_invalid_or_duplicate_corpus(self):
        self.add('new')
        self.write_source()
        for output in (self.source, self.revisions):
            self.output = output
            with self.assertRaisesRegex(ValueError, 'new distinct path'): self.prepare()
        self.output = self.root / 'symlink.json'
        self.output.symlink_to(self.root / 'absent.json')
        with self.assertRaisesRegex(ValueError, 'new distinct path'): self.prepare()
        self.output = self.root / 'filtered.json'
        for payload in ([], {**self.payload, 'rc': self.rows * 2}):
            self.source.write_text(json.dumps(payload))
            with self.assertRaises(ValueError): self.prepare()
        self.assertFalse(self.output.exists())
        self.capture.assert_not_called()
        self.capture_generation.assert_not_called()

    def test_ebook_profile_upgrade_requires_proof_and_emits_prior_source_pin(self):
        key = self.add('upgraded', 'epub', 'unchanged', profile='epub-chapters-v9-cover-toc')
        entry = next(e for e in self.indexes['chapters/ebook/epub/index.json']['files'] if e['key'] == key)
        manifest = f'chapters/ebook/epub/{SHA_A}/' + 'a' * 16 + '/chapter-manifest.json'
        entry.update(root=f'chapters/ebook/epub/{SHA_A}/' + 'a' * 16, manifest=manifest,
                     repo=REPO, path='upgraded.epub')
        self.routes[key]['p'] = manifest
        self.write_source()
        with self.assertRaisesRegex(ValueError, 'profile upgrade requires --profile-proof'):
            self.prepare('epub', profile_upgrade=True, include_ebook_profile_upgrades=True)
        proof = self.root / 'ebook-proof.json'
        self.output = self.root / 'ebook-filtered.json'
        report = self.prepare('epub', profile_upgrade=True, include_ebook_profile_upgrades=True,
                              profile_proof=proof)
        self.assertEqual(report['selected_records'], 1)
        self.assertEqual(json.loads(proof.read_text())['profile_keys'], {key: SHA_A})
        self.assertEqual([r['File'] for r in reader_assets.decode_search_payload(
            json.loads(self.output.read_text()))], ['upgraded'])

    def test_ebook_profile_upgrade_pins_replaced_source_current_digest(self):
        key = self.add('replaced', 'epub', 'changed', profile='epub-chapters-v9-cover-toc')
        self.write_source()
        proof = self.root / 'ebook-proof-current.json'
        self.output = self.root / 'ebook-filtered-current.json'
        report = self.prepare('epub', profile_upgrade=True, include_ebook_profile_upgrades=True,
                              profile_proof=proof)
        self.assertEqual(report['selected_records'], 1)
        written = json.loads(proof.read_text())
        self.assertEqual(written['profile_keys'], {key: SHA_B})
        self.assertEqual(written['previous_profile_keys'], {key: SHA_A})

    def test_cli_writes_report_and_converter_input(self):
        self.add('new')
        self.write_source()
        with patch.object(backlog, 'HubBucketStore', return_value=self.hub), \
                patch.object(backlog, 'HfApi', return_value=self.api), \
                patch.object(backlog, 'HfFileSystem'), patch.object(backlog.httpx, 'Client'), \
                patch('builtins.print') as printed:
            self.assertEqual(subject.main(['--extension', 'docx', '--generation', GENERATION,
                                          '--search-data', str(self.source), '--revisions', str(self.revisions),
                                          '--output', str(self.output)]), 0)
        report = json.loads(printed.call_args.args[0])
        self.assertEqual(report['output'], str(self.output))
        self.assertEqual(report['selected_records'], 1)
        self.assertEqual(report['remote_writes'], 0)


    def test_renamed_source_carries_retired_key_and_lfs_relocation_hint(self):
        old_key = REPO + '\0old.docx'
        old_entry = {'key': old_key, 'repo': REPO, 'source_revision': OLD,
                     'source_sha256': SHA_A, 'source_extension': 'docx',
                     'profile': chapters.OFFICE_PROFILE}
        self.indexes['chapters/ebook/epub/index.json']['files'].append(old_entry)
        new_key = self.add('new', 'docx', 'new')
        self.metadata[(REPO, NEW, 'new.docx')].lfs = {'sha256': SHA_A}
        self.write_source()
        report = self.prepare('docx')
        self.assertEqual(report['selected_records'], 1)
        payload = json.loads(self.output.read_text())
        self.assertIn(old_key, payload['reader_retired_keys'])
        self.assertEqual(payload['reader_relocations'][new_key],
                         {'source': old_key, 'source_sha256': SHA_A})
        self.assertEqual(set(backlog.source_records(payload, self.pins)), {new_key})

    def test_office_index_old_path_is_retired_and_reused_for_renamed_source(self):
        old_key = REPO + '\0old.docx'
        self.indexes['documents/office/docx/index.json'] = {
            'version': 1, 'kind': 'office-document-stream-index',
            'files': [{'key': old_key, 'source_revision': OLD, 'source_sha256': SHA_A,
                       'source_extension': 'docx', 'mode': 'document-stream',
                       'bucket': backlog.READER_BUCKET,
                       'object': 'documents/office/docx/hash/document.html',
                       'manifest': 'documents/office/docx/hash/document-manifest.json'}],
            'failures': []}
        new_key = self.add('new', 'docx', 'new')
        self.metadata[(REPO, NEW, 'new.docx')].lfs = {'sha256': SHA_A}
        self.write_source()
        self.prepare('docx')
        payload = json.loads(self.output.read_text())
        self.assertIn(old_key, payload['reader_retired_keys'])
        self.assertEqual(payload['reader_relocations'][new_key],
                         {'source': old_key, 'source_sha256': SHA_A})


if __name__ == '__main__':
    unittest.main()
