"""Backlog threshold must reflect verified source content, not revision churn."""
import copy
import gzip
import hashlib
import json
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from scripts import reader_format_backlog as subject
from scripts import reader_assets, reader_chapter_profiles, reader_stream_index, search_publication_pointer, search_snapshot

OLD, NEW, SHA_A, SHA_B = 'a' * 40, 'b' * 40, '1' * 64, '2' * 64
REPO = 'VoiceOfML/Test'


def corpus(names):
    return {'v': 2, 'rp': [REPO], 'fd': [[]],
            'rc': [[0, name, ext, 0, 1, 0] for name, ext in names]}


def item(name, ext='epub'):
    path = name + '.' + ext
    return {'key': REPO + '\0' + path, 'repo': REPO, 'path': path,
            'extension': ext, 'revision': NEW, 'bytes': 1}


def row(name, revision=OLD, digest=SHA_A):
    obj = item(name)
    return {'key': obj['key'], 'source_revision': revision, 'source_sha256': digest,
            'source_extension': 'epub', 'bucket': subject.READER_BUCKET,
            'manifest': 'chapters/ebook/epub/' + name + '/chapter-manifest.json'}


def route(entry):
    return {'s': 2, 'm': 'e', 'b': subject.READER_BUCKET, 'p': entry['manifest']}


class Metadata:
    def __init__(self, values): self.values, self.calls = values, []
    def get_paths_info(self, repo, paths, *, repo_type, revision, expand):
        self.calls.append((repo, revision, tuple(paths)))
        return [self.values[(revision, path)] for path in paths if (revision, path) in self.values]


def file(path, *, lfs=None, blob=None):
    return SimpleNamespace(path=path, lfs={'sha256': lfs} if lfs is not None else None, blob_id=blob)


class MediaThresholdBacklogTests(unittest.TestCase):
    def test_large_native_direct_proof_stays_native_direct(self):
        key = REPO + "\0recording.mp3"
        media_item = {"key": key, "repo": REPO, "path": "recording.mp3",
                      "extension": "mp3", "revision": NEW, "bytes": 5 * 1024 * 1024}
        proof = {"key": key, "repo": REPO, "path": "recording.mp3", "extension": "mp3",
                 "mode": "audio", "profile": reader_assets.NATIVE_MEDIA_PROFILE,
                 "proof": "native-browser-media-codec-v1",
                 "source_revision": NEW, "source_sha256": SHA_A,
                 "source_bytes": media_item["bytes"]}
        for size in (media_item["bytes"], 100):
            item = {**media_item, "bytes": size}
            row = subject._classify_route(
                item, None, None, {}, {"a"}, kind="media-stream-index",
                include_ebook_profile_upgrades=False,
                native_direct_keys={key: {**proof, "source_bytes": size}})
            self.assertEqual((row["state"], row["proof"]),
                             ("native_direct", "native-browser-media-codec-v1"))

    def test_new_static_pdf_format_bootstraps_index_only_without_mapped_route(self):
        records = {REPO + "\0a.nh": {
            "key": REPO + "\0a.nh", "repo": REPO, "path": "a.nh",
            "extension": "nh", "revision": NEW, "bytes": 1}}
        checked, checked_extensions = {}, set()
        with patch.object(subject.matrix, "read_json", return_value={}):
            subject._inspect_documents(object(), Mock(), records, {}, checked, checked_extensions)
        self.assertIn("nh", checked_extensions)
        self.assertEqual(checked[REPO + "\0a.nh"]["state"], "not_mapped")
        checked, checked_extensions = {}, set()
        mapped = {REPO + "\0a.nh": {"s": 2, "m": "p", "b": subject.READER_BUCKET, "p": "x"}}
        with patch.object(subject.matrix, "read_json", return_value={}):
            subject._inspect_documents(object(), Mock(), records, mapped, checked, checked_extensions)
        self.assertNotIn("nh", checked_extensions)


    def test_legacy_derived_static_pdf_routes_are_checked_before_migration(self):
        source = {**item('old', 'caj'), 'revision': OLD}
        key = source['key']
        derived = {'version': 1, 'kind': 'pdf-derived-source-index', 'files': [{
            'key': key, 'repo': source['repo'], 'source_path': source['path'],
            'source_extension': 'caj', 'source_revision': OLD, 'source_sha256': SHA_A,
            'bucket': subject.READER_BUCKET,
            'new_path': 'objects/aa/' + SHA_A + '/doc/document.pdf'}]}
        route_value = {'s': 2, 'm': 'p', 'b': subject.READER_BUCKET,
                       'p': derived['files'][0]['new_path']}
        checked, checked_extensions = {}, set()
        with patch.object(subject.matrix, 'read_json', side_effect=lambda fs, bucket, path:
                          derived if (bucket == subject.READER_BUCKET
                                      and path == subject.LEGACY_PDF_MANIFEST) else {}):
            subject._inspect_documents(object(), Mock(), {key: source}, {key: route_value},
                                       checked, checked_extensions)
        self.assertIn('caj', checked_extensions)
        self.assertEqual(checked[key]['state'], 'same_revision')
        report = next(row for row in subject.summarize({key: source}, {key: route_value}, checked,
                                                       threshold=1, checked_extensions=checked_extensions)
                      if row['extension'] == 'caj')
        self.assertTrue(report['all_source_identities_checked'])
        self.assertEqual((report['not_mapped'], report['source_identity_unknown'],
                          report['mapped_content_not_checked']), (0, 0, 0))
        bad = copy.deepcopy(derived)
        bad['files'][0]['new_path'] = '../escape.pdf'
        with patch.object(subject.matrix, 'read_json', side_effect=lambda fs, bucket, path:
                          bad if (bucket == subject.READER_BUCKET
                                  and path == subject.LEGACY_PDF_MANIFEST) else {}):
            with self.assertRaisesRegex(ValueError, 'legacy derived PDF entry metadata'):
                subject._inspect_documents(object(), Mock(), {key: source}, {key: route_value},
                                           {}, set())


class ReaderFormatBacklogTests(unittest.TestCase):
    def test_epub_same_revision_lfs_blob_changed_unknown_and_new(self):
        names = ('same', 'lfs-same', 'lfs-changed', 'git-same', 'git-changed', 'unknown', 'mismatch', 'new')
        records = {item(name)['key']: item(name) for name in names}
        entries = [row(name, NEW if name == 'same' else OLD) for name in names if name != 'new']
        index = {'version': 1, 'kind': 'ebook-chapter-stream-index', 'files': entries, 'failures': []}
        routes = {entry['key']: route(entry) for entry in entries}
        routes[item('mismatch')['key']] = {'s': 2, 'm': 'e', 'p': 'other', 'b': subject.READER_BUCKET}
        values = {
            (NEW, 'lfs-same.epub'): file('lfs-same.epub', lfs=SHA_A, blob='d' * 40),
            (NEW, 'lfs-changed.epub'): file('lfs-changed.epub', lfs=SHA_B, blob='e' * 40),
            (NEW, 'git-same.epub'): file('git-same.epub', blob='1' * 40),
            (OLD, 'git-same.epub'): file('git-same.epub', blob='1' * 40),
            (NEW, 'git-changed.epub'): file('git-changed.epub', blob='2' * 40),
            (OLD, 'git-changed.epub'): file('git-changed.epub', blob='3' * 40),
            (NEW, 'unknown.epub'): file('unknown.epub', blob='4' * 40),
        }
        api = Metadata(values)
        result = subject.classify_epub(records, routes, index, [], api)
        expected = {'same': 'same_revision', 'lfs-same': 'content_unchanged',
                    'lfs-changed': 'content_changed', 'git-same': 'content_unchanged',
                    'git-changed': 'content_changed', 'unknown': 'source_identity_unknown',
                    'mismatch': 'route_or_index_mismatch', 'new': 'not_mapped'}
        self.assertEqual({name: result[item(name)['key']]['state'] for name in names}, expected)
        self.assertEqual(result[item('lfs-changed')['key']]['current_source_sha256'], SHA_B)
        self.assertEqual(result[item('git-changed')['key']]['proof'], 'exact-revision-git-blobs')
        self.assertEqual(result[item('git-changed')['key']]['previous_git_blob'], '3' * 40)
        self.assertFalse(any(path == 'same.epub' for _repo, _rev, paths in api.calls for path in paths))

    def test_unsupported_caj_failure_is_terminal_and_not_backlog(self):
        key = 'repo\0book.caj'
        source = {'key': key, 'repo': 'repo', 'path': 'book.caj', 'extension': 'caj',
                  'revision': NEW, 'bytes': 123}
        index = {'version': 1, 'kind': 'static-pdf-stream-index', 'files': [], 'failures': [
            {'key': key, 'source_revision': NEW, 'extension': 'caj',
             'error': 'ReaderConversionCommandError: conversion command failed: python3: File is pure-text HN; cannot convert to pdf'}]}
        rows = subject.classify_indexed({key: source}, {}, index, [], Metadata({}),
            extensions={'caj'}, kind=index['kind'], route_modes={'p'})
        self.assertEqual(rows[key]['state'], 'unsupported_source')
        self.assertTrue(rows[key]['unsupported_source'])
        self.assertFalse(rows[key]['recorded_failure'])
        report = next(r for r in subject.summarize({key: source}, {}, rows, threshold=1,
                                                   checked_extensions={'caj'})
                      if r['extension'] == 'caj')
        self.assertEqual((report['unsupported_source'], report['recorded_failure_current'],
                          report['definite_backlog'], report['not_mapped']), (1, 0, 0, 0))
        self.assertTrue(report['all_source_identities_checked'])
        for extension, message in (
                ('kdh', 'Command mutool returned non-zero exit status 1'),
                ('kdh', 'ValueError: read length must be non-negative or -1'),
                ('nh', 'conversion command failed: python3: unusual image offset')):
            failed = {**source, 'extension': extension, 'path': f'book.{extension}',
                      'key': f'repo\0book.{extension}'}
            failure = {'key': failed['key'], 'source_revision': NEW, 'extension': extension, 'error': message}
            index = {'version': 1, 'kind': 'static-pdf-stream-index', 'files': [], 'failures': [failure]}
            rows = subject.classify_indexed({failed['key']: failed}, {}, index, [], Metadata({}),
                extensions={extension}, kind=index['kind'], route_modes={'p'})
            self.assertEqual(rows[failed['key']]['state'], 'unsupported_source')
            self.assertFalse(rows[failed['key']]['recorded_failure'])

    def test_unsupported_ebook_container_failure_is_terminal_and_not_backlog(self):
        key = 'repo\0book.epub'
        source = {'key': key, 'repo': 'repo', 'path': 'book.epub', 'extension': 'epub',
                  'revision': NEW, 'bytes': 123}
        failure = {'key': key, 'source_revision': NEW, 'source_extension': 'epub',
                   'error': "KeyError: 'META-INF/container.xml'"}
        index = {'version': 1, 'kind': 'ebook-chapter-stream-index', 'files': [], 'failures': [failure]}
        rows = subject.classify_indexed({key: source}, {}, index, [], Metadata({}),
            extensions={'epub'}, kind=index['kind'], route_modes={'e'})
        self.assertEqual(rows[key]['state'], 'unsupported_source')
        self.assertTrue(rows[key]['unsupported_source'])
        self.assertFalse(rows[key]['recorded_failure'])
        self.assertFalse(subject.reader_assets.unsupported_ebook_failure(
            {**failure, 'error': 'ValueError: unexpected converter bug'}))
        report = next(r for r in subject.summarize({key: source}, {}, rows, threshold=1,
                                                   checked_extensions={'epub'})
                      if r['extension'] == 'epub')
        self.assertEqual((report['unsupported_source'], report['recorded_failure_current'],
                          report['definite_backlog'], report['not_mapped']), (1, 0, 0, 0))
        self.assertTrue(report['all_source_identities_checked'])

    def test_missing_route_with_canonical_source_is_an_inconsistency_not_first_conversion(self):
        source = item('book', 'chm')
        key = source['key']
        for revision in (NEW, OLD, None, 'malformed'):
            for profile in (reader_chapter_profiles.CHM_PROFILE, 'chm-epub-chapters-v9-source-text', None):
                with self.subTest(revision=revision, profile=profile):
                    entry = {'key': key, 'source_revision': revision, 'profile': profile,
                             'source_extension': 'chm', 'source_sha256': SHA_A,
                             'bucket': subject.READER_BUCKET, 'manifest': 'shared/chapter-manifest.json'}
                    index = {'version': 1, 'kind': 'ebook-chapter-stream-index', 'files': [entry], 'failures': []}
                    api = Metadata({})
                    rows = subject.classify_indexed({key: source}, {}, index, [], api,
                        extensions={'chm'}, kind=index['kind'], route_modes={'e'})
                    self.assertEqual(rows[key]['state'], 'route_or_index_mismatch')
                    self.assertNotIn('proof', rows[key])
                    self.assertEqual(api.calls, [])
                    report = next(r for r in subject.summarize(
                        {key: source}, {}, rows, threshold=1, checked_extensions={'chm'}) if r['extension'] == 'chm')
                    self.assertEqual((report['not_mapped'], report['source_identity_unknown'],
                                      report['definite_backlog']), (0, 1, 0))
                    self.assertFalse(report['all_source_identities_checked'])
                    self.assertFalse(report['threshold_exceeded'])
                    self.assertFalse(report['trigger_ready'])

    def test_missing_route_preserves_pending_and_failure_observations(self):
        sources = {name: item(name) for name in ('orphan', 'pending', 'failed', 'stale-failure', 'foreign-failure')}
        entries = [row('orphan', NEW)]
        index = {'version': 1, 'kind': 'ebook-chapter-stream-index', 'files': entries,
                 'failures': [{'key': sources['orphan']['key'], 'source_revision': NEW},
                              {'key': sources['stale-failure']['key'], 'source_revision': OLD}]}
        parts = {}
        def shard(number):
            return parts.setdefault(number, {'version': 1, 'kind': index['kind'], 'files': [], 'failures': []})
        def owner(name):
            return reader_stream_index.shard_for(sources[name]['key'], 8)
        shard(owner('orphan'))['files'].append({**entries[0], 'manifest': 'new', 'checkpointed_at': '2026-01-01'})
        shard(owner('pending'))['files'].append(row('pending', NEW))
        shard(owner('failed'))['failures'].append({'key': sources['failed']['key'], 'source_revision': NEW})
        shard((owner('foreign-failure') + 1) % 8)['failures'].append(
            {'key': sources['foreign-failure']['key'], 'source_revision': NEW})
        records = {source['key']: source for source in sources.values()}
        rows = subject.classify_epub(records, {}, index, sorted(parts.items()), Metadata({}))
        orphan = rows[sources['orphan']['key']]
        self.assertEqual(orphan['state'], 'route_or_index_mismatch')
        self.assertTrue(orphan['pending_shard_checkpoint'])
        self.assertTrue(orphan['recorded_failure'])
        pending = rows[sources['pending']['key']]
        self.assertEqual(pending['state'], 'not_mapped')
        self.assertTrue(pending['pending_shard_checkpoint'])
        self.assertTrue(rows[sources['failed']['key']]['recorded_failure'])
        self.assertFalse(rows[sources['stale-failure']['key']]['recorded_failure'])
        self.assertFalse(rows[sources['foreign-failure']['key']]['recorded_failure'])
        report = next(r for r in subject.summarize(records, {}, rows, threshold=1) if r['extension'] == 'epub')
        self.assertEqual((report['not_mapped'], report['source_identity_unknown'],
                          report['pending_shard_checkpoint'], report['recorded_failure_current']), (4, 1, 2, 2))
        self.assertFalse(report['all_source_identities_checked'])
        self.assertFalse(report['trigger_ready'])

    def test_same_source_legacy_ebook_profiles_enter_opt_in_rebuild_backlog(self):
        for extension, (target, predecessors) in reader_chapter_profiles.EBOOK_REBUILDS.items():
            for prior in (*predecessors, target, 'future-profile'):
                with self.subTest(extension=extension, prior=prior):
                    source = item('book', extension)
                    key = source['key']
                    entry = dict(key=key, repo=source['repo'], path=source['path'], source_revision=NEW,
                                 source_sha256=SHA_A, profile=prior, source_extension=extension,
                                 bucket=subject.READER_BUCKET,
                                 manifest=f'chapters/ebook/{extension}/{SHA_A}/'+ 'd'*16+'/chapter-manifest.json')
                    index = dict(version=1, kind='ebook-chapter-stream-index', files=[entry], failures=[])
                    def classify(enabled):
                        return subject.classify_indexed({key: source}, {key: route(entry)}, index, [], Metadata({}),
                            extensions={extension}, kind=index['kind'], route_modes={'e'},
                            include_ebook_profile_upgrades=enabled)[key]
                    self.assertEqual(classify(False)['state'], 'same_revision')
                    res = classify(True)
                    if prior in predecessors:
                        self.assertEqual(res['state'], 'profile_outdated')
                        self.assertEqual(res['target_profile'], target)
                        index['failures'] = [dict(key=key, source_revision=NEW, source_sha256=SHA_A, profile=target)]
                        self.assertTrue(classify(True)['profile_upgrade_deferred'])
                        self.assertFalse(classify(True)['recorded_failure'])
                        index['failures'] = [dict(key=key, source_revision=NEW, profile='unrelated')]
                        self.assertTrue(classify(True)['recorded_failure'])
                    else:
                        self.assertEqual(res['state'], 'same_revision')

    def test_changed_legacy_ebook_source_is_profile_upgrade_with_current_digest(self):
        source = item('mobi-book', 'mobi'); key = source['key']
        entry = dict(key=key, repo=source['repo'], path=source['path'], source_revision=OLD,
                     source_sha256=SHA_A, source_extension='mobi', profile='epub-chapters-v9-cover-toc',
                     bucket=subject.READER_BUCKET,
                     manifest=f'chapters/ebook/mobi/{SHA_A}/' + 'd' * 16 + '/chapter-manifest.json')
        index = {'version': 1, 'kind': 'ebook-chapter-stream-index', 'files': [entry], 'failures': []}
        routes = {key: {'s': 2, 'm': 'e', 'b': subject.READER_BUCKET, 'p': entry['manifest']}}
        api = Metadata({(NEW, source['path']): file(source['path'], lfs=SHA_B)})
        def classify(enabled=True):
            return subject.classify_indexed({key: source}, routes, index, [], api,
                extensions={'mobi'}, kind=index['kind'], route_modes={'e'},
                include_ebook_profile_upgrades=enabled)[key]
        self.assertEqual(classify(False)['state'], 'content_changed')
        row = classify(True)
        self.assertEqual(row['state'], 'profile_outdated')
        self.assertEqual(row['target_profile'], 'kindle-chapters-v10-native-navigation')
        self.assertEqual((row['previous_source_sha256'], row['current_source_sha256']), (SHA_A, SHA_B))
        report = next(r for r in subject.summarize({key: source}, routes, {key: row}, threshold=1,
                                                   checked_extensions={'mobi'}) if r['extension'] == 'mobi')
        self.assertEqual((report['source_content_changed'], report['profile_outdated'],
                          report['definite_backlog']), (0, 1, 1))
        index['failures'] = [dict(key=key, source_revision=OLD, source_sha256=SHA_A,
                                  profile='kindle-chapters-v10-native-navigation')]
        self.assertEqual(classify(True)['state'], 'profile_outdated')
        self.assertFalse(classify(True).get('profile_upgrade_deferred'))
        index['failures'] = [dict(key=key, source_revision=NEW, source_sha256=SHA_B,
                                  profile='kindle-chapters-v10-native-navigation')]
        deferred = classify(True)
        self.assertEqual(deferred['state'], 'content_changed')
        self.assertTrue(deferred['profile_upgrade_deferred'])

    def test_switching_lfs_to_git_does_not_infer_content_change(self):
        records = {item('book')['key']: item('book')}; entry = row('book')
        index = {'version': 1, 'kind': 'ebook-chapter-stream-index', 'files': [entry], 'failures': []}
        metadata = {(NEW, 'book.epub'): file('book.epub', blob='b' * 40),
                    (OLD, 'book.epub'): file('book.epub', lfs=SHA_A, blob='a' * 40)}
        result = subject.classify_epub(records, {entry['key']: route(entry)}, index, [], Metadata(metadata))
        self.assertEqual(result[entry['key']]['state'], 'source_identity_unknown')

    def test_web_content_comparison_is_not_a_claim_about_relative_resources(self):
        source = item('page', 'html');key = source['key']
        entry = {'key': key, 'source_revision': OLD, 'source_sha256': SHA_A, 'bucket': subject.READER_BUCKET,
                 'object': 'documents/web/html/hash/document.html',
                 'manifest': 'documents/web/html/hash/document-manifest.json'}
        route = {'s': 2, 'm': 'h', 'b': subject.READER_BUCKET, 'p': entry['object']}
        canonical = {'version': 1, 'kind': 'web-document-stream-index', 'files': [entry], 'failures': []}
        api = Metadata({(NEW, 'page.html'): file('page.html', lfs=SHA_B)})
        rows = subject.classify_indexed({key: source}, {key: route}, canonical, [], api,
                                        extensions={'html'}, kind='web-document-stream-index', route_modes={'h'})
        self.assertEqual(rows[key]['state'], 'content_changed')
        report = {row['extension']: row for row in subject.summarize(
            {key: source}, {key: route}, rows, threshold=0, checked_extensions={'html'})}['html']
        self.assertEqual(report['source_content_changed'], 1)
        self.assertTrue(report['threshold_exceeded'])
        self.assertFalse(report['trigger_ready'])
        self.assertFalse(report['conversion_dependencies_checked'])

    def test_browser_native_images_are_direct_not_conversion_backlog(self):
        small = item('small', 'jpg'); small['bytes'] = 1024 * 1024
        large = item('large', 'jpg'); large['bytes'] = 1024 * 1024 + 1
        tiff = item('scan', 'tif'); tiff['bytes'] = 100
        records = {value['key']: value for value in (small, large, tiff)}
        index = {'version': 1, 'kind': 'image-stream-index', 'files': [], 'failures': []}
        rows = subject.classify_indexed(records, {}, index, [], Metadata({}), extensions={'jpg', 'tif'},
                                        kind=index['kind'], route_modes={'i', 'f'},
                                        merge=lambda before, *args: before)
        self.assertEqual(rows[small['key']]['state'], 'native_direct')
        self.assertEqual(rows[large['key']]['state'], 'native_direct')
        self.assertEqual(rows[tiff['key']]['state'], 'not_mapped')
        report = {row['extension']: row for row in subject.summarize(
            records, {}, rows, threshold=1, checked_extensions={'jpg', 'tif'})}
        self.assertEqual((report['jpg']['native_direct'], report['jpg']['not_mapped'],
                          report['jpg']['definite_backlog']), (2, 0, 0))
        self.assertEqual((report['tif']['native_direct'], report['tif']['not_mapped']), (0, 1))

    def test_image_content_uses_image_path_and_preserves_canonical_merge_rules(self):
        source = item('scan', 'jpg');key = source['key']
        entry = {'key': key, 'source_revision': OLD, 'source_sha256': SHA_A, 'bucket': subject.READER_BUCKET,
                 'mode': 'image', 'path': 'pages/image/jpg/hash/document.webp'}
        route = {'s': 2, 'm': 'i', 'b': subject.READER_BUCKET, 'p': entry['path']}
        canonical = {'version': 1, 'kind': 'image-stream-index', 'files': [entry]}
        api = Metadata({(NEW, 'scan.jpg'): file('scan.jpg', lfs=SHA_B)})
        def image_merge(before, parts, _kind, _extensions, count):
            return subject.finalize_image_index.merge(before, parts, count)
        rows = subject.classify_indexed({key: source}, {key: route}, canonical, [], api,
                                        extensions={'jpg'}, kind='image-stream-index', route_modes={'i', 'f'},
                                        merge=image_merge)
        self.assertEqual(rows[key]['state'], 'native_direct')
        self.assertTrue(rows[key]['stale_conversion_route'])
        report = {row['extension']: row for row in subject.summarize(
            {key: source}, {key: route}, rows, threshold=0, checked_extensions={'jpg'})}['jpg']
        self.assertEqual(report['native_direct'], 1)
        self.assertEqual(report['source_content_changed'], 0)
        self.assertTrue(report['all_source_identities_checked'])
        foreign = {'version': 1, 'kind': 'image-stream-index', 'files': [{**entry, 'key': 'other'}]}
        bad_shard = (reader_stream_index.shard_for('other', 8) + 1) % 8
        with self.assertRaisesRegex(ValueError, 'duplicate or foreign'):
            subject.classify_indexed({key: source}, {key: route}, canonical, [(bad_shard, foreign)], api,
                                     extensions={'jpg'}, kind='image-stream-index', route_modes={'i', 'f'},
                                     merge=image_merge)

    def test_media_changed_bytes_with_native_profile_still_need_probe(self):
        source = item('audio', 'mp3');key = source['key']
        entry = {'key': key, 'source_revision': OLD, 'source_sha256': SHA_A, 'bucket': subject.READER_BUCKET,
                 'object': 'media/audio/mp3/hash/audio.mp3', 'profile': 'native-media-cdn-v1'}
        route = {'s': 2, 'm': 'a', 'b': subject.READER_BUCKET, 'p': entry['object']}
        canonical = {'version': 1, 'kind': 'media-stream-index', 'files': [entry], 'failures': []}
        rows = subject.classify_indexed({key: source}, {key: route}, canonical, [],
                                       Metadata({(NEW, 'audio.mp3'): file('audio.mp3', lfs=SHA_B)}),
                                       extensions={'mp3'}, kind='media-stream-index', route_modes={'a', 'v', 'f'})
        self.assertEqual(rows[key]['state'], 'content_changed')
        self.assertNotIn('stale_conversion_route', rows[key])
        report = {r['extension']: r for r in subject.summarize(
            {key: source}, {key: route}, rows, threshold=0, checked_extensions={'mp3'})}['mp3']
        self.assertEqual((report['native_direct'], report['source_content_changed']), (0, 1))
        self.assertTrue(report['all_source_identities_checked'])
        self.assertTrue(report['threshold_exceeded'])

    def test_media_direct_requires_revision_matched_codec_proof(self):
        source = item('audio', 'mp3'); key = source['key']
        proof = {'key': key, 'repo': source['repo'], 'path': source['path'], 'extension': 'mp3',
                 'mode': 'audio', 'profile': subject.reader_assets.NATIVE_MEDIA_PROFILE,
                 'proof': 'native-browser-media-codec-v1', 'source_revision': OLD,
                 'source_sha256': SHA_A, 'source_bytes': 1}
        canonical = {'version': 1, 'kind': 'media-stream-index', 'files': [], 'failures': [],
                     'native_direct': [proof]}
        proven = subject.classify_indexed({key: source}, {}, canonical, [],
                                          Metadata({(NEW, 'audio.mp3'): file('audio.mp3', lfs=SHA_A)}),
                                          extensions={'mp3'}, kind='media-stream-index',
                                          route_modes={'a', 'v', 'f'},
                                          native_direct_keys={key: proof})
        self.assertEqual(proven[key]['state'], 'native_direct')
        self.assertEqual(proven[key]['proof'], 'native-browser-media-codec-v1')
        changed = subject.classify_indexed({key: source}, {}, canonical, [],
                                           Metadata({(NEW, 'audio.mp3'): file('audio.mp3', lfs=SHA_B)}),
                                           extensions={'mp3'}, kind='media-stream-index',
                                           route_modes={'a', 'v', 'f'},
                                           native_direct_keys={key: proof})
        self.assertEqual(changed[key]['state'], 'content_changed')
        unproven = subject.classify_indexed({key: source}, {}, canonical, [],
                                            Metadata({}), extensions={'mp3'},
                                            kind='media-stream-index', route_modes={'a', 'v', 'f'})
        self.assertEqual(unproven[key]['state'], 'not_mapped')

    def test_media_changed_bytes_keep_codec_converted_routes_in_backlog(self):
        source = item('video', 'mp4'); key = source['key']
        entry = {'key': key, 'source_revision': OLD, 'source_sha256': SHA_A,
                 'bucket': subject.READER_BUCKET,
                 'object': 'media/video/mp4/hash/video.mp4',
                 'profile': 'ffmpeg-video-mp4-h264-aac-v1'}
        route = {'s': 2, 'm': 'v', 'b': subject.READER_BUCKET, 'p': entry['object']}
        canonical = {'version': 1, 'kind': 'media-stream-index', 'files': [entry], 'failures': []}
        rows = subject.classify_indexed({key: source}, {key: route}, canonical, [],
                                       Metadata({(NEW, 'video.mp4'): file('video.mp4', lfs=SHA_B)}),
                                       extensions={'mp4'}, kind='media-stream-index', route_modes={'a', 'v', 'f'})
        self.assertEqual(rows[key]['state'], 'content_changed')
        self.assertNotIn('stale_conversion_route', rows[key])
        report = {r['extension']: r for r in subject.summarize(
            {key: source}, {key: route}, rows, threshold=0, checked_extensions={'mp4'})}['mp4']
        self.assertEqual((report['native_direct'], report['source_content_changed']), (0, 1))
        self.assertTrue(report['threshold_exceeded'])

    def test_office_and_non_epub_books_compare_content_against_their_own_route(self):
        for extension in ('docx', 'mobi', 'chm'):
            with self.subTest(extension=extension):
                source = item('updated', extension);key = source['key']
                entry = {'key': key, 'source_revision': OLD, 'source_sha256': SHA_A,
                         'source_extension': extension, 'bucket': subject.READER_BUCKET,
                         'manifest': 'chapters/ebook/' + extension + '/hash/chapter-manifest.json'}
                route = {'s': 2, 'm': 'e', 'b': subject.READER_BUCKET, 'p': entry['manifest']}
                canonical = {'version': 1, 'kind': 'ebook-chapter-stream-index', 'files': [entry], 'failures': []}
                rows = subject.classify_indexed({key: source}, {key: route}, canonical, [],
                    Metadata({(NEW, 'updated.' + extension): file('updated.' + extension, lfs=SHA_B)}),
                    extensions={extension}, kind='ebook-chapter-stream-index', route_modes={'e'})
                self.assertEqual(rows[key]['state'], 'content_changed')
                result = {r['extension']: r for r in subject.summarize(
                    {key: source}, {key: route}, rows, threshold=0, checked_extensions={extension})}[extension]
                self.assertTrue(result['threshold_exceeded'])
                self.assertEqual(result['source_content_changed'], 1)
                self.assertFalse(result['trigger_ready'])

    def test_text_source_change_counts_separately_from_markdown_dependencies(self):
        source = item('note', 'md');key = source['key']
        entry = {'key': key, 'source_revision': OLD, 'source_sha256': SHA_A,
                 'bucket': subject.READER_BUCKET, 'object': 'documents/text/md/hash/document.md'}
        route = {'s': 2, 'm': 'k', 'b': subject.READER_BUCKET, 'p': entry['object']}
        index = {'version': 1, 'kind': 'text-stream-index', 'files': [entry], 'failures': []}
        rows = subject.classify_indexed({key: source}, {key: route}, index, [],
            Metadata({(NEW, 'note.md'): file('note.md', lfs=SHA_B)}), extensions={'md'},
            kind='text-stream-index', route_modes={'t', 'k'})
        result = {r['extension']: r for r in subject.summarize(
            {key: source}, {key: route}, rows, threshold=0, checked_extensions={'md'})}['md']
        self.assertEqual(result['source_content_changed'], 1)
        self.assertFalse(result['conversion_dependencies_checked'])
        self.assertEqual(result['workflow'], 'reader-text-stream.yml')
        self.assertFalse(result['trigger_ready'])

    def test_malformed_lfs_or_wrong_response_never_becomes_content_proof(self):
        records = {item('book')['key']: item('book')}; entry = row('book')
        index = {'version': 1, 'kind': 'ebook-chapter-stream-index', 'files': [entry], 'failures': []}
        malformed = {(NEW, 'book.epub'): file('book.epub', lfs='bad', blob='a' * 40)}
        with self.assertRaisesRegex(ValueError, 'malformed source LFS'):
            subject.classify_epub(records, {entry['key']: route(entry)}, index, [], Metadata(malformed))
        api = Mock(); api.get_paths_info.return_value = [file('foreign.epub', lfs=SHA_A)]
        with self.assertRaisesRegex(ValueError, 'foreign'):
            subject.classify_epub(records, {entry['key']: route(entry)}, index, [], api)

    def test_shard_change_and_current_failure_are_visible_but_never_published(self):
        source = item('book'); entry = row('book', NEW)
        number = reader_stream_index.shard_for(source['key'], 8)
        later = {**entry, 'checkpointed_at': '2026-01-01T00:00:00Z', 'manifest': 'other'}
        index = {'version': 1, 'kind': 'ebook-chapter-stream-index', 'files': [entry], 'failures': []}
        shard = {'version': 1, 'kind': 'ebook-chapter-stream-index', 'files': [later],
                 'failures': [{'key': source['key'], 'source_revision': NEW}]}
        result = subject.classify_epub({source['key']: source}, {source['key']: route(entry)}, index,
                                       [(number, shard)], Metadata({}))
        self.assertTrue(result[source['key']]['pending_shard_checkpoint'])
        self.assertTrue(result[source['key']]['recorded_failure'])
        self.assertEqual(index['files'], [entry])
        with self.assertRaisesRegex(ValueError, 'duplicate Reader shard'):
            subject.classify_epub({source['key']: source}, {source['key']: route(entry)}, index,
                                  [(number, shard), (number, shard)], Metadata({}))

    def test_default_threshold_9_10_11_for_each_format(self):
        for extension in subject.EXTENSIONS:
            for count in (9, 10, 11):
                with self.subTest(extension=extension, count=count):
                    records = {item(str(n), extension)['key']: item(str(n), extension) for n in range(count)}
                    rows = {key: {'state': 'not_mapped'} for key in records}
                    rows[item('0', extension)['key']] = {'state': 'content_changed'}
                    report = {r['extension']: r for r in subject.summarize(
                        records, {}, rows, checked_extensions={extension})}[extension]
                    self.assertEqual(report['definite_backlog'], count)
                    self.assertEqual(report['not_mapped'], count - 1)
                    self.assertEqual(report['source_content_changed'], 1)
                    self.assertEqual(report['threshold_exceeded'], count >= 10)
                    self.assertTrue(report['all_source_identities_checked'])
                    self.assertFalse(report['trigger_ready'])

    def test_custom_threshold_remains_inclusive(self):
        source = item('book'); records = {source['key']: source}
        rows = {source['key']: {'state': 'not_mapped'}}
        for threshold, expected in ((0, True), (1, True), (2, False)):
            with self.subTest(threshold=threshold):
                report = {r['extension']: r for r in subject.summarize(
                    records, {}, rows, threshold=threshold)}['epub']
                self.assertEqual(report['threshold_exceeded'], expected)
        for threshold in (-1, True, 1.5):
            with self.subTest(threshold=threshold), self.assertRaises(ValueError):
                subject.summarize(records, {}, rows, threshold=threshold)

    def test_old_mapped_routes_without_checked_index_are_not_claimed_current(self):
        for extension in subject.EXTENSIONS:
            with self.subTest(extension=extension):
                source = item('mapped', extension)
                report = {r['extension']: r for r in subject.summarize(
                    {source['key']: source}, {source['key']: {'s': 2}}, {},
                    checked_extensions=set())}[extension]
                self.assertEqual(report['mapped_content_not_checked'], 1)
                self.assertEqual(report['source_content_unchanged'], 0)
                self.assertEqual(report['definite_backlog'], 0)
                self.assertFalse(report['all_source_identities_checked'])
                self.assertFalse(report['trigger_ready'])

    def test_unknown_checkpoint_and_failure_do_not_hide_at_threshold(self):
        records = {item(str(n))['key']: item(str(n)) for n in range(11)}
        rows = {key: {'state': 'not_mapped'} for key in records}
        for extra in ({'state': 'source_identity_unknown'}, {'state': 'route_or_index_mismatch'},
                      {'state': 'same_revision', 'pending_shard_checkpoint': True},
                      {'state': 'same_revision', 'recorded_failure': True}):
            with self.subTest(extra=extra):
                rows[item('10')['key']] = extra
                report = {r['extension']: r for r in subject.summarize(records, {}, rows)}['epub']
                self.assertEqual(report['definite_backlog'], 10)
                self.assertTrue(report['threshold_exceeded'])
                self.assertFalse(report['all_source_identities_checked'])
                self.assertFalse(report['trigger_ready'])

    def test_unchanged_html_and_markdown_do_not_prove_dependencies_complete(self):
        for extension in ('html', 'htm', 'mht', 'mhtml', 'md', 'markdown'):
            with self.subTest(extension=extension):
                source = item('page', extension)
                report = {r['extension']: r for r in subject.summarize(
                    {source['key']: source}, {}, {source['key']: {'state': 'same_revision'}},
                    checked_extensions={extension})}[extension]
                self.assertEqual(report['source_content_unchanged'], 1)
                self.assertEqual(report['definite_backlog'], 0)
                self.assertTrue(report['all_source_identities_checked'])
                self.assertFalse(report['conversion_dependencies_checked'])
                self.assertFalse(report['trigger_ready'])

    def test_source_payload_rejects_missing_revision_and_duplicate_key(self):
        source = corpus([('a', 'epub')])
        with self.assertRaises(ValueError): subject.source_records(source, {})
        duplicate = corpus([('a', 'epub'), ('a', 'epub')])
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            subject.source_records(duplicate, {REPO: NEW})

    def test_capture_checks_corpus_and_pointer_identity_without_mutations(self):
        raw_corpus = json.dumps(corpus([('a', 'epub')]), separators=(',', ':')).encode()
        compressed = gzip.compress(raw_corpus, mtime=0)
        digest = hashlib.sha256(compressed).hexdigest()
        member = {'sha256': digest, 'bytes': len(compressed), 'object': f'objects/sha256/{digest[:2]}/{digest}'}
        manifest = {'version': 1, 'kind': 'search-snapshot-local', 'record_count': 1,
                    'source_revisions': {REPO: NEW}, 'files': {'pages': {'search_data.json.gz':
                        {'sha256': digest, 'bytes': len(compressed)}}}}
        generation = hashlib.sha256(search_snapshot.canonical(manifest)).hexdigest()
        manifest.update(generation=generation, object_layout='objects/sha256/<first-two>/<sha256>',
                        objects={'pages': {'search_data.json.gz': member}}, remote_writes='none', publication_ready=False)
        pointer = search_publication_pointer.make_pointer(generation, None, '1' * 32)
        class Store:
            def __init__(self): self.reads = 0
            def read_bytes(self, bucket, path):
                if path == subject.CURRENT:
                    self.reads += 1; return pointer
                if path.endswith('/manifest.json'): return search_snapshot.canonical(manifest)
                return compressed
        store = Store()
        got = subject.capture_search(store, observe=lambda *_a, **_k: {'both': True})
        self.assertEqual(got[2], corpus([('a', 'epub')]))
        self.assertEqual(store.reads, 2)
        with patch.object(subject.search_generation, '_validate_corpus', side_effect=ValueError('bad corpus')):
            with self.assertRaisesRegex(ValueError, 'bad corpus'):
                subject.capture_search(store, observe=lambda *_a, **_k: {})

    def test_capture_generation_is_pointer_independent_and_current_revisions_use_pointer(self):
        def fixture(revision, name):
            raw = json.dumps(corpus([(name, 'epub')]), separators=(',', ':')).encode()
            compressed = gzip.compress(raw, mtime=0)
            digest = hashlib.sha256(compressed).hexdigest()
            member = {'sha256': digest, 'bytes': len(compressed),
                      'object': f'objects/sha256/{digest[:2]}/{digest}'}
            manifest = {'version': 1, 'kind': 'search-snapshot-local', 'record_count': 1,
                        'source_revisions': {REPO: revision},
                        'files': {'pages': {'search_data.json.gz': {'sha256': digest, 'bytes': len(compressed)}}}}
            generation = hashlib.sha256(search_snapshot.canonical(manifest)).hexdigest()
            manifest.update(generation=generation, object_layout='objects/sha256/<first-two>/<sha256>',
                            objects={'pages': {'search_data.json.gz': member}},
                            remote_writes='none', publication_ready=False)
            return generation, search_snapshot.canonical(manifest), compressed
        old_gen, old_manifest, old_compressed = fixture(OLD, 'old')
        new_gen, new_manifest, new_compressed = fixture(NEW, 'new')
        current = search_publication_pointer.make_pointer(new_gen, None, '1' * 32)
        objects = {f'generations/{old_gen}/manifest.json': old_manifest,
                   f'generations/{new_gen}/manifest.json': new_manifest,
                   f'objects/sha256/{hashlib.sha256(old_compressed).hexdigest()[:2]}/'
                   f'{hashlib.sha256(old_compressed).hexdigest()}': old_compressed}
        class Store:
            def read_bytes(self, bucket, path):
                return current if path == subject.CURRENT else objects[path]
        store = Store()
        manifest_raw, decoded, revisions = subject.capture_generation(store, old_gen)
        self.assertEqual(manifest_raw, old_manifest)
        self.assertEqual(decoded, corpus([('old', 'epub')]))
        self.assertEqual(revisions, {REPO: OLD})
        self.assertEqual(subject.current_source_revisions(store), {REPO: NEW})

    def test_monitor_is_read_only_and_never_dispatches_or_deletes(self):
        import yaml
        path = Path(__file__).resolve().parents[1] / '.github/workflows/reader-backlog-monitor.yml'
        flow = yaml.load(path.read_text(encoding='utf8'), Loader=yaml.BaseLoader)
        self.assertEqual(set(flow['on']), {'schedule', 'workflow_dispatch'})
        self.assertEqual(flow['permissions'], {'contents': 'read'})
        commands = '\n'.join(step.get('run', '') for step in flow['jobs']['inspect']['steps'])
        self.assertRegex(commands, r'scripts/reader_format_backlog\.py --threshold 10(?:\s|$)')
        for forbidden in ('--apply', 'workflow run', 'git push', 'delete', 'OCR'):
            self.assertNotIn(forbidden, commands)
        self.assertEqual(flow['concurrency']['queue'], 'max')

    def test_epub_scope_reads_only_epub_checkpoints_not_other_formats(self):
        from unittest.mock import call
        pointer = search_publication_pointer.make_pointer('1'*64, None, '2'*32)
        records = corpus([('a', 'epub'), ('b', 'jpg')])
        reader_pointer = {'generation': '3'*64}
        catalog = {'base_sidecar': {'sha256': '4'*64}}
        index = {'version': 1, 'kind': 'ebook-chapter-stream-index', 'files': [], 'failures': []}
        mock_hub = Mock()
        mock_hub.read_bytes.side_effect = lambda bucket, path: pointer if path == subject.CURRENT else b'manifest'
        api = Mock();api.repo_info.return_value = SimpleNamespace(sha=NEW)
        fs = Mock()
        paths = []
        def read_index(_fs, _bucket, path):
            paths.append(path)
            return index if path.endswith('/index.json') else {}
        epub_row = {item('a')['key']: {'key': item('a')['key'], 'state': 'not_mapped'}}
        with patch.object(subject, 'capture_search', return_value=(pointer, b'manifest', records, {REPO: NEW}, {})),                 patch.object(subject.publication, 'current', return_value=(reader_pointer, catalog)),                 patch.object(subject.publication, 'pinned_base', return_value={'f': {}}),                 patch.object(subject.publication, 'project_sidecar', return_value={'f': {}}),                 patch.object(subject.publication, 'observe_consumer', return_value={'generation': '3'*64, 'projection_verified': True}),                 patch.object(subject.matrix, 'read_json', side_effect=read_index),                 patch.object(subject, 'classify_epub', return_value=epub_row):
            summary, details = subject.inspect(hub=mock_hub, api=api, fs=fs, client=Mock(), scope='epub')
        self.assertEqual(len(details['rows']), 1)
        self.assertEqual(summary['threshold'], 10)
        self.assertIn('EPUB only', summary['scope'])
        self.assertTrue(paths)
        self.assertTrue(all(path.startswith('chapters/ebook/epub/index') for path in paths))
        self.assertEqual(api.repo_info.call_count, 2)
        with self.assertRaisesRegex(ValueError, 'invalid Reader backlog inspection scope'):
            subject.inspect(hub=mock_hub, api=api, fs=fs, client=Mock(), scope='bogus')

    def test_web_scope_preserves_web_counts_without_reading_other_indexes(self):
        pointer = search_publication_pointer.make_pointer('1'*64, None, '2'*32)
        payload = corpus([('a', 'html'), ('b', 'epub'), ('c', 'jpg')])
        reader = {'generation': '3'*64}
        web_path = 'documents/web/html/index.json'
        paths = []
        reads = 0
        changed = False
        hub = Mock()
        hub.read_bytes.side_effect = lambda bucket, path: pointer if path == subject.CURRENT else b'manifest'
        api = Mock(); api.repo_info.return_value = SimpleNamespace(sha=NEW)

        def read_index(_fs, _bucket, path):
            nonlocal reads
            paths.append(path)
            if path == web_path:
                reads += 1
                return {'version': 1, 'kind': subject.WEB_INDEX_KIND, 'files': [], 'failures': []}
            if path == 'documents/web/htm/index.json' and changed and reads > 1:
                return {'new': 'appeared'}
            return {'files': [{'key': 'historical'}]} if path == 'pages/image/index-v2.json' else {}

        def classify(*args, extensions, **kwargs):
            if extensions == {'html'}:
                return {item('a', 'html')['key']: {'state': 'profile_outdated'}}
            return {item('c', 'jpg')['key']: {'state': 'not_mapped'}} if 'jpg' in extensions else {}

        with patch.object(subject, 'capture_search', return_value=(pointer, b'manifest', payload, {REPO: NEW}, {})), \
                patch.object(subject.publication, 'current', return_value=(reader, {'base_sidecar': True})), \
                patch.object(subject.publication, 'pinned_base'), \
                patch.object(subject.publication, 'project_sidecar', return_value={'f': {}}), \
                patch.object(subject.publication, 'observe_consumer', return_value={'generation': reader['generation'], 'projection_verified': True}) as observed, \
                patch.object(subject.matrix, 'read_json', side_effect=read_index), \
                patch.object(subject, 'classify_epub', return_value={item('b')['key']: {'key': item('b')['key'], 'state': 'not_mapped'}}), \
                patch.object(subject, 'classify_indexed', side_effect=classify):
            summary, details = subject.inspect(hub=hub, api=api, fs=Mock(), client=Mock(), scope='web',
                                               include_web_profile_upgrades=True)
            self.assertEqual(len(paths), 8)
            self.assertTrue(all(path.startswith('documents/web/') for path in paths))
            self.assertEqual(api.repo_info.call_count, 2)
            self.assertEqual(observed.call_count, 4)
            self.assertEqual(details['rows'], [])
            formats = {row['extension']: row for row in summary['formats']}
            self.assertEqual(formats['html']['profile_outdated'], 1)
            self.assertFalse(formats['epub']['all_source_identities_checked'])
            all_summary, _ = subject.inspect(hub=hub, api=api, fs=Mock(), client=Mock(), scope='all',
                                             include_web_profile_upgrades=True)
            self.assertEqual([row for row in all_summary['formats'] if row['family'] == 'web'],
                             [row for row in summary['formats'] if row['family'] == 'web'])
            changed = True
            reads = 0
            with self.assertRaisesRegex(ValueError, 'Web source index changed'):
                subject.inspect(hub=hub, api=api, fs=Mock(), client=Mock(), scope='web')

    def test_all_scope_missing_indexes_leave_mapped_sources_unverified(self):
        pointer = search_publication_pointer.make_pointer('1'*64, None, '2'*32)
        extensions = ('mobi', 'mp3', 'xlsx', 'pptx', 'txt', 'html', 'mhtml')
        payload = corpus([('mapped', extension) for extension in extensions])
        reader_pointer = {'generation': '3'*64}
        routes = {item('mapped', extension)['key']: {'s': 2} for extension in extensions}
        ebook_index = {'version': 1, 'kind': 'ebook-chapter-stream-index', 'files': [], 'failures': []}
        image_index = {'version': 1, 'kind': 'image-stream-index', 'files': [{'key': 'historical-image'}]}
        hub = Mock()
        hub.read_bytes.side_effect = lambda bucket, path: pointer if path == subject.CURRENT else b'manifest'
        api = Mock(); api.repo_info.return_value = SimpleNamespace(sha=NEW)
        def read_index(_fs, _bucket, path):
            return {'chapters/ebook/epub/index.json': ebook_index,
                    'pages/image/index-v2.json': image_index}.get(path, {})
        with patch.object(subject, 'capture_search', return_value=(pointer, b'manifest', payload, {REPO: NEW}, {})), \
                patch.object(subject.publication, 'current', return_value=(reader_pointer, {'base_sidecar': {'sha256': '4'*64}})), \
                patch.object(subject.publication, 'pinned_base', return_value={'f': routes}), \
                patch.object(subject.publication, 'project_sidecar', return_value={'f': routes}), \
                patch.object(subject.publication, 'observe_consumer', return_value={'generation': '3'*64, 'projection_verified': True}), \
                patch.object(subject.matrix, 'read_json', side_effect=read_index):
            summary, _details = subject.inspect(hub=hub, api=api, fs=Mock(), client=Mock())
        self.assertEqual(summary['threshold'], 10)
        self.assertEqual(summary['remote_writes'], 0)
        self.assertFalse(summary['publication_ready'])
        reports = {row['extension']: row for row in summary['formats']}
        for extension in extensions:
            with self.subTest(extension=extension):
                report = reports[extension]
                self.assertEqual(report['sources'], 1)
                self.assertEqual(report['mapped_content_not_checked'], 1)
                self.assertEqual(report['source_content_unchanged'], 0)
                self.assertFalse(report['all_source_identities_checked'])
                self.assertFalse(report['trigger_ready'])
        self.assertFalse(reports['html']['conversion_dependencies_checked'])

    def test_missing_index_with_only_unmapped_sources_bootstraps_first_conversion(self):
        pointer = search_publication_pointer.make_pointer('1'*64, None, '2'*32)
        payload = corpus([('mhtml-page', 'mhtml')])
        reader_pointer = {'generation': '3'*64}
        routes = {}
        hub = Mock()
        hub.read_bytes.side_effect = lambda bucket, path: pointer if path == subject.CURRENT else b'manifest'
        api = Mock(); api.repo_info.return_value = SimpleNamespace(sha=NEW)
        ebook_index = {'version': 1, 'kind': 'ebook-chapter-stream-index', 'files': [], 'failures': []}
        image_index = {'version': 1, 'kind': 'image-stream-index', 'files': [{'key': 'historical-image'}]}
        def read_index(_fs, _bucket, path):
            return {'chapters/ebook/epub/index.json': ebook_index,
                    'pages/image/index-v2.json': image_index}.get(path, {})
        mocks = [
            patch.object(subject, 'capture_search', return_value=(pointer, b'manifest', payload, {REPO: NEW}, {})),
            patch.object(subject.publication, 'current', return_value=(reader_pointer, {'base_sidecar': {'sha256': '4'*64}})),
            patch.object(subject.publication, 'pinned_base', return_value={'f': routes}),
            patch.object(subject.publication, 'project_sidecar', return_value={'f': routes}),
            patch.object(subject.publication, 'observe_consumer', return_value={'generation': '3'*64, 'projection_verified': True}),
            patch.object(subject.matrix, 'read_json', side_effect=read_index),
        ]
        with ExitStack() as stack:
            for mock in mocks:
                stack.enter_context(mock)
            summary, _details = subject.inspect(hub=hub, api=api, fs=Mock(), client=Mock())
        reports = {row['extension']: row for row in summary['formats']}
        row = reports['mhtml']
        self.assertEqual(row['sources'], 1)
        self.assertEqual(row['not_mapped'], 1)
        self.assertEqual(row['definite_backlog'], 1)
        self.assertTrue(row['all_source_identities_checked'])
        self.assertFalse(row['conversion_dependencies_checked'])
        self.assertFalse(reports['html']['all_source_identities_checked'])

    def test_moving_snapshot_restarts_bounded_whole_observation(self):
        from unittest.mock import Mock
        observe=Mock(side_effect=[ValueError('Reader image shard changed during backlog inspection'),({'ok':True},{})])
        self.assertEqual(subject.observe_stable(observe),({'ok':True},{}))
        self.assertEqual(observe.call_count,2)
        observe=Mock(side_effect=ValueError('Reader image shard changed during backlog inspection'))
        with self.assertRaises(ValueError):subject.observe_stable(observe)
        self.assertEqual(observe.call_count,3)
        observe=Mock(side_effect=ValueError('invalid source identity'))
        with self.assertRaises(ValueError):subject.observe_stable(observe)
        observe.assert_called_once()

    def test_cli_failure_preserves_diagnostic_without_fake_summary(self):
        with tempfile.TemporaryDirectory() as directory:
            output,details=Path(directory)/'summary.json',Path(directory)/'details.json'
            with patch.object(subject,'inspect',side_effect=ValueError('Reader image shard changed during backlog inspection')), \
                    patch.object(subject,'HubBucketStore'),patch.object(subject,'HfApi'), \
                    patch.object(subject,'HfFileSystem') as filesystem, patch.object(subject.httpx,'Client'):
                with self.assertRaises(ValueError):subject.main(['--output',str(output),'--epub-details',str(details)])
                self.assertEqual(filesystem.call_count, 3)
                self.assertTrue(all(call.kwargs['skip_instance_cache'] for call in filesystem.call_args_list))
            self.assertFalse(output.exists());self.assertFalse(details.exists())
            report=json.loads((output.parent/'summary-failure.json').read_text())
            self.assertFalse(report['complete']);self.assertEqual(report['remote_writes'],0)

    def test_cli_default_threshold_is_ten(self):
        with tempfile.TemporaryDirectory() as directory:
            output, details = Path(directory)/'summary.json', Path(directory)/'details.json'
            with patch.object(subject, 'inspect', return_value=({}, {})) as inspect, \
                    patch.object(subject, 'HubBucketStore'), patch.object(subject, 'HfApi'), \
                    patch.object(subject, 'HfFileSystem'), patch.object(subject.httpx, 'Client'), \
                    patch('builtins.print'):
                self.assertEqual(subject.main(['--output', str(output), '--epub-details', str(details)]), 0)
            self.assertEqual(inspect.call_args.kwargs['threshold'], 10)

    def test_unknown_source_blocks_identity_completeness(self):
        source = item('book'); records = {source['key']: source}
        report = {r['extension']: r for r in subject.summarize(records, {},
                 {source['key']: {'state': 'source_identity_unknown'}})}['epub']
        self.assertFalse(report['all_source_identities_checked'])
        self.assertEqual(report['source_identity_unknown'], 1)
        self.assertFalse(report['trigger_ready'])


if __name__ == '__main__': unittest.main()
