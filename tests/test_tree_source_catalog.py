"""Tree-backed sources, names.txt display mapping and Storage-aware records."""
from __future__ import annotations

import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, call, patch

from scripts import (
    fetch_and_parse as fetch, reader_assets, reader_format_backlog, reader_format_sources,
    search_generation, search_snapshot, sync_to_pages, sync_to_space,
)

REPO = 'VoiceOfML/VOMEDIA'
REVISION = 'a' * 40
BASE = f'{fetch.API_DATASETS}/{REPO}/tree/{REVISION}'
FIRST = f'{BASE}?recursive=true&limit=1000'
NEXT = f'{BASE}?cursor=next&recursive=true&limit=1000'


def item(kind, path, size=None):
    value = {'type': kind, 'path': path}
    if size is not None:
        value['size'] = size
    return value


FIXTURE_ITEMS = [
    item('directory', '0'),
    item('directory', '0/0'),
    item('directory', '0/1'),
    item('file', 'names.txt', 9),
    item('file', '0/names.txt', 20),
    item('file', '0/0/names.txt', 30),
    item('file', '0/1/names.txt', 40),
    item('file', '0/0/000000.txt', 11),
    item('file', '0/0/000001.txt', 12),
    item('file', '0/1/000000.JPG', 33),
    item('file', '0/1/raw.jpg', 44),
    item('file', 'README.md', 1),
    item('file', '.gitattributes', 2),
    item('file', '0/0/.hidden', 3),
]
FIXTURE_NAMES = {
    'names.txt': ['根/目录'],
    '0/names.txt': ['甲类目录', '乙类目录'],
    '0/0/names.txt': ['第一篇文章', '第二篇文章'],
    '0/1/names.txt': ['封面/插图'],
}


def names_for(repo, revision, path, token):
    return FIXTURE_NAMES[path]


class TreeSourceCatalogTests(unittest.TestCase):
    def records(self, items=FIXTURE_ITEMS, names=names_for):
        with patch.object(fetch, 'http_get_json_page', return_value=(items, '')) as page, \
                patch.object(fetch, '_fetch_names_file', side_effect=names) as names_fetch:
            result = fetch.tree_source_records(REPO, REVISION, 'token')
        return result, page, names_fetch

    def test_names_txt_maps_display_names_and_storage_paths(self):
        records, page, names_fetch = self.records()
        self.assertEqual(page.call_args_list, [call(FIRST, 'token')])
        self.assertEqual(sorted(call.args[2] for call in names_fetch.call_args_list),
                         ['0/0/names.txt', '0/1/names.txt', '0/names.txt', 'names.txt'])
        self.assertEqual(records, [
            {'Repo': REPO, 'File': 'raw', 'Extension': 'jpg',
             'Folder': ['根／目录', '乙类目录'], 'Size': 44, 'HasTxt': False,
             'Storage': '0/1/raw.jpg'},
            {'Repo': REPO, 'File': '封面／插图', 'Extension': 'jpg',
             'Folder': ['根／目录', '乙类目录'], 'Size': 33, 'HasTxt': False,
             'Storage': '0/1/000000.JPG'},
            {'Repo': REPO, 'File': '第一篇文章', 'Extension': 'txt',
             'Folder': ['根／目录', '甲类目录'], 'Size': 11, 'HasTxt': False,
             'Storage': '0/0/000000.txt'},
            {'Repo': REPO, 'File': '第二篇文章', 'Extension': 'txt',
             'Folder': ['根／目录', '甲类目录'], 'Size': 12, 'HasTxt': False,
             'Storage': '0/0/000001.txt'},
        ])

    def test_ccrd_numeric_directories_preserve_duplicate_titles_and_clean_names(self):
        repo = 'VoiceOfML/CCRD'
        items = [
            item('directory', '0'), item('directory', '0/0'), item('directory', '0/0/0'),
            item('file', 'names.txt', 1), item('file', '0/names.txt', 1),
            item('file', '0/0/names.txt', 1), item('file', '0/0/0/names.txt', 1),
            item('file', '0/0/0/000000.txt', 10), item('file', '0/0/0/000001.txt', 11),
            item('file', '0/0/0/000002.txt', 12), item('file', '0/0/0/README.md', 1),
        ]
        names = {
            'names.txt': ['顶层'], '0/names.txt': ['第一类'], '0/0/names.txt': ['1976'],
            '0/0/0/names.txt': ['重复标题', '重复标题', '会议/纪要\t草案'],
        }
        with patch.object(fetch, 'http_get_json_page', return_value=(items, '')), \
                patch.object(fetch, '_fetch_names_file', side_effect=lambda r, v, p, t: names[p]):
            records = fetch.tree_source_records(repo, REVISION, '')
        duplicates = sorted((r for r in records if r['File'] == '重复标题'),
                            key=lambda r: r['Storage'])
        self.assertEqual([(r['Folder'], r['Storage']) for r in duplicates], [
            (['顶层', '第一类', '1976'], '0/0/0/000000.txt'),
            (['顶层', '第一类', '1976'], '0/0/0/000001.txt'),
        ])
        cleaned = next(r for r in records if r['Storage'] == '0/0/0/000002.txt')
        self.assertEqual((cleaned['File'], cleaned['Extension'], cleaned['Storage']),
                         ('会议／纪要 草案', 'txt', '0/0/0/000002.txt'))
        payload = fetch.encode_search_payload(records)
        self.assertEqual([len(row) for row in payload['rc']], [7, 7, 7])
        browser = fetch.build_folder_tree(records)['browser'][repo]['顶层/第一类/1976']
        self.assertEqual(
            sorted((f['name'], f['ext'], f['storage']) for f in browser['files']),
            sorted([('重复标题', 'txt', '0/0/0/000000.txt'),
                    ('重复标题', 'txt', '0/0/0/000001.txt'),
                    ('会议／纪要 草案', 'txt', '0/0/0/000002.txt')]))

    def test_tree_records_without_names_txt_preserve_raw_display_names(self):
        items = [
            item('directory', 'album'),
            item('file', 'album/Photo.JPG', 5),
            item('file', 'album/lower.jpg', 6),
            item('file', 'README.md', 1),
        ]
        records, _, names_fetch = self.records(items=items)
        names_fetch.assert_not_called()
        # Uppercase storage names keep an explicit Storage path so URLs stay exact.
        self.assertEqual(records, [
            {'Repo': REPO, 'File': 'Photo', 'Extension': 'jpg', 'Folder': ['album'],
             'Size': 5, 'HasTxt': False, 'Storage': 'album/Photo.JPG'},
            {'Repo': REPO, 'File': 'lower', 'Extension': 'jpg', 'Folder': ['album'],
             'Size': 6, 'HasTxt': False},
        ])

    def test_tree_source_follows_pinned_pagination(self):
        page1 = [item('directory', '0'), item('file', '0/photo.jpg', 1)]
        page2 = [item('file', '0/second.jpg', 2)]
        with patch.object(fetch, 'http_get_json_page', side_effect=[(page1, NEXT), (page2, '')]) as page:
            records = fetch.tree_source_records(REPO, REVISION, '')
        self.assertEqual(page.call_args_list, [call(FIRST, ''), call(NEXT, '')])
        self.assertEqual([record['File'] for record in records], ['photo', 'second'])

    def test_tree_source_fails_closed_on_bad_listing_or_names(self):
        cases = (
            ([(FIXTURE_ITEMS, 'https://example.invalid/tree?recursive=true')], names_for),
            ([(FIXTURE_ITEMS, NEXT.replace(REVISION, 'b' * 40))], names_for),
            ([(FIXTURE_ITEMS, NEXT.replace('recursive=true', 'recursive=false'))], names_for),
            ([(FIXTURE_ITEMS, FIRST)], names_for),
            ([({'not': 'a list'}, '')], names_for),
            ([(FIXTURE_ITEMS, '')], Mock(side_effect=RuntimeError('unavailable'))),
            ([(FIXTURE_ITEMS, '')], lambda repo, revision, path, token: ['only one']),
            ([(FIXTURE_ITEMS + [item('directory', '0/0/0')], '')], names_for),
            ([([], '')], names_for),
        )
        for replies, names in cases:
            with self.subTest(replies=replies), \
                    patch.object(fetch, 'http_get_json_page', side_effect=replies), \
                    patch.object(fetch, '_fetch_names_file', side_effect=names):
                self.assertIsNone(fetch.tree_source_records(REPO, REVISION, ''))
        with patch.object(fetch, 'http_get_json_page') as page:
            self.assertIsNone(fetch.tree_source_records(REPO, 'not-a-sha', ''))
        page.assert_not_called()

    def test_lfs_pointer_names_file_is_rejected(self):
        response = Mock()
        response.__enter__ = lambda value: value
        response.__exit__ = lambda *args: None
        response.read.return_value = b'version https://git-lfs.github.com/spec/v1\noid sha256:x\n'
        with patch.object(fetch, '_open_with_retries', return_value=response):
            with self.assertRaisesRegex(ValueError, 'file contents'):
                fetch._tree_file_text('https://example.test/names.txt', '')

    def test_tree_source_sha_lookup_uses_pinned_expand_query(self):
        with patch.object(fetch, 'http_get_json', side_effect=[{'sha': REVISION}, {'sha': 'bad'}]) as get, \
                patch.object(fetch, '_open_with_retries') as fallback:
            self.assertEqual(fetch.get_repo_sha(REPO, ''), REVISION)
            self.assertEqual(fetch.get_repo_sha(REPO, ''), '')
        self.assertEqual(get.call_args_list,
                         [call(f'{fetch.API_DATASETS}/{REPO}?expand=sha', '')] * 2)
        fallback.assert_not_called()

    def test_storage_roundtrips_through_corpus_browser_and_reader(self):
        records, _, _ = self.records()
        payload = fetch.encode_search_payload(records)
        self.assertIn('0/0/000000.txt', [row[6] for row in payload['rc']])
        self.assertEqual(len(payload['rc'][0]), 7)
        mapped_index = next(i for i, row in enumerate(payload['rc']) if row[1] == '第一篇文章')
        browser = fetch.build_folder_tree(records)['browser']
        self.assertEqual(browser['VoiceOfML/VOMEDIA']['根／目录/甲类目录']['files'][0]['storage'],
                         '0/0/000000.txt')
        encoded_browser = fetch.encode_folder_browser({'VoiceOfML/VOMEDIA': browser['VoiceOfML/VOMEDIA']})
        self.assertEqual(encoded_browser['VoiceOfML/VOMEDIA']['根／目录/甲类目录']['f'][0]['p'],
                         '0/0/000000.txt')
        plain = [{'Repo': REPO, 'File': 'plain', 'Extension': 'jpg', 'Folder': ['x'],
                  'Size': 1, 'HasTxt': False}]
        self.assertNotIn('p', fetch.encode_folder_browser(
            {'VoiceOfML/VOMEDIA': fetch.build_folder_tree(plain)['browser']['VoiceOfML/VOMEDIA']}
        )['VoiceOfML/VOMEDIA']['x']['f'][0])

        for adapter in (sync_to_pages, sync_to_space):
            decoded = adapter.decode_search_payload(payload)
            self.assertEqual(decoded[mapped_index]['Storage'], '0/0/000000.txt')
            self.assertEqual(adapter.encode_search_payload(decoded), payload)
            trimmed = adapter.trim_initial_results(decoded + plain)
            self.assertEqual(trimmed[mapped_index]['Storage'], '0/0/000000.txt')
            self.assertNotIn('Storage', trimmed[-1])

        revisions = {REPO: REVISION}
        self.assertEqual(len(search_generation._validate_corpus(payload, revisions)), 4)
        for bad_storage in ('', '/abs', 'a/../b', 'a\\b', 'a\x00b', 3):
            row = [payload['rc'][mapped_index][0], 'f', 'txt', payload['rc'][mapped_index][3], 1, 0, bad_storage]
            with self.subTest(storage=bad_storage), self.assertRaises(ValueError):
                search_generation._validate_row(row, [REPO], [payload['fd'][payload['rc'][mapped_index][3]]])
        for row, expected in (
                ([payload['rc'][mapped_index][0], 'f', 'txt', payload['rc'][mapped_index][3], 1, 0,
                  '0/0/000000.txt'], '0/0/000000.txt'),
                ([payload['rc'][mapped_index][0], 'f', 'txt', payload['rc'][mapped_index][3], 1, 0], None)):
            if expected is None:
                self.assertEqual(search_snapshot._corpus_row_fields(row, payload)[0], 'f')
            else:
                self.assertEqual(search_snapshot._corpus_row_fields(row, payload)[0], 'f')

        decoded_reader = reader_assets.decode_search_payload(payload)
        self.assertEqual(reader_assets.relative_path(decoded_reader[mapped_index]), '0/0/000000.txt')
        self.assertEqual(reader_assets.relative_path(plain[0]), 'x/plain.jpg')
        filtered = reader_format_sources._filtered_row(payload['rc'][mapped_index], 'key',
                                                       {'key': {'bytes': 99}}, 10)
        self.assertEqual(filtered, [payload['rc'][mapped_index][0], '第一篇文章', 'txt',
                                    payload['rc'][mapped_index][3], 99, 0, '0/0/000000.txt'])
        source_records = reader_format_backlog.source_records(payload, revisions)
        self.assertEqual(source_records[REPO + '\0' + '0/0/000000.txt']['path'],
                         '0/0/000000.txt')
        self.assertNotIn(REPO + '\0' + '根／目录/甲类目录/第一篇文章.txt', source_records)

    def test_generation_build_roundtrips_storage_and_initial_payloads(self):
        records, _, _ = self.records()
        payload = fetch.encode_search_payload(records)
        folders = fetch.build_folder_tree(records)
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            source, tree, browser, revisions = (root / name for name in
                                                ('source.json', 'tree.json', 'browser.json', 'revisions.json'))
            source.write_text(json.dumps(payload, ensure_ascii=False), encoding='utf-8')
            tree.write_text(json.dumps(fetch.encode_folder_tree(folders['tree']), ensure_ascii=False),
                            encoding='utf-8')
            browser.write_text(json.dumps(fetch.encode_folder_browser(folders['browser']), ensure_ascii=False),
                               encoding='utf-8')
            revisions.write_text(json.dumps({REPO: REVISION}), encoding='utf-8')
            report = search_generation.build_generation(source, tree, browser, revisions, root / 'stage')
            self.assertEqual(report['record_count'], 4)
            for surface in ('pages', 'space'):
                data = json.loads(gzip.decompress((root / 'stage' / surface / 'search_data.json.gz').read_bytes()))
                self.assertIn('0/0/000000.txt', [row[6] for row in data['rc']])
                initial = json.loads((root / 'stage' / surface / 'initial/global.json').read_bytes())
                self.assertEqual(sorted(item['Storage'] for item in initial['results']),
                                 ['0/0/000000.txt', '0/0/000001.txt', '0/1/000000.JPG', '0/1/raw.jpg'])
                sidebar = json.loads((root / 'stage' / surface / 'sidebar/repos/VOMEDIA.json').read_bytes())
                self.assertEqual(sidebar['files'], [])
                self.assertEqual([folder['n'] for folder in sidebar['folders']], ['根／目录'])


if __name__ == '__main__':
    unittest.main()
