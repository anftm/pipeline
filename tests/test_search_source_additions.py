"""Exercise the published source migration, including the read-only MZDBL source."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from urllib.parse import quote
import unittest
from unittest.mock import MagicMock, Mock, call, patch

from scripts import fetch_and_parse as fetch, search_source_registry as sources, search_source_watch as watch, update_dirs
from scripts import reader_format_backlog, search_generation

MZDBL = sources.MZDBL
OLD = dict.fromkeys(sources.PREVIOUS_SOURCES, 'a' * 40)
PUBLISHED = {**OLD, **dict.fromkeys(sources.ADDED_SOURCES, 'b' * 40)}
NEW = {**PUBLISHED, **dict.fromkeys(sources.NEW_SOURCES, 'c' * 40)}
PREVIOUS_TREE = {repo: sha for repo, sha in NEW.items()
                 if repo != sources.CATALOG_TREE_SOURCES[-1]}
REVISION = NEW[MZDBL]
ROOT = f'{fetch.API_DATASETS}/{MZDBL}/tree/{REVISION}'
FIRST = f'{ROOT}?recursive=false&limit=1000'
NEXT = f'{ROOT}?cursor=next&recursive=false&limit=1000'


def dir_base(directory):
    return f'{ROOT}/{quote(directory, safe="/")}'


def dir_first(directory):
    return f'{dir_base(directory)}?recursive=false&limit=1000'


def tree_file(path, size=123):
    return {'type': 'file', 'path': path, 'size': size}


class SourceAdditionsTests(unittest.TestCase):
    def test_watch_accepts_only_exact_legacy_or_complete_published_heads(self):
        for baseline in (OLD, PUBLISHED, PREVIOUS_TREE, NEW):
            result = watch.inspect(observe=lambda: {'generation': '1' * 64, 'source_revisions': baseline},
                                   revision=lambda repo, _: NEW[repo], token='')
            expected = sorted(repo for repo in sources.SOURCES if baseline.get(repo) != NEW[repo])
            self.assertEqual(result['changed'], expected)
            self.assertEqual(result['remote_writes'], 0)
        missing_mzdbl = {repo: sha for repo, sha in NEW.items() if repo != MZDBL}
        missing_tree = {repo: sha for repo, sha in NEW.items() if repo != sources.CATALOG_TREE_SOURCES[0]}
        missing_two_trees = {repo: sha for repo, sha in NEW.items()
                             if repo not in sources.CATALOG_TREE_SOURCES[1:]}
        for baseline in (missing_mzdbl, missing_tree, missing_two_trees, {**OLD, MZDBL: REVISION},
                         {**OLD, 'VoiceOfML/Unknown': REVISION},
                         dict(list(OLD.items())[:-1]), {**OLD, next(iter(OLD)): 'x' * 40}):
            with self.subTest(keys=baseline.keys()), self.assertRaisesRegex(ValueError, 'revision set'):
                watch.inspect(observe=lambda: {'source_revisions': baseline}, token='')
        with self.assertRaisesRegex(ValueError, 'head identity'):
            watch.inspect(observe=lambda: {'source_revisions': OLD}, revision=lambda repo, _: OLD.get(repo, ''), token='')

    def test_directory_snapshot_includes_mzdbl_without_catalogue_work(self):
        process_repo = update_dirs.process_repo
        tree_paths = {f'datasets/{repo}': repo for repo in sources.TREE_SOURCES}
        by_short = {repo.split('/')[-1]: repo for repo in sources.SOURCES}

        def git_call(cmd):
            repo = by_short[cmd[-2].rsplit('/', 1)[-1]]
            return SimpleNamespace(returncode=0, stdout=f'{NEW[repo]}\tHEAD\n', stderr='')
        git = Mock(side_effect=git_call)

        def process(repo):
            if repo in tree_paths:
                return process_repo(repo)
            return NEW[repo.removeprefix('datasets/')]

        with TemporaryDirectory() as d:
            path = Path(d) / 'revisions.json'
            with patch.dict(os.environ, {'DIRECTORY_REVISIONS_FILE': str(path)}, clear=True), \
                    patch.object(update_dirs, 'HF_TOKEN', 'test-only'), \
                    patch.object(update_dirs, 'run_cmd', git), \
                    patch.object(update_dirs.subprocess, 'run') as generate, \
                    patch.object(update_dirs, 'process_repo', side_effect=process) as update:
                self.assertEqual(update_dirs.main(), 0)
                self.assertEqual(json.loads(path.read_text()), NEW)
                self.assertEqual(update.call_args_list, [call(f'datasets/{repo}') for repo in sources.SOURCES])
                self.assertEqual(
                    git.call_args_list,
                    [call(['git', 'ls-remote', f'https://huggingface.co/datasets/{repo}', 'HEAD'])
                     for repo in sources.SOURCES if repo in sources.TREE_SOURCES])
                generate.assert_not_called()
                git.side_effect = lambda cmd: SimpleNamespace(returncode=0, stdout='malformed HEAD', stderr='')
                self.assertEqual(update_dirs.main(), 1)
                self.assertFalse(path.exists())

    def test_mzdbl_head_lookup_does_not_probe_catalogue(self):
        with patch.object(fetch, 'http_get_json', side_effect=[{'sha': REVISION}, {}]) as get, \
                patch.object(fetch, '_open_with_retries') as fallback:
            self.assertEqual(fetch.get_repo_sha(MZDBL, ''), REVISION)
            self.assertEqual(fetch.get_repo_sha(MZDBL, ''), '')
        self.assertEqual(get.call_args_list, [call(f'{fetch.API_DATASETS}/{MZDBL}?expand=sha', '')] * 2)
        fallback.assert_not_called()

    def test_tree_fails_closed_on_broken_pagination(self):
        page = [tree_file('first.md')]
        for replies, calls in (
            ([(page, NEXT), ({}, '')], 2),
            ([(page, NEXT), (page, '')], 2),
            ([(page, FIRST)], 1),
            ([(page, NEXT.replace(REVISION, 'c' * 40))], 1),
            ([(page, NEXT.replace('recursive=false', 'recursive=true'))], 1),
        ):
            with self.subTest(replies=replies), patch.object(fetch, 'http_get_json_page', side_effect=replies) as get:
                self.assertIsNone(fetch.mzdbl_records(REVISION, ''))
                self.assertEqual(get.call_count, calls)

    def test_tree_follows_next_link_from_http_response(self):
        first, last = MagicMock(), MagicMock()
        first.read.return_value = json.dumps([tree_file('First.md')]).encode()
        first.headers = {'Link': f'<{NEXT}>; rel="next"'}
        last.read.return_value = json.dumps([tree_file('Second.md')]).encode()
        last.headers = {}
        for response in (first, last):
            response.__enter__.return_value = response

        with patch.object(fetch.urllib.request, 'urlopen', side_effect=[first, last]) as request:
            records = fetch.mzdbl_records(REVISION, '')

        self.assertEqual([record['File'] for record in records], ['First', 'Second'])
        self.assertEqual([request_call.args[0].full_url for request_call in request.call_args_list],
                         [FIRST, NEXT])

    def test_tree_rejects_next_link_to_another_origin(self):
        response = MagicMock()
        response.__enter__.return_value = response
        response.read.return_value = json.dumps([tree_file('First.md')]).encode()
        response.headers = {'Link': '<https://example.invalid/tree?cursor=next>; rel="next"'}

        with patch.object(fetch.urllib.request, 'urlopen', return_value=response) as request:
            self.assertIsNone(fetch.mzdbl_records(REVISION, ''))

        request.assert_called_once()
        self.assertEqual(request.call_args.args[0].full_url, FIRST)

    def test_tree_reads_nested_categories_with_pagination_and_folders(self):
        category = '故事'
        category_url = dir_first(category)
        category_next = f"{dir_base(category).replace('%E6', '%e6')}?cursor=next&recursive=false&limit=1000&expand=false"
        pages = {
            FIRST: ([{'type': 'directory', 'path': '故事'},
                     {'type': 'directory', 'path': '毛泽东著作'},
                     tree_file('README.md'), tree_file('pdf-in-root.pdf')], ''),
            category_url: ([{'type': 'directory', 'path': '故事/书目'},
                            tree_file(f'{category}/Book.PDF'), tree_file(f'{category}/First.md', 11)], category_next),
            category_next: ([tree_file(f'{category}/Second.markdown', 22),
                             tree_file(f'{category}/Index.md', 33)], ''),
            dir_first('毛泽东著作/文献'): ([{'type': 'directory', 'path': '毛泽东著作/文献/existing-subdir'},
                                            tree_file('毛泽东著作/文献/Document.md', 44)], ''),
            dir_first('毛泽东著作/汇编'): ([tree_file('毛泽东著作/汇编/Collection.md', 55)], ''),
        }
        with patch.object(fetch, 'http_get_json_page', side_effect=lambda url, _: pages[url]) as get:
            records = fetch.mzdbl_records(REVISION, '')
        self.assertEqual([(r['File'], r['Extension'], r['Folder'], r['Size']) for r in records], [
            ('First', 'md', ['故事'], 11),
            ('Second', 'markdown', ['故事'], 22),
            ('Index', 'md', ['故事'], 33),
            ('Document', 'md', ['毛泽东著作', '文献'], 44),
            ('Collection', 'md', ['毛泽东著作', '汇编'], 55),
        ])
        self.assertEqual([c.args[0] for c in get.call_args_list], [
            FIRST, category_url, category_next,
            dir_first('毛泽东著作/文献'), dir_first('毛泽东著作/汇编'),
        ])
        payload = fetch.encode_search_payload(records)
        self.assertEqual(payload['fd'], [['故事'], ['毛泽东著作', '文献'], ['毛泽东著作', '汇编']])
        self.assertEqual(fetch.build_relative_path(records[0]), '故事/First.md')

    def test_nested_tree_fails_closed_on_bad_listing_or_pagination(self):
        root = ([tree_file('README.md'), {'type': 'directory', 'path': '故事'}], '')
        bad_entries = (
            ({}, ''),
            ([tree_file('故事/First.md')], 'https://example.invalid/tree?cursor=next'),
            ([tree_file('故事/First.md')], f"{dir_base('故事')}?cursor=next&recursive=true&limit=1000"),
            ([tree_file('故事/First.md'), tree_file('故事/First.md')], ''),
            ([tree_file('故事/sub/Nested.md')], ''),
            ([tree_file('其他/OutOfCategory.md')], ''),
            ([tree_file('故事/First.md', -1)], ''),
        )
        for bad in bad_entries:
            replies = {FIRST: root, dir_first('故事'): bad,
                       dir_first('毛泽东著作/文献'): ([], ''),
                       dir_first('毛泽东著作/汇编'): ([], '')}
            with self.subTest(bad=bad), patch.object(
                    fetch, 'http_get_json_page', side_effect=lambda url, _, r=replies: r[url]):
                self.assertIsNone(fetch.mzdbl_records(REVISION, ''))

    def test_old_parent_builds_pinned_catalogues_and_flat_mzdbl_articles(self):
        with TemporaryDirectory() as d:
            out = Path(d)
            baseline, revisions, state, actions = (out / name for name in ('baseline', 'revisions', 'state', 'actions'))
            baseline.write_text(json.dumps(OLD))
            revisions.write_text(json.dumps(NEW))
            previous = baseline.read_bytes()
            state.write_bytes(previous)
            tree_records = {repo: [{'Repo': repo, 'File': 'TreeItem', 'Extension': 'pdf',
                                    'Folder': [], 'Size': 7, 'HasTxt': False}]
                            for repo in sources.CATALOG_TREE_SOURCES}
            catalogue_repos = [repo for repo in sources.SOURCES
                               if repo != MZDBL and repo not in tree_records]
            missing_mzdbl = {repo: NEW[repo] for repo in catalogue_repos}
            pages = [([tree_file('README.md'), tree_file('Docs/nested.md'), tree_file('archive.zip'),
                       {'type': 'directory', 'path': 'folder.md'}, tree_file('Article.MD', 15)], NEXT),
                     ([tree_file('LICENSE.md'), tree_file('.hidden.md'), tree_file('Listed.md', 99),
                       tree_file('Second.markdown', 42)], '')]

            def catalogue(url, _):
                if f'/datasets/{MZDBL}/resolve/{REVISION}/' in url:
                    return './Docs/Book.PDF\n./Docs/Manual.chm\n./Listed.md\n'
                return './Docs/Book.PDF\n'
            with patch.dict(os.environ, {'SEARCH_BASELINE_FILE': str(baseline),
                                         'DIRECTORY_REVISIONS_FILE': str(revisions),
                                         'GITHUB_OUTPUT': str(actions)}, clear=True), \
                    patch.object(fetch, 'STATE_FILE', state), patch.object(fetch, 'OUTPUT_DIR', out), \
                    patch.object(fetch, 'OUTPUT_FILE', out / 'search.json'), \
                    patch.object(fetch, 'FOLDER_TREE_FILE', out / 'tree.json'), \
                    patch.object(fetch, 'FOLDER_BROWSER_FILE', out / 'browser.json'), \
                    patch.object(fetch.time, 'sleep'), \
                    patch.object(fetch, 'get_repo_sha', side_effect=lambda repo, _: NEW[repo]) as head, \
                    patch.object(fetch, 'http_get_json_page', side_effect=pages) as tree, \
                    patch.object(fetch, 'tree_source_records', side_effect=lambda repo, revision, token: tree_records[repo]) as tree_source, \
                    patch.object(fetch, 'http_get_text', side_effect=catalogue) as text, \
                    patch.object(fetch, 'batch_get_sizes', return_value={
                        'Docs/Book.PDF': 456, 'Docs/Manual.chm': 88, 'Listed.md': 23}) as sizes:
                revisions.write_text(json.dumps(missing_mzdbl))
                self.assertEqual(fetch.main(), 1)
                head.assert_not_called()
                revisions.write_text(json.dumps(NEW))
                with patch.object(fetch, 'http_get_json_page', return_value=({}, '')):
                    self.assertEqual(fetch.main(), 1)
                self.assertEqual(state.read_bytes(), previous)
                self.assertFalse((out / 'search.json').exists())
                text.assert_not_called()
                sizes.assert_not_called()
                with patch.object(fetch, 'http_get_json_page', side_effect=lambda url, _: (
                        [tree_file('README.md')], '') if url == FIRST else ([], '')):
                    with patch.object(fetch, 'http_get_text', side_effect=lambda url, token: (
                        '' if f'/datasets/{MZDBL}/' in url else catalogue(url, token)
                    )), patch.object(fetch, 'tree_records') as fallback:
                        self.assertEqual(fetch.main(), 1)
                        fallback.assert_not_called()
                    self.assertEqual(state.read_bytes(), previous)
                    self.assertFalse((out / 'search.json').exists())
                    self.assertEqual(fetch.main(), 0)
                    base = json.loads((out / 'search.json').read_text())
                text.reset_mock()
                sizes.reset_mock()
                self.assertEqual(fetch.main(), 0)
            self.assertEqual(tree.call_args_list, [call(FIRST, ''), call(NEXT, '')])
            self.assertEqual(sorted(c.args[0].split('/datasets/', 1)[1].split('/resolve/', 1)[0]
                                    for c in text.call_args_list),
                             sorted([*catalogue_repos, MZDBL]))
            self.assertEqual(tree_source.call_args_list,
                             [call(repo, NEW[repo], '') for repo in sources.CATALOG_TREE_SOURCES] * 3)
            self.assertEqual(sizes.call_args_list,
                             [call(repo, NEW[repo], ['Docs/Book.PDF'], '') for repo in catalogue_repos]
                             + [call(MZDBL, REVISION, ['Docs/Book.PDF', 'Docs/Manual.chm', 'Listed.md'], '')])
            self.assertEqual(baseline.read_bytes(), previous)
            self.assertEqual(json.loads(state.read_bytes()), NEW)
            self.assertEqual(actions.read_text(), 'data_changed=false\n' * 2 + 'data_changed=true\n' * 3)
            compact = json.loads((out / 'search.json').read_text())
            self.assertEqual(compact['rp'], list(sources.SOURCES))
            mzdbl = compact['rp'].index(MZDBL)
            self.assertEqual(compact['rc'], base['rc'] + [[mzdbl, 'Article', 'MD', 1, 15, 0],
                                                          [mzdbl, 'Second', 'markdown', 1, 42, 0]])
            self.assertEqual(compact['fd'][1], [])
            reader_records = reader_format_backlog.source_records(compact, NEW)
            for repo in catalogue_repos:
                record = reader_records[repo + '\0Docs/Book.PDF']
                self.assertEqual((record['extension'], record['bytes'], record['revision']), ('pdf', 456, NEW[repo]))
            for repo in sources.CATALOG_TREE_SOURCES:
                self.assertEqual(reader_records[repo + '\0TreeItem.pdf']['revision'], NEW[repo])
            self.assertEqual(reader_records[MZDBL + '\0Article.MD']['revision'], REVISION)
            self.assertEqual(reader_records[MZDBL + '\0Docs/Manual.chm']['bytes'], 88)
            self.assertEqual(reader_records[MZDBL + '\0Listed.md']['bytes'], 23)
            inputs = (out / 'search.json', out / 'tree.json', out / 'browser.json', revisions, out / 'stage')
            revisions.write_text(json.dumps(missing_mzdbl))
            with self.assertRaisesRegex(ValueError, 'source revisions'):
                search_generation.build_generation(*inputs)
            revisions.write_text(json.dumps(NEW))
            stage = search_generation.build_generation(*inputs)
            self.assertEqual(stage['source_revisions'], NEW)
            self.assertEqual(stage['record_count'], len(catalogue_repos) + len(tree_records) + 5)
