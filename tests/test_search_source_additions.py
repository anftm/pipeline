"""Exercise published source migrations and the CCRD-only read-only tree source."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

from scripts import fetch_and_parse as fetch, search_source_registry as sources, search_source_watch as watch, update_dirs
from scripts import reader_format_backlog, search_generation

MZDBL = sources.MZDBL
OLD = dict.fromkeys(sources.PREVIOUS_SOURCES, 'a' * 40)
PUBLISHED = {**OLD, **dict.fromkeys(sources.ADDED_SOURCES, 'b' * 40)}
NEW = {**PUBLISHED, **dict.fromkeys(sources.NEW_SOURCES, 'c' * 40)}
PREVIOUS_TREE = {repo: sha for repo, sha in NEW.items()
                 if repo != sources.CATALOG_TREE_SOURCES[-1]}
REVISION = NEW[MZDBL]


class SourceAdditionsTests(unittest.TestCase):
    def test_only_ccrd_is_a_tree_backed_source(self):
        self.assertEqual(sources.CATALOG_TREE_SOURCES, ('VoiceOfML/CCRD',))
        self.assertEqual(sources.TREE_SOURCES, ('VoiceOfML/CCRD',))
        self.assertEqual(sources.NEW_SOURCES,
                         ('VoiceOfML/VOMEDIA', 'VoiceOfML/VOMPAPER', 'VoiceOfML/CCRD'))
        self.assertEqual(sources.SOURCES,
                         sources.PREVIOUS_SOURCES + ('VoiceOfML/Scan-m',
                                                     'VoiceOfML/VOMEDIA',
                                                     'VoiceOfML/VOMPAPER',
                                                     'VoiceOfML/CCRD', MZDBL))

    def test_watch_accepts_only_exact_legacy_or_complete_published_heads(self):
        for baseline in (OLD, PUBLISHED, PREVIOUS_TREE, NEW):
            result = watch.inspect(observe=lambda: {'generation': '1' * 64, 'source_revisions': baseline},
                                   revision=lambda repo, _: NEW[repo], token='')
            expected = sorted(repo for repo in sources.SOURCES if baseline.get(repo) != NEW[repo])
            self.assertEqual(result['changed'], expected)
            self.assertEqual(result['remote_writes'], 0)
        invalid = (
            {repo: sha for repo, sha in NEW.items() if repo != MZDBL},
            {repo: sha for repo, sha in NEW.items() if repo != 'VoiceOfML/VOMEDIA'},
            {repo: sha for repo, sha in NEW.items()
             if repo not in ('VoiceOfML/VOMEDIA', 'VoiceOfML/VOMPAPER')},
            {**OLD, MZDBL: REVISION},
            {**OLD, 'VoiceOfML/VOMEDIA': NEW['VoiceOfML/VOMEDIA']},
            {**OLD, 'VoiceOfML/Unknown': REVISION},
            dict(list(OLD.items())[:-1]),
            {**OLD, next(iter(OLD)): 'x' * 40},
        )
        for baseline in invalid:
            with self.subTest(keys=baseline.keys()), self.assertRaisesRegex(ValueError, 'revision set'):
                watch.inspect(observe=lambda: {'source_revisions': baseline}, token='')
        with self.assertRaisesRegex(ValueError, 'head identity'):
            watch.inspect(observe=lambda: {'source_revisions': OLD}, revision=lambda repo, _: OLD.get(repo, ''), token='')

    def test_directory_snapshot_reads_only_read_only_tree_sources(self):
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

    def test_mzdbl_head_lookup_uses_catalogue_fallback_like_regular_sources(self):
        response = Mock()
        response.__enter__ = lambda value: value
        response.__exit__ = lambda *args: None
        response.headers = {'X-Repo-Commit': 'fallback-sha'}
        with patch.object(fetch, 'http_get_json', side_effect=[{'sha': REVISION}, {}]) as get, \
                patch.object(fetch, '_open_with_retries', return_value=response) as fallback, \
                patch.object(fetch, '_make_request', return_value=Mock()) as request:
            self.assertEqual(fetch.get_repo_sha(MZDBL, ''), REVISION)
            self.assertEqual(fetch.get_repo_sha(MZDBL, ''), 'fallback-sha')
        self.assertEqual(get.call_args_list, [call(f'{fetch.API_DATASETS}/{MZDBL}', '')] * 2)
        self.assertEqual(fallback.call_count, 1)
        self.assertIn(f'/{MZDBL}/resolve/main/', request.call_args.args[0])

    def test_old_parent_builds_all_sources_from_pinned_catalogues(self):
        with TemporaryDirectory() as d:
            out = Path(d)
            baseline, revisions, state, actions = (out / name for name in ('baseline', 'revisions', 'state', 'actions'))
            baseline.write_text(json.dumps(OLD))
            revisions.write_text(json.dumps(NEW))
            previous = baseline.read_bytes()
            state.write_bytes(previous)
            tree_records = {
                'VoiceOfML/CCRD': [{'Repo': 'VoiceOfML/CCRD', 'File': 'TreeItem', 'Extension': 'pdf',
                                    'Folder': [], 'Size': 7, 'HasTxt': False}]
            }
            catalogue_repos = [repo for repo in sources.SOURCES if repo not in fetch.TREE_SOURCES]
            partial = {repo: NEW[repo] for repo in catalogue_repos}

            with patch.dict(os.environ, {'SEARCH_BASELINE_FILE': str(baseline),
                                         'DIRECTORY_REVISIONS_FILE': str(revisions),
                                         'GITHUB_OUTPUT': str(actions)}, clear=True), \
                    patch.object(fetch, 'STATE_FILE', state), patch.object(fetch, 'OUTPUT_DIR', out), \
                    patch.object(fetch, 'OUTPUT_FILE', out / 'search.json'), \
                    patch.object(fetch, 'FOLDER_TREE_FILE', out / 'tree.json'), \
                    patch.object(fetch, 'FOLDER_BROWSER_FILE', out / 'browser.json'), \
                    patch.object(fetch.time, 'sleep'), \
                    patch.object(fetch, 'get_repo_sha', side_effect=AssertionError('pinned revisions must be used')) as head, \
                    patch.object(fetch, 'http_get_json_page', side_effect=AssertionError('catalogued sources must use catalogues')) as tree, \
                    patch.object(fetch, 'tree_source_records', side_effect=lambda repo, revision, token: tree_records[repo]) as tree_source, \
                    patch.object(fetch, 'http_get_text', return_value='./Docs/Book.PDF\n') as text, \
                    patch.object(fetch, 'batch_get_sizes', return_value={'Docs/Book.PDF': 456}) as sizes:
                revisions.write_text(json.dumps(partial))
                self.assertEqual(fetch.main(), 1)
                head.assert_not_called()
                tree.assert_not_called()
                text.assert_not_called()
                sizes.assert_not_called()
                self.assertEqual(state.read_bytes(), previous)
                self.assertFalse((out / 'search.json').exists())

                revisions.write_text(json.dumps(NEW))
                self.assertEqual(fetch.main(), 0)
            self.assertEqual(baseline.read_bytes(), previous)
            self.assertEqual(json.loads(state.read_bytes()), NEW)
            self.assertEqual(actions.read_text(), 'data_changed=false\ndata_changed=true\n')
            self.assertEqual(sorted(call.args[0].split('/datasets/', 1)[1].split('/resolve/', 1)[0]
                                    for call in text.call_args_list),
                             sorted(catalogue_repos))
            self.assertTrue(all(f'/{NEW[repo]}/' in call.args[0] for call in text.call_args_list
                                for repo in [call.args[0].split('/datasets/', 1)[1].split('/resolve/', 1)[0]]))
            self.assertEqual(tree_source.call_args_list,
                             [call('VoiceOfML/CCRD', NEW['VoiceOfML/CCRD'], '')])
            self.assertEqual(sizes.call_args_list,
                             [call(repo, NEW[repo], ['Docs/Book.PDF'], '') for repo in catalogue_repos])
            compact = json.loads((out / 'search.json').read_text())
            self.assertEqual(compact['rp'], list(sources.SOURCES))
            self.assertEqual(len(compact['rc']), len(catalogue_repos) + 1)
            self.assertEqual(compact['fd'], [['Docs'], []])
            mzdbl = compact['rp'].index(MZDBL)
            self.assertIn([mzdbl, 'Book', 'PDF', 0, 456, 0],
                          compact['rc'])
            reader_records = reader_format_backlog.source_records(compact, NEW)
            for repo in catalogue_repos:
                record = reader_records[repo + '\0Docs/Book.PDF']
                self.assertEqual((record['extension'], record['bytes'], record['revision']),
                                 ('pdf', 456, NEW[repo]))
            self.assertEqual(reader_records['VoiceOfML/CCRD\0TreeItem.pdf']['revision'],
                             NEW['VoiceOfML/CCRD'])
            self.assertEqual(reader_records[MZDBL + '\0Docs/Book.PDF']['bytes'], 456)
            inputs = (out / 'search.json', out / 'tree.json', out / 'browser.json', revisions, out / 'stage')
            revisions.write_text(json.dumps(partial))
            with self.assertRaisesRegex(ValueError, 'source revisions'):
                search_generation.build_generation(*inputs)
            revisions.write_text(json.dumps(NEW))
            stage = search_generation.build_generation(*inputs)
            self.assertEqual(stage['source_revisions'], NEW)
            self.assertEqual(stage['record_count'], len(catalogue_repos) + 1)


if __name__ == "__main__":
    unittest.main()
