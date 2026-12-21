import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
import ast
from contextlib import contextmanager
from unittest.mock import Mock, patch

from scripts import reader_gc_maintenance as maintenance


class MaintenanceTests(unittest.TestCase):
    def test_archive_journal_skips_rewrite_when_exact_history_exists(self):
        raw = b'{"kind":"fixture"}'
        digest = hashlib.sha256(raw).hexdigest()
        target = maintenance.DURABLE_HISTORY_PREFIX + digest + '.json'
        class Store:
            def __init__(self):
                self.puts = []
                self.digests = []
            def digest(self, bucket, path, *, expected_bytes=None):
                self.digests.append((bucket, path, expected_bytes))
                return digest
            def put_bytes(self, *args):
                self.puts.append(args)
            def read_bytes(self, *args):
                raise AssertionError('existing archive must not be read back')
        store = Store()
        maintenance.archive_journal(store, raw)
        self.assertEqual(store.puts, [])
        self.assertEqual(store.digests,
                         [('vomebook/reader-assets-v2', target, len(raw))])

    def test_cli_maintenance_always_preserves_queued_runs(self):
        tree = ast.parse(Path(maintenance.__file__).read_text(encoding='utf-8'))
        entry = next(node for node in tree.body if isinstance(node, ast.If)
                     and isinstance(node.test, ast.Compare)
                     and isinstance(node.test.left, ast.Name) and node.test.left.id == '__name__')
        calls = [node for node in ast.walk(entry) if isinstance(node, ast.Call)
                 and isinstance(node.func, ast.Name) and node.func.id == 'run']
        self.assertEqual(len(calls), 1)
        keywords = {item.arg: item.value for item in calls[0].keywords}
        self.assertIsInstance(keywords.get('preserve_queued_runs'), ast.Constant)
        self.assertIs(keywords['preserve_queued_runs'].value, True)
        self.assertEqual(ast.unparse(keywords['resume_run']), 'arguments.resume_run')
        self.assertEqual(ast.unparse(keywords['scheduled']), 'arguments.scheduled')

    def setUp(self):
        # These are offline fixtures. A production Actions environment may set
        # durable maintenance globally; never let a unit test touch that bucket.
        environment = patch.dict(os.environ, {'READER_GC_DURABLE_MAINTENANCE': 'false'})
        environment.start()
        self.addCleanup(environment.stop)
        store = patch.object(maintenance, '_STORE', None)
        store.start()
        self.addCleanup(store.stop)

    def test_invalid_exact_requests_fail_before_recovery_or_isolation(self):
        plan = json.dumps({'paths': ['derived/book/file.pdf']})
        apply = {'plan_run': '123', 'plan_sha256': 'a' * 64, 'external_writers_stopped': True}
        cases = [
            {'scope': 'unknown'},
            *({'scope': scope, 'resume_run': value}
              for scope in ('unreferenced', 'retired-assets') for value in ('123', '{}', ' ')),
            *({'scope': scope, 'resume_run': value}
              for scope in ('page-plan', 'page-apply')
              for value in ('', '{', 'null', '[]', 'true', '1', '{}', None, {})),
            *({'scope': 'page-plan', 'resume_run': json.dumps(value)} for value in (
                {'paths': [], 'extra': 1}, {'paths': []}, {'paths': 'derived/a'},
                {'paths': ['derived/a', 'derived/a']}, {'paths': ['derived/../a']},
                {'paths': ['reader-index/a']}, {'paths': [None]},
                {'paths': ['objects/a\\b']}, {'paths': ['objects/a\n']},
                {'paths': [f'objects/{n}' for n in range(1001)]})),
            {'scope': 'page-plan', 'resume_run': '{"paths":[],"paths":["derived/a"]}'},
            {'scope': 'page-plan', 'resume_run': '{"paths":[NaN]}'},
            *({'scope': 'page-apply', 'resume_run': json.dumps({**apply, key: value})}
              for key, values in (
                  ('plan_run', (0, -1, True, 1.5, '', '0', '01', '+1', '1.0', ' 1', '١', [], None)),
                  ('plan_sha256', ('a' * 63, 'a' * 65, 'A' * 64, 'g' * 64, 123, None)),
                  ('external_writers_stopped', (False, 'true', 1, None))) for value in values),
            {'scope': 'page-apply', 'resume_run': json.dumps({**apply, 'extra': 1})},
            {'scope': 'page-apply', 'resume_run': json.dumps({k: v for k, v in apply.items() if k != 'plan_run'})},
            *({'scope': 'page-apply', 'resume_run': json.dumps(apply), 'apply': value}
              for value in (False, 1, 'true')),
            *({'scope': scope, 'resume_run': config, **option}
              for scope, config in (('page-plan', plan), ('page-apply', json.dumps(apply)))
              for option in ({'limit': 1}, {'limit': -1}, {'limit': False},
                             {'isolated_callback': Mock()})),
            *({'scope': scope, 'path_prefix': value}
              for scope in ('retired-assets', 'unreferenced')
              for value in ('../pages/', '/pages/', 'pages/image', 'pages//image/', [])),
            *({'scope': scope, 'path_prefix': 'pages/image/', 'resume_run': config}
              for scope, config in (('page-plan', plan), ('page-apply', json.dumps(apply)))),
            *({'scope': 'retired-assets', **option}
              for option in ({'workers': 0}, {'workers': 9}, {'workers': True},
                             {'batch_size': 0}, {'batch_size': 1001}, {'batch_size': '500'})),
            {'scope': 'page-plan', 'resume_run': plan, 'workers': 8},
            {'scope': 'page-apply', 'resume_run': json.dumps(apply), 'batch_size': 1000},
            *({'scope': scope, **option}
              for scope in ('retired-catalog-snapshots', 'orphan-catalog-snapshots')
              for option in ({'limit': 1}, {'path_prefix': 'pages/image/'},
                             {'workers': 8}, {'batch_size': 1000})),
        ]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'journal.json'
            for options in cases:
                with self.subTest(options=options), patch.object(maintenance, 'recover') as recover, \
                     patch.object(maintenance, 'preflight') as preflight, \
                     patch.object(maintenance, 'api') as api, \
                     patch.object(maintenance, 'durable_store') as store:
                    with self.assertRaises(ValueError):
                        maintenance.run(path, **options)
                    recover.assert_not_called()
                    preflight.assert_not_called()
                    api.assert_not_called()
                    store.assert_not_called()
                    self.assertFalse(path.exists())

    @contextmanager
    def collector_window(self, *, conclusion='success', visible=True, dispatch_error=False):
        from scripts import reader_gc_chm_window
        blobs = {}
        class Store:
            def read_bytes(self, bucket, key):
                if (bucket, key) not in blobs:
                    raise FileNotFoundError(key)
                return blobs[bucket, key]
            def put_bytes(self, bucket, key, raw):
                blobs[bucket, key] = raw
        store = Store()
        state = {'active': True, 'visible': visible, 'dispatches': [], 'drained': False,
                 'collector_status': 'completed'}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'journal.json'
            def api(repo, request, *, method='GET', body=None):
                if request == 'actions/workflows/1':
                    return {'state': 'active' if state['active'] else 'disabled_manually'}
                if request.endswith('/disable'):
                    state['active'] = False
                    return {}
                if request.endswith('/enable'):
                    state['active'] = True
                    return {}
                if request == 'actions/workflows/reader-gc-collect.yml/dispatches':
                    self.assertEqual(method, 'POST')
                    self.assertFalse(state['active'])
                    self.assertTrue(state['drained'])
                    guard.assert_called_once_with(store)
                    self.assertEqual(json.loads(path.read_text())['collector_inputs'], body['inputs'])
                    self.assertTrue(json.loads(path.read_text())['dispatch_requested'])
                    state['dispatches'].append(body)
                    if dispatch_error:
                        raise maintenance.MaintenanceAPIError(repo, request, method, None)
                    return {}
                if request == 'actions/runs/123':
                    return {'id': 123, 'status': state['collector_status'], 'conclusion': conclusion}
                raise AssertionError((request, method))
            def pages(repo, request, field):
                if request == 'actions/runs?status=in_progress' and not state['drained']:
                    state['drained'] = True
                    return [{'path': '.github/workflows/pdf-account-worker.yml', 'status': 'in_progress'}]
                if request == 'actions/workflows/reader-gc-collect.yml/runs' and state['visible']:
                    return [{'id': 123, 'status': 'completed', 'conclusion': conclusion,
                             'display_title': json.loads(path.read_text())['maintenance_id']}]
                return []
            inventory = {'central/repo': {'permission': {}, 'workflows': [
                {'id': 1, 'state': 'active', 'path': '.github/workflows/pdf-account-worker.yml'}],
                'cancelled': []}}
            binding = {'version': 1, 'sha256': 'a' * 64, 'repositories': ['central/repo']}
            with patch.object(maintenance, 'load_config', return_value={'publisher_repository': 'central/repo'}), \
                 patch.object(maintenance, 'journal_binding', return_value=binding), \
                 patch.object(maintenance, 'preflight', return_value=inventory), \
                 patch.object(maintenance, 'durable_store', return_value=store), \
                 patch.object(maintenance, 'api', side_effect=api), \
                 patch.object(maintenance, 'pages', side_effect=pages), \
                 patch.object(maintenance.time, 'sleep'), \
                 patch.object(reader_gc_chm_window, 'require_clear') as guard:
                yield path, state

    def test_path_prefix_is_forwarded_and_scheduled_rejects_it(self):
        with self.collector_window() as (path, state):
            maintenance.run(path, scope='retired-assets', path_prefix='pages/image/',
                            preserve_queued_runs=True)
            saved = json.loads(path.read_text())
            self.assertEqual(saved['collector_inputs']['path_prefix'], 'pages/image/')
            self.assertEqual(state['dispatches'][0]['inputs']['path_prefix'], 'pages/image/')
            self.assertTrue(saved['restored'])
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'journal.json'
            with patch.object(maintenance, 'recover') as recover:
                with self.assertRaisesRegex(ValueError, 'scheduled collection'):
                    maintenance.run(path, scope='retired-assets', path_prefix='pages/image/', scheduled=True)
                recover.assert_not_called()
                self.assertFalse(path.exists())

    def test_deletion_workers_and_batch_size_are_forwarded_and_scheduled_rejects_them(self):
        with self.collector_window() as (path, state):
            maintenance.run(path, scope='retired-assets', workers=8, batch_size=1000,
                            preserve_queued_runs=True)
            saved = json.loads(path.read_text())
            self.assertEqual(saved['collector_inputs']['workers'], '8')
            self.assertEqual(saved['collector_inputs']['batch_size'], '1000')
            self.assertEqual(state['dispatches'][0]['inputs']['workers'], '8')
            self.assertEqual(state['dispatches'][0]['inputs']['batch_size'], '1000')
            self.assertTrue(saved['restored'])
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'journal.json'
            with patch.object(maintenance, 'recover') as recover:
                with self.assertRaisesRegex(ValueError, 'scheduled collection'):
                    maintenance.run(path, scope='retired-assets', workers=8, scheduled=True)
                recover.assert_not_called()
                self.assertFalse(path.exists())

    def test_snapshot_collection_scopes_are_forwarded(self):
        for scope in ('retired-catalog-snapshots', 'orphan-catalog-snapshots'):
            with self.subTest(scope=scope), self.collector_window() as (path, state):
                maintenance.run(path, scope=scope, preserve_queued_runs=True)
                saved = json.loads(path.read_text())
                self.assertEqual(saved['collector_inputs']['scope'], scope)
                self.assertEqual(state['dispatches'][0]['inputs']['scope'], scope)
                self.assertTrue(saved['restored'])

    def test_exact_scopes_forward_one_collector_and_restore(self):
        from scripts import reader_page_delete
        cases = [('page-plan', {'paths': ['objects/z', 'derived/a']}, 'false'),
                 *[('page-apply', {'plan_run': run, 'plan_sha256': 'a' * 64,
                                  'external_writers_stopped': True}, 'true') for run in ('123', 123)]]
        for scope, config, apply in cases:
            raw = json.dumps(config, indent=2)
            with self.subTest(scope=scope, config=config), self.collector_window() as (path, state), \
                 patch.object(reader_page_delete, 'validate_paths', wraps=reader_page_delete.validate_paths) as validate:
                maintenance.run(path, scope=scope, resume_run=raw, preserve_queued_runs=True)
                saved = json.loads(path.read_text())
                self.assertEqual(state['dispatches'], [{'ref': 'main', 'inputs': {
                    'apply': apply, 'grace_days': '0', 'scope': scope, 'reader_only': 'true',
                    'auto_resume': 'false', 'resume_run': raw, 'limit': '0',
                    'maintenance_id': saved['maintenance_id']}}])
                self.assertTrue(saved['collected'])
                self.assertTrue(saved['restored'])
                self.assertTrue(state['active'])
                if scope == 'page-plan':
                    validate.assert_called_once_with(config['paths'])
                else:
                    validate.assert_not_called()

    def test_normal_scopes_keep_existing_dispatch_inputs(self):
        for scope in ('unreferenced', 'retired-assets'):
            with self.subTest(scope=scope), self.collector_window() as (path, state):
                maintenance.run(path, scope=scope, limit=7, apply=False, preserve_queued_runs=True)
                saved = json.loads(path.read_text())
                self.assertEqual(state['dispatches'], [{'ref': 'main', 'inputs': {
                    'apply': 'false', 'grace_days': '0', 'scope': scope, 'reader_only': 'true',
                    'auto_resume': 'true', 'limit': '7', 'maintenance_id': saved['maintenance_id']}}])
                self.assertTrue(saved['restored'])
                self.assertTrue(state['active'])

    def test_scheduled_dispatch_is_exact_and_restores_producers(self):
        for options, apply in (({}, 'false'), ({'apply': True}, 'true')):
            with self.subTest(apply=apply), self.collector_window() as (path, state):
                maintenance.run(path, scheduled=True, preserve_queued_runs=True, **options)
                saved = json.loads(path.read_text())
                self.assertEqual(state['dispatches'], [{'ref': 'main', 'inputs': {
                    'apply': apply, 'grace_days': '1', 'scope': 'scheduled-retired-assets',
                    'reader_only': 'true', 'auto_resume': 'false', 'limit': '0', 'storage': 's3',
                    'maintenance_id': saved['maintenance_id']}}])
                self.assertTrue(saved['restored'])
                self.assertTrue(state['active'])

    def test_scheduled_rejects_manual_overrides_before_recovery(self):
        with patch.object(maintenance, 'recover') as recover:
            for args in ({'scope': 'page-plan'}, {'limit': 501}, {'apply': 'true'}, {'resume_run': '123'},
                         {'isolated_callback': Mock()}):
                with self.subTest(args=args), self.assertRaisesRegex(ValueError, 'overrides'):
                    maintenance.run(Path('unused'), scheduled=True, **args)
            recover.assert_not_called()

    def test_exact_collector_failure_restores_producers(self):
        with self.collector_window(conclusion='failure') as (path, state):
            with self.assertRaisesRegex(RuntimeError, 'collector failed'):
                maintenance.run(path, scope='page-plan', resume_run='{"paths":["derived/a"]}')
            self.assertEqual(len(state['dispatches']), 1)
            self.assertTrue(json.loads(path.read_text())['restored'])
            self.assertTrue(state['active'])

    def test_exact_unknown_dispatch_stays_isolated_until_terminal_readback(self):
        with self.collector_window(visible=False, dispatch_error=True) as (path, state):
            with self.assertRaisesRegex(RuntimeError, 'dispatch outcome unknown'):
                maintenance.run(path, scope='page-apply', resume_run=json.dumps({
                    'plan_run': '123', 'plan_sha256': 'a' * 64, 'external_writers_stopped': True}))
            with self.assertRaisesRegex(RuntimeError, 'dispatch outcome unknown'):
                maintenance.restore(path)
            self.assertFalse(state['active'])
            self.assertFalse(json.loads(path.read_text()).get('restored'))
            state['visible'] = True
            state['collector_status'] = 'in_progress'
            with self.assertRaisesRegex(RuntimeError, 'collector still active'):
                maintenance.restore(path)
            self.assertFalse(state['active'])
            state['collector_status'] = 'completed'
            maintenance.restore(path)
            self.assertTrue(state['active'])
            self.assertTrue(json.loads(path.read_text())['restored'])
            self.assertEqual(len(state['dispatches']), 1)

    def test_dispatch_post_timeout_is_not_retried(self):
        import subprocess
        with patch.object(maintenance, 'token_for', return_value='offline'), \
             patch.object(maintenance.subprocess, 'run', side_effect=subprocess.TimeoutExpired('gh', 120)) as post, \
             patch.object(maintenance.time, 'sleep') as sleep:
            with self.assertRaises(maintenance.MaintenanceAPIError):
                maintenance.api('central/repo', 'actions/workflows/reader-gc-collect.yml/dispatches',
                                method='POST', body={'ref': 'main'})
            post.assert_called_once()
            sleep.assert_not_called()

    def test_isolated_callback_restores_producers_and_does_not_dispatch_collector(self):
        state = {'active': True}
        events = []
        def api(repo, path, *, method='GET', body=None):
            events.append((repo, path, method))
            if path == 'actions/workflows/1':
                return {'state': 'active' if state['active'] else 'disabled_manually'}
            if path.endswith('/disable'):
                state['active'] = False
                return {}
            if path.endswith('/enable'):
                state['active'] = True
                return {}
            raise AssertionError(path)
        def pages(repo, path, field):
            if path == 'actions/workflows':
                return [{'id': 1, 'state': 'active', 'path': '.github/workflows/pdf-account-worker.yml'}]
            return []
        callback = []
        def isolated(snapshot):
            self.assertFalse(state['active'])
            callback.append(snapshot['maintenance_id'])
            return 'done'
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(maintenance, 'producer_repositories', return_value=['central/repo']), \
                patch.object(maintenance, 'load_config', return_value={'publisher_repository': 'central/repo'}), \
                patch.object(maintenance, 'pages', side_effect=pages), \
                patch.object(maintenance, 'api', side_effect=api):
            journal = Path(directory) / 'journal.json'
            self.assertEqual(maintenance.run(journal, isolated_callback=isolated), 'done')
            self.assertTrue(json.loads(journal.read_text())['restored'])
        self.assertTrue(state['active'])
        self.assertEqual(len(callback), 1)
        self.assertFalse(any(path.endswith('/dispatches') for _, path, _ in events))

    def test_isolated_callback_failure_also_restores_producers(self):
        state = {'active': True}
        def api(repo, path, *, method='GET', body=None):
            if path == 'actions/workflows/1':
                return {'state': 'active' if state['active'] else 'disabled_manually'}
            if path.endswith('/disable'):state['active'] = False;return {}
            if path.endswith('/enable'):state['active'] = True;return {}
            raise AssertionError(path)
        def pages(repo, path, field):
            return ([{'id': 1, 'state': 'active', 'path': '.github/workflows/pdf-account-worker.yml'}]
                    if path == 'actions/workflows' else [])
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(maintenance, 'producer_repositories', return_value=['central/repo']), \
                patch.object(maintenance, 'load_config', return_value={'publisher_repository': 'central/repo'}), \
                patch.object(maintenance, 'pages', side_effect=pages), \
                patch.object(maintenance, 'api', side_effect=api):
            journal = Path(directory) / 'journal.json'
            with self.assertRaisesRegex(RuntimeError, 'callback failure'):
                maintenance.run(journal, isolated_callback=lambda _: (_ for _ in ()).throw(RuntimeError('callback failure')))
            self.assertTrue(json.loads(journal.read_text())['restored'])
        self.assertTrue(state['active'])

    def test_mutating_callback_failure_keeps_producers_isolated_until_recovery(self):
        state={'active':True}
        def api(repo,path,*,method='GET',body=None):
            if path=='actions/workflows/1':return {'state':'active' if state['active'] else 'disabled_manually'}
            if path.endswith('/disable'):state['active']=False;return {}
            if path.endswith('/enable'):state['active']=True;return {}
            raise AssertionError(path)
        def pages(repo,path,field):
            return ([{'id':1,'state':'active','path':'.github/workflows/pdf-account-worker.yml'}]
                    if path=='actions/workflows' else [])
        def partial(snapshot):
            snapshot['callback_mutation_started']=True
            raise ValueError('partial update')
        with tempfile.TemporaryDirectory() as directory, \
             patch.dict(os.environ,{'GITHUB_RUN_ID':'123'}), \
             patch.object(maintenance,'producer_repositories',return_value=['central/repo']), \
             patch.object(maintenance,'load_config',return_value={'publisher_repository':'central/repo'}), \
             patch.object(maintenance,'pages',side_effect=pages), patch.object(maintenance,'api',side_effect=api):
            path=Path(directory)/'journal.json'
            with self.assertRaisesRegex(RuntimeError,'producers remain isolated'):
                maintenance.run(path,isolated_callback=partial,require_callback_commit=True)
            journal=json.loads(path.read_text())
            self.assertTrue(journal['callback_recovery_required'])
            self.assertFalse(state['active'])
            with self.assertRaisesRegex(RuntimeError,'recovery is required'):
                maintenance.restore(path)
            self.assertFalse(state['active'])

    def test_recovery_cannot_restore_an_active_guarded_callback(self):
        class Store:
            def read_bytes(self,bucket,path):
                return json.dumps({'version':1,'kind':'reader-maintenance-journal',
                    'repositories':{},'callback_owner_run_id':'123'}).encode()
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(maintenance,'durable_store',return_value=Store()), \
             patch.object(maintenance,'load_config',return_value={'publisher_repository':'central/repo'}), \
             patch.object(maintenance,'api',return_value={'status':'in_progress'}), \
             patch.object(maintenance,'restore',side_effect=AssertionError('must not restore')):
            with self.assertRaisesRegex(RuntimeError,'still active'):
                maintenance.recover(Path(directory)/'journal.json')

    def test_guarded_restore_uses_newer_durable_mutation_state(self):
        local={'version':1,'kind':'reader-maintenance-journal','maintenance_id':'window',
               'callback_owner_run_id':'123','repositories':{}}
        current={**local,'callback_mutation_started':True,'callback_recovery_required':True}
        class Store:
            def read_bytes(self,bucket,path):return json.dumps(current).encode()
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(maintenance,'durable_store',return_value=Store()), \
             patch.object(maintenance,'workflow_state',side_effect=AssertionError('must remain isolated')):
            path=Path(directory)/'journal.json';path.write_text(json.dumps(local))
            with self.assertRaisesRegex(RuntimeError,'callback recovery is required'):
                maintenance.restore(path,expected_owner='123')
            self.assertTrue(json.loads(path.read_text())['callback_mutation_started'])

    def test_unguarded_restore_uses_newer_durable_recovery_state(self):
        local = {'version': 1, 'kind': 'reader-maintenance-journal', 'maintenance_id': 'window',
                 'repositories': {'central/repo': {'workflows': [{'id': 1, 'state': 'active'}], 'cancelled': []}}}
        current = {**local, 'callback_mutation_started': True, 'callback_recovery_required': True}
        class Store:
            def read_bytes(self, bucket, path):
                return json.dumps(current).encode()
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(maintenance, 'durable_store', return_value=Store()), \
             patch.object(maintenance, 'workflow_state') as enable, \
             patch.object(maintenance, 'journal') as save:
            path = Path(directory) / 'journal.json'
            path.write_text(json.dumps(local))
            with self.assertRaisesRegex(RuntimeError, 'callback recovery is required'):
                maintenance.restore(path)
            self.assertTrue(json.loads(path.read_text())['callback_recovery_required'])
            enable.assert_not_called()
            save.assert_not_called()

    def test_unguarded_stale_window_cannot_restore_or_overwrite_current(self):
        local = {'version': 1, 'kind': 'reader-maintenance-journal', 'maintenance_id': 'old', 'repositories': {}}
        current = {**local, 'maintenance_id': 'new', 'callback_recovery_required': True}
        class Store:
            def read_bytes(self, bucket, path):
                return json.dumps(current).encode()
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(maintenance, 'durable_store', return_value=Store()), \
             patch.object(maintenance, 'workflow_state') as enable, \
             patch.object(maintenance, 'journal') as save:
            path = Path(directory) / 'journal.json'
            path.write_text(json.dumps(local))
            with self.assertRaisesRegex(RuntimeError, 'does not match the durable maintenance window'):
                maintenance.restore(path)
            self.assertEqual(json.loads(path.read_text()), local)
            enable.assert_not_called()
            save.assert_not_called()

    def test_unguarded_restore_requires_readable_valid_durable_journal(self):
        local = {'version': 1, 'kind': 'reader-maintenance-journal', 'maintenance_id': 'window', 'repositories': {}}
        for value in (FileNotFoundError('missing'), b'not-json', b'[]'):
            with self.subTest(value=value), tempfile.TemporaryDirectory() as directory:
                class Store:
                    def read_bytes(self, bucket, path):
                        if isinstance(value, Exception):
                            raise value
                        return value
                path = Path(directory) / 'journal.json'
                path.write_text(json.dumps(local))
                with patch.object(maintenance, 'durable_store', return_value=Store()), \
                     patch.object(maintenance, 'journal') as save:
                    with self.assertRaises(RuntimeError):
                        maintenance.restore(path)
                    save.assert_not_called()

    def test_unguarded_restore_uses_matching_latest_repository_snapshot(self):
        local = {'version': 1, 'kind': 'reader-maintenance-journal', 'maintenance_id': 'window', 'repositories': {}}
        current = {**local, 'repositories': {'central/repo': {'permission_changed': False, 'workflows': [
            {'id': 1, 'path': '.github/workflows/pdf-account-worker.yml', 'state': 'active'}], 'cancelled': []}}}
        class Store:
            def read_bytes(self, bucket, path):
                return json.dumps(current).encode()
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(maintenance, 'durable_store', return_value=Store()), \
             patch.object(maintenance, 'journal'), patch.object(maintenance, 'kick_restored'), \
             patch.object(maintenance, 'workflow_state') as enable:
            path = Path(directory) / 'journal.json'
            path.write_text(json.dumps(local))
            maintenance.restore(path)
            enable.assert_called_once_with('central/repo', current['repositories']['central/repo']['workflows'][0], True)

    def test_unguarded_restore_cannot_resume_a_different_active_callback_owner(self):
        state = {'version': 1, 'kind': 'reader-maintenance-journal', 'maintenance_id': 'window',
                 'callback_owner_run_id': '123', 'repositories': {}}
        class Store:
            def read_bytes(self, bucket, path):
                return json.dumps(state).encode()
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {'GITHUB_RUN_ID': '456'}), \
             patch.object(maintenance, 'durable_store', return_value=Store()), \
             patch.object(maintenance, 'load_config', return_value={'publisher_repository': 'central/repo'}), \
             patch.object(maintenance, 'api', return_value={'id': 123, 'status': 'in_progress'}), \
             patch.object(maintenance, 'workflow_state') as enable, \
             patch.object(maintenance, 'journal') as save:
            path = Path(directory) / 'journal.json'
            path.write_text(json.dumps(state))
            with self.assertRaisesRegex(RuntimeError, 'owner is still active'):
                maintenance.restore(path)
            enable.assert_not_called()
            save.assert_not_called()

    def test_guarded_restore_rejects_foreign_or_missing_durable_owner(self):
        local={'version':1,'kind':'reader-maintenance-journal','maintenance_id':'window',
               'callback_owner_run_id':'123','repositories':{}}
        class Store:
            def read_bytes(self,bucket,path):
                return json.dumps({**local,'maintenance_id':'foreign'}).encode()
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'journal.json';path.write_text(json.dumps(local))
            with patch.object(maintenance,'durable_store',return_value=Store()):
                with self.assertRaisesRegex(RuntimeError,'does not own'):
                    maintenance.restore(path,expected_owner='123')
            with patch.object(maintenance,'durable_store',return_value=None):
                with self.assertRaisesRegex(RuntimeError,'durable owner'):
                    maintenance.restore(path,expected_owner='123')
            self.assertEqual(json.loads(path.read_text()),local)
            with self.assertRaisesRegex(RuntimeError,'requires its owner'):
                maintenance.restore(path,expected_maintenance_id='a'*32)
            with self.assertRaisesRegex(RuntimeError,'requires its local journal'):
                maintenance.restore(Path(directory)/'missing.json',expected_owner='123')

    def test_guarded_restore_rejects_malformed_durable_cursor_before_mutation(self):
        local = {'version': 1, 'kind': 'reader-maintenance-journal', 'maintenance_id': 'a' * 32,
                 'callback_owner_run_id': '123', 'repositories': {}}
        for raw in (b'not-json', b'[]', b'null'):
            with self.subTest(raw=raw), tempfile.TemporaryDirectory() as directory:
                class Store:
                    def read_bytes(self, bucket, path):
                        return raw
                path = Path(directory) / 'journal.json'
                path.write_text(json.dumps(local))
                with patch.object(maintenance, 'durable_store', return_value=Store()), \
                     patch.object(maintenance, 'workflow_state') as enable, \
                     patch.object(maintenance, 'journal') as save:
                    with self.assertRaisesRegex(RuntimeError, 'readable durable journal'):
                        maintenance.restore(path, expected_owner='123', expected_maintenance_id='a' * 32)
                    enable.assert_not_called()
                    save.assert_not_called()

    def test_guarded_restore_uses_latest_safe_state_and_is_idempotent(self):
        local={'version':1,'kind':'reader-maintenance-journal','maintenance_id':'window',
               'callback_owner_run_id':'123','repositories':{}}
        current={**local,'repositories':{'central/repo':{'permission_changed':False,'workflows':[
            {'id':1,'path':'.github/workflows/pdf-account-worker.yml','state':'active'}],
            'cancelled':[]}}}
        class Store:
            def read_bytes(self,bucket,path):return json.dumps(current).encode()
        events=[]
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(maintenance,'durable_store',return_value=Store()), \
             patch.dict(os.environ, {'GITHUB_RUN_ID':'123'}), \
             patch.object(maintenance,'journal'), patch.object(maintenance,'kick_restored'), \
             patch.object(maintenance,'workflow_state',side_effect=lambda *args:events.append(args)):
            path=Path(directory)/'journal.json';path.write_text(json.dumps(local))
            maintenance.restore(path,expected_owner='123')
            self.assertEqual(len(events),1)
            current['restored']=True
            maintenance.restore(path,expected_owner='123')
            self.assertEqual(len(events),1)

    def test_guarded_restore_requires_expected_maintenance_window_when_given(self):
        local={'version':1,'kind':'reader-maintenance-journal','maintenance_id':'a'*32,
               'callback_owner_run_id':'123','repositories':{}}
        class Store:
            def read_bytes(self,bucket,path):return json.dumps(local).encode()
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(maintenance,'durable_store',return_value=Store()), \
             patch.dict(os.environ, {'GITHUB_RUN_ID':'123'}), \
             patch.object(maintenance,'journal'), patch.object(maintenance,'kick_restored'):
            path=Path(directory)/'journal.json';path.write_text(json.dumps(local))
            with self.assertRaisesRegex(RuntimeError,'expected maintenance window'):
                maintenance.restore(path,expected_owner='123',expected_maintenance_id='b'*32)
            maintenance.restore(path,expected_owner='123',expected_maintenance_id='a'*32)

    def test_other_maintenance_cannot_restore_a_committed_staged_callback(self):
        state={'version':1,'kind':'reader-maintenance-journal','repositories':{},
               'maintenance_id':'a'*32,'callback_owner_run_id':'123','callback_mutation_started':True,
               'callback_handoff_stage':'references-retired','callback_plan_sha256':'a'*64,
               'callback_committed':True,'callback_recovery_required':False}
        class Store:
            def read_bytes(self,bucket,path):return json.dumps(state).encode()
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(maintenance,'durable_store',return_value=Store()), \
             patch.object(maintenance,'restore',side_effect=AssertionError('must not restore')):
            with self.assertRaisesRegex(RuntimeError,'own verified final restoration'):
                maintenance.recover(Path(directory)/'journal.json')
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ,{'GITHUB_RUN_ID':'other'}):
            path=Path(directory)/'journal.json';path.write_text(json.dumps(state))
            with self.assertRaisesRegex(RuntimeError,'verified Actions owner'):
                maintenance.restore(path)

    def test_staged_callback_yields_without_restoring_and_persists_its_owner(self):
        active={'value':True}
        def api(repo,path,*,method='GET',body=None):
            if path=='actions/workflows/1':return {'state':'active' if active['value'] else 'disabled_manually'}
            if path.endswith('/disable'):active['value']=False;return {}
            if path.endswith('/enable'):active['value']=True;return {}
            raise AssertionError(path)
        def pages(repo,path,field):
            return ([{'id':1,'state':'active','path':'.github/workflows/pdf-account-worker.yml'}]
                    if path=='actions/workflows' else [])
        def callback(state):
            state.update(callback_mutation_started=True,callback_recovery_required=True,
                         callback_handoff_ready=True,callback_handoff_stage='references-retired',
                         callback_handoff_owner_run_id='123')
            return {'phase':'handoff-complete','handoff_complete':True}
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ,{'GITHUB_RUN_ID':'123'}), \
             patch.object(maintenance,'producer_repositories',return_value=['central/repo']), \
             patch.object(maintenance,'load_config',return_value={'publisher_repository':'central/repo'}), \
             patch.object(maintenance,'pages',side_effect=pages), patch.object(maintenance,'api',side_effect=api):
            path=Path(directory)/'journal.json'
            result=maintenance.run(path,isolated_callback=callback,require_callback_commit=True,
                                   allow_staged_handoff=True,preserve_queued_runs=True)
            self.assertEqual(result['phase'],'handoff-complete')
            self.assertFalse(active['value'])
            saved=json.loads(path.read_text())
            self.assertTrue(saved['callback_handoff_ready'])
            self.assertTrue(saved['callback_recovery_required'])
            with self.assertRaisesRegex(RuntimeError,'recovery is required'):
                maintenance.restore(path)

    def test_staged_callback_exception_never_counts_as_a_clean_handoff(self):
        active={'value':True}
        def api(repo,path,*,method='GET',body=None):
            if path=='actions/workflows/1':return {'state':'active' if active['value'] else 'disabled_manually'}
            if path.endswith('/disable'):active['value']=False;return {}
            if path.endswith('/enable'):active['value']=True;return {}
            raise AssertionError(path)
        def pages(repo,path,field):
            return ([{'id':1,'state':'active','path':'.github/workflows/pdf-account-worker.yml'}]
                    if path=='actions/workflows' else [])
        def callback(state):
            state.update(callback_mutation_started=True,callback_recovery_required=True,
                         callback_handoff_ready=True,callback_handoff_stage='references-retired',
                         callback_handoff_owner_run_id='123')
            raise ValueError('failed after handoff marker')
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ,{'GITHUB_RUN_ID':'123'}), \
             patch.object(maintenance,'producer_repositories',return_value=['central/repo']), \
             patch.object(maintenance,'load_config',return_value={'publisher_repository':'central/repo'}), \
             patch.object(maintenance,'pages',side_effect=pages), patch.object(maintenance,'api',side_effect=api):
            with self.assertRaisesRegex(RuntimeError,'producers remain isolated'):
                maintenance.run(Path(directory)/'journal.json',isolated_callback=callback,
                                require_callback_commit=True,allow_staged_handoff=True)
            self.assertFalse(active['value'])

    def test_bounded_window_preserves_queued_producer_work(self):
        state = {'active': True}
        calls = []
        def api(repo, path, *, method='GET', body=None):
            calls.append((path, method))
            if path == 'actions/workflows/1':
                return {'state': 'active' if state['active'] else 'disabled_manually'}
            if path.endswith('/disable'):
                state['active'] = False
                return {}
            if path.endswith('/enable'):
                state['active'] = True
                return {}
            raise AssertionError(path)
        def pages(repo, path, field):
            if path == 'actions/workflows':
                return [{'id': 1, 'state': 'active', 'path': '.github/workflows/pdf-account-worker.yml'}]
            if path == 'actions/runs?status=queued':
                return [{'id': 9, 'status': 'queued', 'path': '.github/workflows/reader-v3-publish.yml'}]
            return []
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(maintenance, 'producer_repositories', return_value=['central/repo']), \
                patch.object(maintenance, 'load_config', return_value={'publisher_repository': 'central/repo'}), \
                patch.object(maintenance, 'pages', side_effect=pages), patch.object(maintenance, 'api', side_effect=api):
            path = Path(directory) / 'journal.json'
            result = maintenance.run(path, isolated_callback=lambda _: 'done', preserve_queued_runs=True)
            self.assertEqual(result, 'done')
            self.assertTrue(json.loads(path.read_text())['restored'])
        self.assertFalse(any(path.endswith('/cancel') for path, method in calls))

    def test_preflight_only_restore_performs_no_mutation(self):
        with tempfile.TemporaryDirectory() as directory:
            journal = Path(directory) / 'preflight.json'
            journal.write_text(json.dumps({'preflight_only': True, 'repositories': {}}))
            with patch.object(maintenance, 'api', side_effect=AssertionError('remote API accessed')), \
                    patch.object(maintenance, 'durable_store', side_effect=AssertionError('durable store accessed')):
                maintenance.restore(journal)

    def test_suppressed_resume_never_dispatches_new_ocr_tasks(self):
        state = {'repositories': {'central/repo': {'workflows': [
            {'path': '.github/workflows/reader-v3-publish.yml', 'state': 'active'},
            {'path': '.github/workflows/pdf-lane-watchdog.yml', 'state': 'active'}]}},
            'resumption_dispatches': {'pdf-lane-watchdog.yml': 'suppressed', 'reader-v3-publish.yml': 'suppressed'}}
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(maintenance, 'api', side_effect=AssertionError('unexpected dispatch')):
            maintenance.kick_restored(Path(directory) / 'journal.json', state)

    def test_restore_never_restarts_retired_ocr_matrix_without_suppression_flag(self):
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(maintenance, 'api', side_effect=AssertionError('unexpected dispatch')):
            path=Path(directory)/'journal.json'
            state={'repositories': {}}
            maintenance.kick_restored(path,state)
            self.assertEqual(state['resumption_dispatches'],
                             {'pdf-lane-watchdog.yml':'retired','reader-v3-publish.yml':'retired'})

    def test_failure_after_disabling_producers_restores_prior_permissions(self):
        permissions = {"enabled": True, "allowed_actions": "all"}
        workflow = {"state": "active"}
        events = []
        mutations = {"disable": 0}

        def api(repo, path, *, method="GET", body=None):
            events.append((path, method, body))
            if path == "actions/permissions":
                return dict(permissions)
            if path == "actions/workflows/1":
                return dict(workflow)
            if path == "actions/runs/9":
                return {"id": 9, "status": "completed", "conclusion": "cancelled", "run_attempt": 1}
            if "/attempts/" in path:
                return {"id": 9, "status": "queued", "run_attempt": 1}
            if path.endswith("/rerun"):
                return {}
            if path.endswith("/disable"):
                workflow["state"] = "disabled_manually"
                return {}
            if path.endswith("/enable"):
                workflow["state"] = "active"
                return {}
            raise AssertionError(path)

        # Producer disabling succeeds, then the queued-run cancellation fails.
        # The journaled workflow state must still be restored.
        def cancel_raises(repo, path, *, method="GET", body=None):
            if path.endswith("/cancel"):
                mutations["disable"] += 1
                raise RuntimeError("failed mutation")
            return api(repo, path, method=method, body=body)

        with tempfile.TemporaryDirectory() as directory, \
                patch.object(maintenance, "producer_repositories", return_value=["central/repo"]), \
                patch.object(maintenance, "load_config", return_value={"publisher_repository": "central/repo"}), \
                patch.object(maintenance, "pages", side_effect=self.pages), \
                patch.object(maintenance, "api", side_effect=cancel_raises):
            path = Path(directory) / "journal.json"
            with self.assertRaises(RuntimeError):
                maintenance.run(path)
            state = json.loads(path.read_text())
            self.assertTrue(state["restored"])
            self.assertIn(("actions/workflows/1/enable", "PUT", None), events)
            self.assertFalse(state["restored"] is None)

    @staticmethod
    def pages(repo, path, field):
        if path == "actions/workflows":
            return [{"id": 1, "state": "active", "path": ".github/workflows/pdf-account-worker.yml"}]
        if path == "actions/runs?status=queued":
            return [{"id": 9, "status": "queued", "path": ".github/workflows/pdf-account-worker.yml"}]
        return []

    def test_restoration_skips_a_workflow_that_is_already_active(self):
        events = []

        def api(repo, path, *, method="GET", body=None):
            events.append((path, method))
            if path == "actions/permissions":
                return {"enabled": True}
            if path == "actions/workflows/1":
                return {"state": "active"}
            raise AssertionError(path)

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "journal.json"
            maintenance.journal(path, {"repositories": {"owner/repo": {
                "permission": {"enabled": True},
                "workflows": [{"id": 1, "state": "active"}], "cancelled": []}}})
            with patch.object(maintenance, "api", side_effect=api), \
                    patch.object(maintenance, "load_config",
                                 return_value={"publisher_repository": "central/repo"}):
                maintenance.restore(path)
            self.assertNotIn(("actions/workflows/1/enable", "PUT"), events)
            self.assertTrue(json.loads(path.read_text())["restored"])

    def test_preflight_fails_before_isolation_without_exposing_tokens(self):
        def api(repo, path, *, method="GET", body=None):
            if repo == "owner/denied":
                raise maintenance.MaintenanceAPIError(repo, path, method, 403)
            return {"enabled": True} if path == "actions/permissions" else {}

        with patch.object(maintenance, "producer_repositories",
                          return_value=["owner/ok", "owner/denied"]), \
                patch.object(maintenance, "pages",
                             return_value=[{"id": 1, "state": "active",
                                            "path": ".github/workflows/pdf-account-worker.yml"},
                                           {"id": 2, "state": "active",
                                            "path": ".github/workflows/reader-assets.yml"}]), \
                patch.object(maintenance, "api", side_effect=api):
            with self.assertRaisesRegex(RuntimeError, "preflight failed for 1") as caught:
                maintenance.preflight()
        self.assertIn("403", str(caught.exception))
        # No credential material may appear in a failure intended for logs.
        self.assertNotIn("ghp_", str(caught.exception))

    def test_scheduled_collection_checks_chm_guard_before_dispatch(self):
        from scripts import reader_gc_chm_window
        store = Mock()
        calls = []
        def api(repo, path, *, method='GET', body=None):
            calls.append((path, method))
            if path == 'actions/workflows/1':
                return {'state': 'disabled_manually'}
            if path.endswith('/enable'):
                return {}
            raise AssertionError('unexpected API operation: ' + path)
        inventory = {'central/repo': {'permission': {}, 'workflows': [], 'cancelled': []}}
        binding = {'version': 1, 'sha256': 'a' * 64, 'repositories': ['central/repo']}
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(maintenance, 'load_config', return_value={'publisher_repository': 'central/repo'}), \
             patch.object(maintenance, 'journal_binding', return_value=binding), \
             patch.object(maintenance, 'recover'), patch.object(maintenance, 'preflight', return_value=inventory), \
             patch.object(maintenance, 'pages', return_value=[]), patch.object(maintenance, 'api', side_effect=api), \
             patch.object(maintenance, 'durable_store', return_value=store), \
             patch.object(maintenance, 'journal'), patch.object(maintenance, 'restore') as restore, \
             patch.object(reader_gc_chm_window, 'require_clear', side_effect=RuntimeError('CHM not released')) as guard:
            with self.assertRaisesRegex(RuntimeError, 'CHM not released'):
                maintenance.run(Path(directory) / 'state.json', preserve_queued_runs=True)
        guard.assert_called_once_with(store)
        restore.assert_called_once()
        self.assertFalse(any(path.endswith('/dispatches') for path, _ in calls))

    def test_disabling_repository_actions_omits_allowed_actions(self):
        state = {"enabled": True, "allowed_actions": "all"}
        writes = []

        def api(repo, path, *, method="GET", body=None):
            if path != "actions/permissions":
                raise AssertionError(path)
            if method == "GET":
                return dict(state)
            writes.append(body)
            state.clear()
            state.update(body)
            return {}

        with patch.object(maintenance, "api", side_effect=api):
            maintenance.permissions("owner/repo", {
                "enabled": False, "allowed_actions": "all"})
        self.assertEqual(writes, [{"enabled": False}])
        self.assertFalse(state["enabled"])

    def test_successful_policy_put_waits_for_stale_reads_without_repeating_mutation(self):
        reads=iter([{'enabled':True},{'enabled':True},{'enabled':True},{'enabled':False}])
        writes=[]
        def api(repo,path,*,method='GET',body=None):
            if method=='GET':return next(reads)
            writes.append(body);return {}
        with patch.object(maintenance,'api',side_effect=api),patch.object(maintenance.time,'sleep') as sleep:
            maintenance.permissions('owner/repo',{'enabled':False,'allowed_actions':'all'})
        self.assertEqual(writes,[{'enabled':False}])
        self.assertEqual([c.args[0] for c in sleep.call_args_list],[1,2])

    def test_successful_policy_put_that_never_converges_cannot_establish_isolation(self):
        writes=[]
        def api(repo,path,*,method='GET',body=None):
            if method=='PUT':writes.append(body)
            return {'enabled':True}
        with patch.object(maintenance,'api',side_effect=api),patch.object(maintenance.time,'sleep'):
            with self.assertRaisesRegex(RuntimeError,'owner/repo:actions/permissions'):
                maintenance.permissions('owner/repo',{'enabled':False})
        self.assertEqual(writes,[{'enabled':False}])

    def test_ambiguous_put_converges_by_reads_before_any_retry(self):
        reads=iter([{'enabled':True},{'enabled':True},{'enabled':False}]);writes=[]
        def api(repo,path,*,method='GET',body=None):
            if method=='GET':return next(reads)
            writes.append(body)
            raise maintenance.MaintenanceAPIError(repo,path,method,504)
        with patch.object(maintenance,'api',side_effect=api),patch.object(maintenance.time,'sleep'):
            maintenance.permissions('owner/repo',{'enabled':False})
        self.assertEqual(writes,[{'enabled':False}])

    def test_workflow_disable_and_restore_wait_for_readback_without_duplicate_put(self):
        for enabled,before,after in [(False,'active','disabled_manually'),(True,'disabled_manually','active')]:
            reads=iter([{'state':before},{'state':before},{'state':after}]);writes=[]
            def api(repo,path,*,method='GET',body=None):
                if method=='GET':return next(reads)
                writes.append(path);return {}
            with self.subTest(enabled=enabled),patch.object(maintenance,'api',side_effect=api), \
                    patch.object(maintenance.time,'sleep'):
                maintenance.workflow_state('owner/repo',{'id':1},enabled)
            self.assertEqual(writes,['actions/workflows/1/'+('enable' if enabled else 'disable')])

    def test_unconfirmed_policy_readback_restores_journal_without_dispatching_collector(self):
        writes=[]
        def api(repo,path,*,method='GET',body=None):
            if path=='actions/permissions':
                if method=='PUT':writes.append(body)
                return {'enabled':True,'allowed_actions':'all'}
            raise AssertionError('Unconfirmed isolation must never dispatch: '+path)
        inventory={'owner/repo':{'permission':{'enabled':True,'allowed_actions':'all'},
            'workflows':[],'cancelled':[]}}
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(maintenance,'preflight',return_value=inventory), \
                patch.object(maintenance,'pages',return_value=[]), \
                patch.object(maintenance,'load_config',return_value={'publisher_repository':'central/repo'}), \
                patch.object(maintenance,'api',side_effect=api), \
                patch.object(maintenance,'kick_restored'),patch.object(maintenance.time,'sleep'):
            path=Path(directory)/'journal.json'
            with self.assertRaisesRegex(RuntimeError,'readback mismatch'):
                maintenance.run(path,apply=False)
            state=json.loads(path.read_text())
        self.assertTrue(state['restored'])
        self.assertEqual(state['restore_errors'],[])
        self.assertNotIn('dispatch_requested',state)
        self.assertEqual(writes,[{'enabled':False}])

    def test_restore_retries_unconfirmed_idempotent_policy_and_preserves_original_error(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'journal.json'
            maintenance.journal(path,{'repositories':{'owner/repo':{
                'permission_changed':True,'permission':{'enabled':True},'workflows':[],'cancelled':[]}}})
            error=maintenance.MaintenanceReadbackError('owner/repo','actions/permissions','maintenance state mutation')
            with patch.object(maintenance,'permissions',side_effect=[error,None]) as permissions, \
                    patch.object(maintenance,'kick_restored') as kick,patch.object(maintenance.time,'sleep'):
                maintenance.restore(path)
            state=json.loads(path.read_text())
            self.assertEqual(permissions.call_count,2)
            self.assertTrue(state['restored'])
            self.assertEqual(state['restore_errors'],[])
            self.assertEqual(len(state['restore_attempt_errors']),1)
            self.assertEqual(state['restore_attempt_errors'][0]['stage'],'permissions')
            self.assertEqual(state['restore_attempt_errors'][0]['error'],'MaintenanceReadbackError')
            self.assertTrue(state['restore_attempt_errors'][0]['retryable'])
            kick.assert_called_once()

    def test_restore_failed_all_attempts_keeps_history_after_explicit_recovery(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'journal.json'
            maintenance.journal(path,{'repositories':{'owner/repo':{
                'permission_changed':True,'permission':{'enabled':True},'workflows':[],'cancelled':[]}}})
            error=maintenance.MaintenanceAPIError('owner/repo','actions/permissions','GET',503)
            with patch.object(maintenance,'permissions',side_effect=error) as permissions, \
                    patch.object(maintenance,'kick_restored') as kick,patch.object(maintenance.time,'sleep'):
                with self.assertRaisesRegex(RuntimeError,'restoration requires recovery'):
                    maintenance.restore(path)
            failed=json.loads(path.read_text())
            self.assertEqual(permissions.call_count,3)
            self.assertFalse(failed['restored'])
            self.assertEqual(len(failed['restore_attempt_errors']),3)
            self.assertEqual(failed['restore_errors'][0]['status'],503)
            kick.assert_not_called()
            with patch.object(maintenance,'permissions'),patch.object(maintenance,'kick_restored'):
                maintenance.restore(path)
            recovered=json.loads(path.read_text())
            self.assertTrue(recovered['restored'])
            self.assertEqual(recovered['restore_errors'],[])
            self.assertEqual(recovered['restore_attempt_errors'],failed['restore_attempt_errors'])

    def test_restore_permission_denial_is_not_retried_or_exposed_as_credential_text(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'journal.json'
            maintenance.journal(path,{'repositories':{'owner/repo':{
                'permission_changed':True,'permission':{'enabled':True},'workflows':[],'cancelled':[]}}})
            error=maintenance.MaintenanceAPIError('owner/repo','actions/permissions','PUT',403)
            with patch.object(maintenance,'permissions',side_effect=error) as permissions, \
                    patch.object(maintenance,'kick_restored') as kick,patch.object(maintenance.time,'sleep'):
                with self.assertRaisesRegex(RuntimeError,'restoration requires recovery'):
                    maintenance.restore(path)
            value=json.loads(path.read_text())
            self.assertEqual(permissions.call_count,1)
            self.assertFalse(value['restore_attempt_errors'][0]['retryable'])
            self.assertEqual(value['restore_errors'][0]['status'],403)
            kick.assert_not_called()

    def test_repository_permission_denial_is_best_effort(self):
        record = {"permission": {"enabled": True, "allowed_actions": "all"}}
        denied = maintenance.MaintenanceAPIError(
            "owner/repo", "actions/permissions", "PUT", 403)
        with patch.object(maintenance, "permissions", side_effect=denied):
            self.assertFalse(maintenance.disable_actions("owner/repo", record))
        self.assertEqual(record["permission_denied"], 403)
        self.assertNotIn("permission_changed", record)

    def test_repository_permission_server_error_is_not_ignored(self):
        record = {"permission": {"enabled": True}}
        failed = maintenance.MaintenanceAPIError(
            "owner/repo", "actions/permissions", "PUT", 500)
        with patch.object(maintenance, "permissions", side_effect=failed):
            with self.assertRaises(maintenance.MaintenanceAPIError):
                maintenance.disable_actions("owner/repo", record)

    def test_preflight_skips_central_repository_actions_permission(self):
        calls = []

        def api(repo, path, *, method="GET", body=None):
            calls.append((repo, path))
            raise AssertionError("central Actions policy must not be read")

        with patch.object(maintenance, "producer_repositories",
                          return_value=["central/repo"]), \
                patch.object(maintenance, "load_config",
                             return_value={"publisher_repository": "central/repo"}), \
                patch.object(maintenance, "pages",
                             return_value=[{"id": 1, "state": "active",
                                            "path": ".github/workflows/pdf-account-worker.yml"}]), \
                patch.object(maintenance, "api", side_effect=api):
            result = maintenance.preflight()
        self.assertEqual(list(result), ["central/repo"])
        self.assertEqual(result["central/repo"]["permission"], {})
        self.assertEqual(calls, [])

    def test_cancelled_run_without_jobs_is_not_rerun(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "journal.json"
            maintenance.journal(path, {"repositories": {"owner/repo": {"workflows": [],
                "cancelled": [{"id": 42}]}}})
            with patch.object(maintenance, "api", return_value={
                    "status": "completed", "conclusion": "cancelled", "run_attempt": 1}) as api, \
                    patch.object(maintenance, "pages", return_value=[]):
                maintenance.restore(path)
            self.assertTrue(json.loads(path.read_text())["restored"])
            self.assertFalse(any(call.args[1].endswith("/rerun") for call in api.call_args_list))

    def test_ambiguous_rerun_is_never_blindly_repeated(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "journal.json"
            maintenance.journal(path, {"repositories": {"owner/repo": {"workflows": [],
                "cancelled": [{"id": 42, "restoration_requested": True, "restoration_attempt": 1}]}}})
            with patch.object(maintenance, "api", return_value={
                    "status": "completed", "conclusion": "cancelled", "run_attempt": 1}) as api:
                maintenance.restore(path)
            state = json.loads(path.read_text())
            self.assertTrue(state["restored"])
            self.assertTrue(state["repositories"]["owner/repo"]["cancelled"][0]["rerun_skipped"])
            self.assertFalse(any(call.args[1].endswith("/rerun") for call in api.call_args_list))

    def test_not_yet_queued_cancellation_is_deferred_to_the_fence(self):
        queued = {"id": 42, "status": "queued", "path": ".github/workflows/pdf-account-worker.yml"}
        calls = []

        def api(repo, path, *, method="GET", body=None):
            calls.append((repo, path, method))
            if path == "actions/workflows":
                return [{"id": 1, "state": "active",
                         "path": ".github/workflows/pdf-account-worker.yml"}]
            if path.startswith("actions/workflows/1"):
                return {"state": "disabled_manually"} if method == "GET" else {}
            if path.startswith("actions/runs?status="):
                return [queued] if path.endswith("queued") else []
            if path.endswith("/cancel"):
                raise maintenance.MaintenanceAPIError(repo, path, "POST", 409)
            if "/attempts/" in path:
                return {"id": 42, "status": "queued", "run_attempt": 1}
            if path == "actions/runs":
                return []
            raise AssertionError(path)

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "journal.json"
            def pages(repo, request, field):
                if request == "actions/workflows":
                    return [{"id": 1, "state": "active",
                             "path": ".github/workflows/pdf-account-worker.yml"}]
                if "status=queued" in request:
                    return [queued]
                return []
            with patch.object(maintenance, "producer_repositories", return_value=["central/repo"]), \
                    patch.object(maintenance, "load_config",
                                 return_value={"publisher_repository": "central/repo"}), \
                    patch.object(maintenance, "ACTIVE", ("queued",)), \
                    patch.object(maintenance, "pages", side_effect=pages), \
                    patch.object(maintenance, "restore") as restore, \
                    patch.object(maintenance, "api", side_effect=api):
                with self.assertRaises(Exception):
                    maintenance.run(path, apply=False)
            state = json.loads(path.read_text())
            self.assertTrue(state["repositories"]["central/repo"]["cancelled"][0].get("cancel_deferred"))
