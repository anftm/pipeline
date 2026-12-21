from datetime import datetime, timedelta, timezone
import os
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from scripts.reader_gc_fence import (GitHubProducerFence, assert_workflow_context,
                                     producer_path)


CENTRAL = 'anftm/pipeline'
CENTRAL_ID = 101
OTHER = 'owner/repo'
WORKER = '.github/workflows/pdf-account-worker.yml'
AUX = '.github/workflows/example.yml'
PUBLISHER = '.github/workflows/reader-v3-publish.yml'
WORKFLOWS = f'repos/{CENTRAL}/actions/workflows?per_page=100'
RUNS = f'repos/{CENTRAL}/actions/runs'
ACTIVE = RUNS + '?status=in_progress&per_page=100'


def page(field, *rows, total=None):
    return {'total_count': len(rows) if total is None else total, field: list(rows)}


def workflow(wid, path, state='disabled_manually'):
    return {'id': wid, 'path': path, 'state': state}


def workflow_run(rid, path, status, *, repo=CENTRAL, workflow_id=1):
    return {'id': rid, 'path': path, 'status': status, 'run_attempt': 1,
            'workflow_id': workflow_id, 'repository': {'full_name': repo}}


class ProducerInventoryTests(unittest.TestCase):
    def setUp(self):
        self.responses = {}
        self.scope = self.enterContext(patch('scripts.reader_gc_fence.producer_repositories',
                                             return_value=[CENTRAL]))
        self.enterContext(patch('scripts.reader_gc_fence.load_config',
                                return_value={'publisher_repository': CENTRAL}))
        self.enterContext(patch('scripts.reader_producer_scope_transition.ADDITIONAL', {}))

    def api(self, endpoint):
        if endpoint in self.responses:
            return self.responses[endpoint]
        _, owner, name, route = endpoint.split('/', 3)
        self.assertIn(owner + '/' + name, self.scope.return_value)
        if route == 'actions/workflows?per_page=100':
            return [page('workflows', workflow(1, WORKER), workflow(2, AUX))]
        if route.startswith('actions/runs?status='):
            return [page('workflow_runs')]
        if route == 'actions/permissions':
            return [{'enabled': False}]
        raise AssertionError(endpoint)

    def check(self, **options):
        return GitHubProducerFence(self.api).check(**options)

    @staticmethod
    def inventories():
        workflows = [workflow(1, WORKER), workflow(2, AUX)]
        workflows += [workflow(i, f'.github/workflows/example-{i}.yml') for i in range(3, 102)]
        runs = [workflow_run(i, AUX, 'in_progress', workflow_id=2) for i in range(1000, 1101)]
        return ((WORKFLOWS, 'workflows', workflows), (ACTIVE, 'workflow_runs', runs))

    def test_complete_multipage_inventories_are_checked_through_the_last_row(self):
        for endpoint, field, rows in self.inventories():
            if field == 'workflows':
                rows = rows[1:] + rows[:1]  # Place the worker sentinel on page two.
            self.responses[endpoint] = [page(field, *rows[:100], total=101), page(field, rows[-1], total=101)]
        self.assertEqual(self.check()['repositories'][0]['disabled_workflows'], [WORKER])
        self.responses[ACTIVE][-1]['workflow_runs'] = [workflow_run(1100, WORKER, 'in_progress')]
        with self.assertRaisesRegex(RuntimeError, 'not drained'):
            self.check()

    def test_invalid_counts_and_truncation_block_before_filtering(self):
        for endpoint, field, rows in self.inventories():
            first = page(field, *rows[:100], total=101)
            last = page(field, rows[-1], total=101)
            for problem, pages in (
                ('missing first count', [{field: [rows[0]]}]),
                ('missing continuation count', [first, {field: last[field]}]),
                ('inconsistent counts', [first, last | {'total_count': 100}]),
                ('boolean count', [page(field, rows[0], total=True)]),
                ('truncated', [first]),
                ('truncated with empty continuation', [first, page(field, total=101)]),
                ('oversized page', [page(field, *rows)]),
                ('no response pages', []),
            ):
                with self.subTest(field=field, problem=problem), self.assertRaisesRegex(RuntimeError, 'inventory'):
                    self.responses[endpoint] = pages
                    self.check()
            del self.responses[endpoint]

    def test_inconsistent_inventory_is_refetched_before_blocking(self):
        original = self.api
        refetched = []
        def api(endpoint):
            if endpoint == ACTIVE and not refetched:
                refetched.append(endpoint)
                return [page('workflow_runs', workflow_run(1101, AUX, 'in_progress', workflow_id=2), total=2)]
            return original(endpoint)
        result = GitHubProducerFence(api).check()
        self.assertEqual(refetched, [ACTIVE])
        self.assertIn('repositories', result)

    def test_a_filtered_run_inventory_at_the_api_cap_is_not_complete(self):
        runs = [workflow_run(i, AUX, 'in_progress', workflow_id=2) for i in range(1000, 2000)]
        self.responses[ACTIVE] = [page('workflow_runs', *runs[i:i + 100], total=1000)
                                  for i in range(0, len(runs), 100)]
        with self.assertRaisesRegex(RuntimeError, 'inventory reached the results limit'):
            self.check()

    def test_empty_continuation_is_invalid_even_when_counts_balance(self):
        for endpoint, field, rows in self.inventories():
            first = page(field, *rows[:100], total=101)
            last = page(field, rows[-1], total=101)
            empty = page(field, total=101)
            for location, pages in (('leading', [empty, first, last]), ('between', [first, empty, last]),
                                    ('trailing', [first, last, empty])):
                with self.subTest(field=field, location=location), self.assertRaises(RuntimeError):
                    self.responses[endpoint] = pages
                    self.check()
            del self.responses[endpoint]
        self.responses[ACTIVE] = [page('workflow_runs'), page('workflow_runs')]
        with self.assertRaises(RuntimeError):
            self.check()

    def test_missing_invalid_and_duplicate_ids_block_before_filtering(self):
        for endpoint, field, rows in self.inventories():
            first = page(field, *rows[:100], total=101)
            missing_id = {k: v for k, v in rows[-1].items() if k != 'id'}
            for problem, bad_row in (
                ('missing', missing_id), ('boolean', rows[-1] | {'id': True}),
                ('zero', rows[-1] | {'id': 0}), ('string', rows[-1] | {'id': '1100'}),
                ('duplicate across pages', rows[-1] | {'id': rows[0]['id']}),
            ):
                with self.subTest(field=field, problem=problem), self.assertRaisesRegex(RuntimeError, 'inventory'):
                    self.responses[endpoint] = [first, page(field, bad_row, total=101)]
                    self.check()
            del self.responses[endpoint]

    def test_missing_workflow_and_run_paths_block(self):
        for endpoint, field, rows in self.inventories():
            row = {k: v for k, v in rows[-1].items() if k != 'path'}
            with self.subTest(field=field), self.assertRaisesRegex(RuntimeError, 'workflow path|run inventory'):
                self.responses[endpoint] = [page(field, rows[0], row)]
                self.check()
            del self.responses[endpoint]

    def test_missing_or_wrong_run_status_blocks_even_for_an_unselected_workflow(self):
        row = workflow_run(7, AUX, 'in_progress', workflow_id=2)
        for status in (None, 'completed', 'queued'):
            with self.subTest(status=status), self.assertRaisesRegex(RuntimeError, 'in_progress'):
                changed = row | {'status': status} if status else {k: v for k, v in row.items() if k != 'status'}
                self.responses[ACTIVE] = [page('workflow_runs', changed)]
                self.check()

    def test_unrecognized_workflow_state_is_not_paused(self):
        for path in (WORKER, AUX):
            for state in ('unknown', None, [], True):
                rows = [workflow(1, path, state)] if path == WORKER else [workflow(1, WORKER), workflow(2, path, state)]
                self.responses[WORKFLOWS] = [page('workflows', *rows)]
                with self.subTest(path=path, state=state), self.assertRaisesRegex(RuntimeError, 'state is unknown'):
                    self.check()

    def test_duplicate_or_invalid_inventory_path_blocks_even_if_not_selected(self):
        for paths in ((AUX, AUX), (' ', AUX), (AUX + '@refs/heads/main', AUX), ('../' + AUX, AUX)):
            with self.subTest(paths=paths), self.assertRaisesRegex(RuntimeError, 'workflow path'):
                self.responses[WORKFLOWS] = [page('workflows', workflow(1, WORKER),
                                                 workflow(2, paths[0]), workflow(3, paths[1]))]
                self.check()

    def test_noncanonical_paths_block_in_both_inventories_before_filtering(self):
        for path in ('github/workflows/pdf-account-worker.yml', '.github/workflows/worker.txt',
                     '.github/workflows/subdir/pdf-account-worker.yml', '.github/workflows/%70df-account-worker.yml',
                     'dynamic/dependabot/pdf-account-worker.yml', 'other/workflows/reader-retired.yml'):
            with self.subTest(path=path, inventory='workflows'), self.assertRaisesRegex(RuntimeError, 'workflow path'):
                self.responses[WORKFLOWS] = [page('workflows', workflow(1, WORKER), workflow(3, path))]
                self.check()
            del self.responses[WORKFLOWS]
            with self.subTest(path=path, inventory='runs'), self.assertRaisesRegex(RuntimeError, 'run inventory'):
                self.responses[ACTIVE] = [page('workflow_runs', workflow_run(7, path, 'in_progress', workflow_id=3))]
                self.check()

    def test_generated_workflows_stay_out_of_both_writer_scopes(self):
        paths = ('dynamic/dependabot/dependabot-updates', 'dynamic/github-code-scanning/codeql',
                 'dynamic/pages/pages-build-deployment')
        generated = list(enumerate(paths, 3))
        self.responses[WORKFLOWS] = [page('workflows', workflow(1, WORKER), workflow(2, '.github/workflows/example.yaml'),
                                         *(workflow(i, path, 'active') for i, path in generated))]
        self.responses[ACTIVE] = [page('workflow_runs', *(
            workflow_run(i + 10, path, 'in_progress', workflow_id=i) for i, path in generated))]
        self.assertEqual(self.check()['repositories'][0]['disabled_workflows'], [WORKER])
        self.assertEqual(self.check(all_workflows=True)['repositories'][0]['disabled_workflows'],
                         [WORKER, '.github/workflows/example.yaml'])
        self.responses[ACTIVE] = [page('workflow_runs', workflow_run(7, paths[0], 'in_progress', workflow_id=1))]
        with self.assertRaisesRegex(RuntimeError, 'run inventory'):
            self.check()

    def test_missing_or_foreign_repository_identity_blocks_before_filtering(self):
        row = workflow_run(7, AUX, 'in_progress', workflow_id=2)
        for repository in (None, OTHER):
            with self.subTest(repository=repository), self.assertRaises(RuntimeError):
                changed = row | {'repository': {'full_name': repository}} if repository else {
                    k: v for k, v in row.items() if k != 'repository'}
                self.responses[ACTIVE] = [page('workflow_runs', changed)]
                self.check()

    def test_workflow_id_path_mismatch_cannot_hide_a_producer_run(self):
        # ID 1 is the worker, ID 2 is AUX, and ID 3 is absent from the inventory.
        for wid in (1, 3, True, None, '2'):
            with self.subTest(wid=wid), self.assertRaisesRegex(RuntimeError, 'run inventory'):
                self.responses[ACTIVE] = [page('workflow_runs', workflow_run(7, AUX, 'in_progress', workflow_id=wid))]
                self.check()

    def test_inventories_cannot_count_the_same_run_in_multiple_states(self):
        row = workflow_run(7, AUX, 'in_progress', workflow_id=2)
        self.responses[ACTIVE] = [page('workflow_runs', row)]
        self.responses[RUNS + '?status=queued&per_page=100'] = [page('workflow_runs', row | {'status': 'queued'})]
        with self.assertRaisesRegex(RuntimeError, 'run inventory.*queued'):
            self.check()

    def admit_publisher(self):
        head = 'a' * 40
        self.enterContext(patch.dict(os.environ, {
            'GITHUB_ACTIONS': 'true', 'GITHUB_REPOSITORY': CENTRAL, 'GITHUB_REPOSITORY_ID': str(CENTRAL_ID),
            'GITHUB_RUN_ID': '123', 'GITHUB_RUN_ATTEMPT': '1', 'GITHUB_REF': 'refs/heads/main',
            'GITHUB_WORKFLOW_REF': f'{CENTRAL}/{PUBLISHER}@refs/heads/main',
            'GITHUB_SHA': head, 'GITHUB_WORKFLOW_SHA': head, 'GITHUB_EVENT_NAME': 'workflow_dispatch',
        }))
        self.responses[WORKFLOWS] = [page('workflows', workflow(1, WORKER), workflow(2, AUX),
                                         workflow(3, PUBLISHER, 'active'))]
        owner = workflow_run(123, PUBLISHER + '@refs/heads/main', 'in_progress', workflow_id=3)
        owner.update(head_branch='main', head_sha=head, event='workflow_dispatch', conclusion=None,
                     repository={'id': CENTRAL_ID, 'full_name': CENTRAL})
        self.responses[ACTIVE] = [page('workflow_runs', owner)]
        self.responses[f'{RUNS}/123'] = [owner]
        return owner

    def check_owner(self):
        return self.check(allow_current_workflow=PUBLISHER, all_workflows=True)

    def test_owner_exemption_accepts_only_the_exact_central_run(self):
        owner = self.admit_publisher()
        self.assertCountEqual(self.check_owner()['repositories'][0]['disabled_workflows'], [WORKER, AUX])
        self.responses[ACTIVE] = [page('workflow_runs', owner, owner | {'id': 124})]
        with self.assertRaisesRegex(RuntimeError, 'another publisher run'):
            self.check_owner()
        self.responses[ACTIVE] = [page('workflow_runs', owner | {'path': AUX, 'workflow_id': 2})]
        with self.assertRaises(RuntimeError):
            self.check_owner()
        self.responses[ACTIVE] = [page('workflow_runs', owner)]
        self.scope.return_value = [CENTRAL, OTHER]
        self.responses[f'repos/{OTHER}/actions/workflows?per_page=100'] = [
            page('workflows', workflow(4, WORKER), workflow(5, PUBLISHER))]
        foreign = workflow_run(123, PUBLISHER, 'in_progress', repo=OTHER, workflow_id=5)
        self.responses[f'repos/{OTHER}/actions/runs?status=in_progress&per_page=100'] = [page('workflow_runs', foreign)]
        with self.assertRaises(RuntimeError):
            self.check_owner()

    def test_owner_must_be_observed_with_matching_identity_and_status(self):
        owner = self.admit_publisher()
        for problem, rows in (
            ('absent', ()), ('wrong ref', (owner | {'path': PUBLISHER + '@refs/heads/other'},)),
            ('wrong workflow id', (owner | {'workflow_id': 2},)),
            ('wrong attempt', (owner | {'run_attempt': 2},)),
        ):
            with self.subTest(problem=problem), self.assertRaises(RuntimeError):
                self.responses[ACTIVE] = [page('workflow_runs', *rows)]
                self.check_owner()
        self.responses[RUNS + '?status=queued&per_page=100'] = [page('workflow_runs', owner | {'status': 'queued'})]
        for problem, active in (('only queued', ()), ('also queued', (owner,))):
            with self.subTest(problem=problem), self.assertRaises(RuntimeError):
                self.responses[ACTIVE] = [page('workflow_runs', *active)]
                self.check_owner()

    def test_owner_requires_a_matching_detail_and_runner_ref(self):
        owner = self.admit_publisher()
        # The list and detail can use different representations of the same main path.
        detail = f'{RUNS}/123'
        self.responses[detail] = [owner | {'path': PUBLISHER}]
        self.check_owner()
        for change in ({'id': 124}, {'path': AUX}, {'path': PUBLISHER + '@refs/tags/main'}, {'workflow_id': 2},
                       {'run_attempt': True}, {'run_attempt': 2}, {'head_branch': 'branch'}, {'status': 'waiting'},
                       {'head_sha': 'b' * 40}, {'event': 'schedule'}, {'repository': {'full_name': OTHER}},
                       {'repository': {'full_name': CENTRAL}}, {'repository': {'id': 102, 'full_name': CENTRAL}},
                       {'repository': {'id': str(CENTRAL_ID), 'full_name': CENTRAL}}):
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                self.responses[detail] = [owner | change]
                self.check_owner()
        self.responses[detail] = [owner]
        for change in ({'GITHUB_REF': 'refs/tags/main'}, {'GITHUB_RUN_ATTEMPT': ''}, {'GITHUB_RUN_ATTEMPT': '01'}):
            with self.subTest(change=change), patch.dict(os.environ, change), self.assertRaises(RuntimeError):
                self.check_owner()

    def test_owner_listing_and_detail_cannot_agree_on_a_missing_or_wrong_repository_id(self):
        owner = self.admit_publisher()
        for repository in ({'full_name': CENTRAL}, {'full_name': CENTRAL, 'id': CENTRAL_ID + 1}):
            with self.subTest(repository=repository), self.assertRaisesRegex(RuntimeError, 'publisher run'):
                bad = owner | {'repository': repository}
                self.responses[ACTIVE] = [page('workflow_runs', bad)]
                self.responses[f'{RUNS}/123'] = [bad]
                self.check_owner()

    def test_owner_requires_a_positive_decimal_runner_repository_id_before_reads(self):
        self.admit_publisher()
        for value in (None, '', '0', '-101', '+101', '0101', '101 ', '１０１', '101.0'):
            with self.subTest(value=value), patch.dict(os.environ), \
                    patch.object(self, 'api', side_effect=AssertionError('unexpected API read')):
                if value is None:
                    del os.environ['GITHUB_REPOSITORY_ID']
                else:
                    os.environ['GITHUB_REPOSITORY_ID'] = value
                with self.assertRaisesRegex(RuntimeError, 'publisher run identity is invalid'):
                    self.check_owner()

    def test_owner_requires_explicit_null_conclusion_in_both_reads(self):
        owner = self.admit_publisher()
        for bad in ({k: v for k, v in owner.items() if k != 'conclusion'}, owner | {'conclusion': 'success'}):
            for where in ('listing', 'detail'):
                with self.subTest(where=where, conclusion=bad.get('conclusion', '<missing>')), \
                        self.assertRaisesRegex(RuntimeError, 'publisher run'):
                    self.responses[ACTIVE] = [page('workflow_runs', bad if where == 'listing' else owner)]
                    self.responses[f'{RUNS}/123'] = [bad if where == 'detail' else owner]
                    self.check_owner()


def residual_run(path=WORKER, status='queued', workflow_id=1):
    return workflow_run(7, path, status, repo=OTHER, workflow_id=workflow_id) | {
        'run_attempt': 2, 'conclusion': None, 'updated_at': '2020-10-11T00:00:00Z', 'check_suite_id': 8}


def completed_job(jid=91):
    return {'id': jid, 'run_id': 7, 'run_attempt': 1, 'status': 'completed',
            'conclusion': 'cancelled', 'completed_at': '2020-10-10T00:00:00Z'}


def completed_check(cid=92):
    return {'id': cid, 'check_suite': {'id': 8}, 'name': 'producer',
            'status': 'completed', 'conclusion': 'cancelled'}


class ResidualRunFenceTests(unittest.TestCase):
    def api(self, endpoint):
        run = residual_run()
        if endpoint.endswith('/actions/permissions'):
            return [{'enabled': False}]
        if '/actions/workflows?' in endpoint:
            return [page('workflows', workflow(1, WORKER))]
        if '/actions/runs?status=queued' in endpoint:
            return [page('workflow_runs', run)]
        if '/actions/runs?status=' in endpoint:
            return [page('workflow_runs')]
        if '/jobs?filter=latest' in endpoint:
            return [page('jobs')]
        if '/jobs?filter=all' in endpoint:
            return [page('jobs', completed_job())]
        if '/check-suites/8/check-runs' in endpoint:
            return [page('check_runs')]
        if '/attempts/2' in endpoint:
            return [run | {'status': 'completed', 'conclusion': 'cancelled'}]
        if endpoint.endswith('/actions/runs/7'):
            return [run]
        raise AssertionError(endpoint)

    def check(self, api, *, central=False):
        with patch('scripts.reader_gc_fence.producer_repositories', return_value=[OTHER]), \
                patch('scripts.reader_gc_fence.load_config',
                      return_value={'publisher_repository': OTHER if central else CENTRAL}):
            return GitHubProducerFence(api).check()

    def test_terminal_attempt_is_accepted_only_with_repository_execution_disabled(self):
        report = self.check(self.api)
        residual = report['repositories'][0]['isolated_residual_runs'][0]
        self.assertEqual(residual['attempt_conclusion'], 'cancelled')
        self.assertEqual(residual['latest_jobs'], 0)
        self.assertIs(residual['repository_actions_enabled'], False)

    def test_zero_jobs_with_enabled_actions_still_blocks(self):
        def api(endpoint):
            return [{'enabled': True}] if endpoint.endswith('/actions/permissions') else self.api(endpoint)
        with self.assertRaisesRegex(RuntimeError, 'not drained'):
            self.check(api)

    def assert_deleted_workflow_blocks_executable_runs(self, path):
        # The workflow inventory contains only the current worker; a run of a
        # deleted workflow must still be checked by path.
        for status in ('in_progress', 'queued', 'pending'):
            with self.subTest(status=status):
                run = residual_run(path, status, workflow_id=2)

                def api(endpoint):
                    if f'/actions/runs?status={status}&' in endpoint:
                        return [page('workflow_runs', run)]
                    if '/actions/runs?status=' in endpoint:
                        return [page('workflow_runs')]
                    if endpoint.endswith('/actions/runs/7'):
                        return [run]
                    if '/jobs?filter=latest' in endpoint:
                        return [page('jobs', completed_job() | {
                            'run_attempt': 2, 'status': 'queued', 'conclusion': None, 'completed_at': None})]
                    return self.api(endpoint)

                with self.assertRaisesRegex(RuntimeError, 'not drained|latest execution job'):
                    self.check(api)

    def test_deleted_djvu_workflow_still_blocks_for_residual_executable_runs(self):
        self.assert_deleted_workflow_blocks_executable_runs('.github/workflows/reader-djvu-weekly.yml')

    def test_deleted_pdf_publisher_still_blocks_for_residual_executable_runs(self):
        self.assert_deleted_workflow_blocks_executable_runs('.github/workflows/pdf-account-publish.yml')

    def test_removed_worker_sentinel_fails_closed_even_if_publisher_is_gone(self):
        def api(endpoint):
            if '/actions/workflows?' in endpoint:
                return [page('workflows')]
            return self.api(endpoint)
        with self.assertRaisesRegex(RuntimeError, 'producer workflow inventory is incomplete'):
            self.check(api)

    def test_terminal_attempt_before_job_assignment_requires_the_same_isolation(self):
        for conclusion in ('cancelled', 'startup_failure'):
            with self.subTest(conclusion=conclusion):
                def api(endpoint):
                    if '/jobs?filter=all' in endpoint:
                        return [page('jobs')]
                    if '/attempts/2' in endpoint:
                        return [self.api(endpoint)[0] | {'conclusion': conclusion}]
                    return self.api(endpoint)
                residual = self.check(api)['repositories'][0]['isolated_residual_runs'][0]
                self.assertEqual(residual['historical_jobs'], 0)
                self.assertEqual(residual['attempt_conclusion'], conclusion)

    def test_central_terminal_residual_needs_no_repository_policy(self):
        def api(endpoint):
            if endpoint.endswith('/actions/permissions'):
                raise RuntimeError('central policy is not readable')
            return self.api(endpoint)
        report = self.check(api, central=True)
        residual = report['repositories'][0]['isolated_residual_runs'][0]
        self.assertEqual(residual['attempt_conclusion'], 'cancelled')
        self.assertFalse(residual['ghost_residual'])

    def test_central_old_run_without_jobs_is_a_ghost(self):
        def api(endpoint):
            if endpoint.endswith('/actions/permissions'):
                raise RuntimeError('central policy is not readable')
            if '/jobs?filter=all' in endpoint:
                return [{'total_count': 0, 'jobs': []}]
            if '/attempts/2' in endpoint:
                return [residual_run()]
            return self.api(endpoint)
        report = self.check(api, central=True)
        residual = report['repositories'][0]['isolated_residual_runs'][0]
        self.assertTrue(residual['ghost_residual'])
        self.assertEqual(residual['historical_jobs'], 0)

    def test_noncentral_run_without_jobs_still_blocks(self):
        def api(endpoint):
            if '/jobs?filter=all' in endpoint:
                return [{'total_count': 0, 'jobs': []}]
            if '/attempts/2' in endpoint:
                return [residual_run()]
            return self.api(endpoint)
        with self.assertRaisesRegex(RuntimeError, 'no terminal execution attempt'):
            self.check(api)

    def test_central_recent_run_without_jobs_still_blocks(self):
        recent = (datetime.now(timezone.utc) - timedelta(minutes=1)).strftime('%Y-%m-%dT%H:%M:%SZ')
        def api(endpoint):
            if endpoint.endswith('/actions/permissions'):
                raise RuntimeError('central policy is not readable')
            if '/jobs?filter=all' in endpoint:
                return [{'total_count': 0, 'jobs': []}]
            if '/attempts/2' in endpoint or endpoint.endswith('/actions/runs/7'):
                return [residual_run() | {'updated_at': recent}]
            if '/actions/runs?status=queued' in endpoint:
                return [page('workflow_runs', residual_run() | {'updated_at': recent})]
            return self.api(endpoint)
        with self.assertRaisesRegex(RuntimeError, 'no terminal execution attempt'):
            self.check(api, central=True)

    def test_unfinished_attempt_or_job_blocks(self):
        for marker, response, error in (
            ('/attempts/2', [residual_run()], 'no terminal execution attempt'),
            ('/jobs?filter=latest', [page('jobs', completed_job() | {
                'run_attempt': 2, 'status': 'queued', 'conclusion': None, 'completed_at': None})], 'latest execution job'),
            ('/jobs?filter=all', [page('jobs', completed_job() | {
                'status': 'in_progress', 'conclusion': None, 'completed_at': None})], 'unfinished execution'),
        ):
            with self.subTest(marker=marker):
                def api(endpoint):
                    return response if marker in endpoint else self.api(endpoint)
                with self.assertRaisesRegex(RuntimeError, error):
                    self.check(api)

    def test_completed_attempt_jobs_and_checks_require_documented_terminal_conclusions(self):
        terminal = residual_run() | {'status': 'completed', 'conclusion': 'success'}
        for marker, field, row, error in (
            ('/attempts/2', None, terminal, 'no terminal execution attempt'),
            ('/jobs?filter=all', 'jobs', completed_job(), 'unfinished execution'),
            ('/check-suites/8/check-runs', 'check_runs', completed_check(), 'unfinished check'),
        ):
            missing = {key: value for key, value in row.items() if key != 'conclusion'}
            invalid = (None, '', 'completed', 'in_progress', 'queued', 'unknown', 'success ', True, [])
            if field == 'jobs':
                invalid += ('stale', 'startup_failure')
            elif field == 'check_runs':
                invalid += ('startup_failure',)
            for bad in (missing, *(row | {'conclusion': value} for value in invalid)):
                with self.subTest(marker=marker, conclusion=bad.get('conclusion', '<missing>')):
                    def api(endpoint):
                        if marker not in endpoint:
                            return self.api(endpoint)
                        if field is None:
                            return [bad]
                        return [page(field, row | {'id': row['id'] + 1}, bad)]

                    with self.assertRaisesRegex(RuntimeError, error):
                        self.check(api)

    def test_complete_multipage_residual_job_and_check_history_is_accepted(self):
        def api(endpoint):
            if '/jobs?filter=all' in endpoint:
                rows, field = [completed_job(i) for i in range(1001, 1102)], 'jobs'
                rows[-1]['conclusion'] = 'timed_out'
            elif '/check-suites/8/check-runs' in endpoint:
                rows, field = [completed_check(i) for i in range(2001, 2102)], 'check_runs'
                rows[-1]['conclusion'] = 'stale'
            else:
                return self.api(endpoint)
            return [page(field, *rows[:100], total=101), page(field, rows[-1], total=101)]

        residual = self.check(api)['repositories'][0]['isolated_residual_runs'][0]
        self.assertEqual((residual['latest_jobs'], residual['historical_jobs'], residual['check_runs']), (0, 101, 101))

    def test_incomplete_residual_job_or_check_history_never_proves_isolation(self):
        for marker, field, row in (('/jobs?filter=latest', 'jobs', completed_job()),
                                   ('/jobs?filter=all', 'jobs', completed_job()),
                                   ('/check-suites/8/check-runs', 'check_runs', completed_check())):
            for problem, pages in (('missing count', [{field: []}]), ('truncated', [page(field, row, total=2)]),
                                   ('empty continuation', [page(field), page(field)])):
                with self.subTest(marker=marker, problem=problem):
                    def api(endpoint):
                        return pages if marker in endpoint else self.api(endpoint)
                    with self.assertRaisesRegex(RuntimeError, 'inventory'):
                        self.check(api)

    def test_residual_job_attempt_and_check_completion_are_required(self):
        for marker, field, row, changes, error in (
            ('/jobs?filter=all', 'jobs', completed_job(),
             ({'run_attempt': None}, {'run_attempt': True}, {'run_attempt': 2}, {'run_attempt': 3},
              {'completed_at': None}, {'completed_at': 'not a timestamp'}),
             'unfinished execution'),
            ('/check-suites/8/check-runs', 'check_runs', completed_check(),
             ({'status': 'in_progress', 'conclusion': None}, {'conclusion': None}), 'unfinished check'),
        ):
            for change in changes:
                with self.subTest(marker=marker, change=change):
                    def api(endpoint):
                        return [page(field, row | change)] if marker in endpoint else self.api(endpoint)
                    with self.assertRaisesRegex(RuntimeError, error):
                        self.check(api)

    def test_residual_history_requires_matching_run_and_check_suite_identity(self):
        for marker, field, key, row, foreign in (
            ('/jobs?filter=all', 'jobs', 'run_id', completed_job(), 9),
            ('/check-suites/8/check-runs', 'check_runs', 'check_suite', completed_check(), {'id': 9}),
        ):
            for problem, changed in (('missing', {k: v for k, v in row.items() if k != key}),
                                     ('foreign', row | {key: foreign})):
                with self.subTest(field=field, problem=problem):
                    def api(endpoint):
                        return [page(field, changed)] if marker in endpoint else self.api(endpoint)
                    with self.assertRaises(RuntimeError):
                        self.check(api)

    def test_an_unfinished_check_hidden_by_the_latest_view_still_blocks(self):
        def api(endpoint):
            if '/check-suites/8/check-runs' in endpoint:
                latest = completed_check()
                history = (latest, completed_check(93) | {'status': 'in_progress', 'conclusion': None})
                if parse_qs(urlsplit(endpoint).query).get('filter') == ['all']:
                    return [page('check_runs', *history)]
                return [page('check_runs', latest)]
            return self.api(endpoint)

        with self.assertRaisesRegex(RuntimeError, 'unfinished check'):
            self.check(api)

    def test_residual_detail_must_match_listed_identity_and_status(self):
        for change in ({'id': 9}, {'path': AUX}, {'status': 'in_progress'}, {'status': 'pending'},
                       {'updated_at': '2020-10-12T00:00:00Z'}, {'run_attempt': 3}, {'workflow_id': 2},
                       {'check_suite_id': 9}, {'check_suite_id': True}, {'repository': {'full_name': CENTRAL}}):
            with self.subTest(change=change):
                def api(endpoint):
                    return [residual_run() | change] if endpoint.endswith('/actions/runs/7') else self.api(endpoint)
                with self.assertRaisesRegex(RuntimeError, 'identity/status mismatch'):
                    self.check(api)

    def test_old_jobless_ghost_still_requires_the_exact_attempt_identity(self):
        for change in ({'id': 9}, {'run_attempt': 1}, {'run_attempt': 2.0}, {'path': AUX}, {'workflow_id': 2},
                       {'check_suite_id': 9}, {'repository': {'full_name': CENTRAL}}, {'status': 'in_progress'},
                       {'status': 'completed'}, {'status': 'unexpected'}, {'conclusion': 'cancelled'}):
            with self.subTest(change=change):
                def api(endpoint):
                    if '/jobs?filter=all' in endpoint:
                        return [page('jobs')]
                    if '/attempts/2' in endpoint:
                        return [residual_run() | change]
                    return self.api(endpoint)
                with self.assertRaises(RuntimeError):
                    self.check(api, central=True)

    def test_ghost_requires_matching_age_and_no_checks_even_if_completed(self):
        for change, checks in (({'updated_at': '2020-10-12T00:00:00Z'}, ()),
                               ({}, (completed_check(),))):
            with self.subTest(change=change, checks=checks):
                def api(endpoint):
                    if '/jobs?filter=all' in endpoint:
                        return [page('jobs')]
                    if '/check-suites/8/check-runs' in endpoint:
                        return [page('check_runs', *checks)]
                    if '/attempts/2' in endpoint:
                        return [residual_run() | change]
                    return self.api(endpoint)
                with self.assertRaisesRegex(RuntimeError, 'no terminal execution attempt'):
                    self.check(api, central=True)

    def test_residual_path_can_be_bare_but_a_conflicting_ref_blocks(self):
        def api(endpoint):
            if '/actions/runs?status=queued' in endpoint:
                return [page('workflow_runs', residual_run(WORKER + '@refs/heads/main'))]
            if '/attempts/2' in endpoint:
                return [self.api(endpoint)[0] | {'path': path}]
            return self.api(endpoint)

        path = WORKER
        self.check(api)
        path = WORKER + '@refs/heads/other'
        with self.assertRaisesRegex(RuntimeError, 'attempt identity mismatch'):
            self.check(api)

    def test_after_read_rejects_a_changed_workflow_or_suite(self):
        for change in ({'path': AUX}, {'workflow_id': 2}, {'check_suite_id': 9},
                       {'repository': {'full_name': CENTRAL}}, {'repository': {'id': 102, 'full_name': OTHER}}):
            with self.subTest(change=change):
                details = iter(([residual_run()], [residual_run() | change]))
                def api(endpoint):
                    return next(details) if endpoint.endswith('/actions/runs/7') else self.api(endpoint)
                with self.assertRaises(RuntimeError):
                    self.check(api)

    def test_permission_or_run_changes_block(self):
        for change in ('permissions', 'run'):
            calls = 0
            def api(endpoint):
                nonlocal calls
                target = '/actions/permissions' if change == 'permissions' else '/actions/runs/7'
                if endpoint.endswith(target):
                    calls += 1
                    result = self.api(endpoint)
                    if calls == 2:
                        result[0]['enabled' if change == 'permissions' else 'run_attempt'] = (
                            True if change == 'permissions' else 3)
                    return result
                return self.api(endpoint)
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                self.check(api)


class WorkflowClassificationTests(unittest.TestCase):
    def test_retired_djvu_workflow_remains_a_producer_even_at_an_old_ref(self):
        path = '.github/workflows/reader-djvu-weekly.yml'
        self.assertTrue(producer_path(path))
        self.assertTrue(producer_path(path + '@refs/heads/main'))

    def test_ccrd_gc_is_paused_while_shared_reference_graph_is_collected(self):
        self.assertTrue(producer_path('.github/workflows/reader-gc-ccrd.yml'))
        self.assertTrue(producer_path('.github/workflows/publish-ccrd-ocr.yml'))
        self.assertTrue(producer_path('.github/workflows/stage-ccrd-ocr-text.yml'))

    def test_writer_guard_binds_to_the_exact_workflow_path(self):
        environment = {
            'GITHUB_ACTIONS': 'true',
            'GITHUB_REPOSITORY': 'anftm/pipeline',
            'GITHUB_WORKFLOW_REF': 'anftm/pipeline/.github/workflows/reader-gc-ccrd.yml@refs/heads/main',
            'GITHUB_RUN_ID': '1',
        }
        with patch.dict(os.environ, environment, clear=False):
            assert_workflow_context('.github/workflows/reader-gc-ccrd.yml')
            with self.assertRaises(RuntimeError):
                assert_workflow_context('.github/workflows/reader-gc-collect.yml')


if __name__ == '__main__':
    unittest.main()
