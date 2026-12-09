"""Exercise owner-run admission and acceptance with no credentials or network."""
from contextlib import nullcontext
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path
import shlex
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import ANY, Mock, patch

import yaml

from scripts import reader_gc_retirement as retirement, reader_web_batch_cli as batch
from scripts import reader_web_batch_plan as plan, reader_web_hold_admission as admission
from scripts import reader_web_pages_operator as gate
from scripts.reader_image_history_store import WriteUnconfirmed
from scripts.search_publication_pointer import make_pointer
from tests import test_reader_web_hold_admission as hold_fixtures
from tests import test_search_daily_journal as daily_fixtures, test_search_transition as search_fixtures

CODE = 'a' * 40
PIPELINE_SHA = '2' * 40
SEARCH = 'b' * 64
OWNER = gate.PAGES_OWNER_ID
WORKFLOW = gate.PAGES_WORKFLOW_ID
PAGE_RUN = 73
PUBLISHER = '74'
PREPARE = 75
NOW = datetime(2026, 12, 7, 17, 0, tzinfo=timezone.utc)
CREATED = '2026-12-07T17:00:00Z'
EXPIRES = '2026-12-07T18:25:00Z'
ATTEMPT_JOBS = f'/actions/runs/{PAGE_RUN}/attempts/1/jobs'
CURRENT_RUN = f'/actions/runs/{PAGE_RUN}'
GOOD = {'status': 'completed', 'conclusion': 'success'}
BUSY = {'status': 'in_progress', 'conclusion': None}


def pointer(c, d):
    gen = c * 64
    ref = {'bucket': gate.reader.ASSETS, 'role': 'runtime', 'bytes': 100, 'sha256': d * 64,
           'path': f'reader-index/v3/generations/{gen}/catalog.json'}
    return {'version': 1, 'kind': 'reader-reading-pointer', 'generation': gen, 'catalog': ref, 'resources': [ref]}


def page_run(claim):
    return dict(BUSY, id=PAGE_RUN, run_attempt=1, created_at=claim['created'], workflow_id=WORKFLOW,
                path=gate.pages.STATIC, head_branch='main', event='workflow_dispatch', head_sha=CODE,
                display_title='reader-refresh/' + claim['operation'],
                repository={'full_name': gate.pages.REPO, 'id': gate.PAGES_REPO_ID},
                head_repository={'full_name': gate.pages.REPO, 'id': gate.PAGES_REPO_ID},
                actor={'login': gate.OWNER, 'id': OWNER}, triggering_actor={'login': gate.OWNER, 'id': OWNER})


def page_job():
    steps = [dict(GOOD, name=gate.CLAIM_STEP), dict(BUSY, name=gate.TARGET_STEP)]
    return dict(BUSY, id=PREPARE, name='prepare', run_id=PAGE_RUN, run_attempt=1, head_sha=CODE, steps=steps)


class Fixture(TestCase):
    def setUp(self):
        self.review = {'parent_pointer': pointer('c', 'd'), 'target_pointer': pointer('e', 'f')}
        self.maintenance_state = {'version': 1, 'kind': 'reader-maintenance-journal', 'restored': True,
                                  'maintenance_id': 'a' * 32, 'repositories': {'anftm/pipeline': {'restored': True}}}
        self.maintenance = gate.reader.encode(self.maintenance_state)
        self.maintenance_sha = sha256(self.maintenance).hexdigest()
        self.journal, _ = daily_fixtures.DailyJournalTests().complete()
        self.bind_search()
        self.job = page_job()
        self.jobs = {'total_count': 1, 'jobs': [self.job]}
        self.next_jobs = False
        self.after_jobs = Mock()
        self.repo = {'full_name': gate.pages.REPO, 'id': gate.PAGES_REPO_ID, 'default_branch': 'main',
                     'owner': {'login': gate.OWNER, 'type': 'User', 'id': OWNER}}
        self.workflow = {'path': gate.pages.STATIC, 'id': WORKFLOW, 'state': 'active'}

        def api(_, path, *, params=None):
            routes = {
                '': self.repo,
                '/git/ref/heads/main': {'ref': 'refs/heads/main', 'object': {'type': 'commit', 'sha': CODE}},
                '/actions/workflows/static.yml': self.workflow,
                CURRENT_RUN: self.run,
                ATTEMPT_JOBS: self.jobs,
                '/actions/workflows/static.yml/runs': {'total_count': len(self.listed), 'workflow_runs': self.listed},
            }
            snapshot = deepcopy(routes[path])
            if path == ATTEMPT_JOBS:
                self.after_jobs()
            return snapshot, path == ATTEMPT_JOBS and self.next_jobs

        self.api = self.patch(gate.pages, 'get_json', side_effect=api)

    def make_claim(self, *, code=CODE, run=PUBLISHER, now=NOW, pipeline_sha=PIPELINE_SHA, maintenance_sha=None):
        return gate.make_claim(*(gate.identity(self.review[k]) for k in ('parent_pointer', 'target_pointer')),
                               self.settled, code, run, now, pipeline_sha=pipeline_sha,
                               maintenance_sha256=self.maintenance_sha if maintenance_sha is None else maintenance_sha)

    def bind_search(self):
        self.settled = gate.search_daily_journal.inspect(self.journal)
        self.claim = self.make_claim()
        self.key = gate.check_claim(self.claim, PUBLISHER, PIPELINE_SHA)
        self.run = page_run(self.claim)
        self.listed = [self.run]
        self.raw = gate.reader.encode(self.claim)

    def patch(self, owner, name, **opts):
        p = patch.object(owner, name, **opts)
        self.addCleanup(p.stop)
        return p.start()

    def inspect(self, **kwargs):
        return gate.inspect_run(None, self.claim, OWNER, WORKFLOW, **kwargs)


class ClaimAndRunTests(Fixture):
    def test_v2_wire_binds_both_code_pins_and_spends_one_reader_search_pair(self):
        request = self.claim['request']
        self.assertEqual(set(self.claim), {'version', 'dispatch', 'operation', 'created', 'expires', 'workflow_sha',
                                          'pipeline_run', 'pipeline_sha', 'maintenance_sha256', 'parent', 'target', 'request'})
        self.assertEqual((self.claim['version'], self.claim['dispatch']), (2, 'operator'))
        self.assertEqual(set(request), {'reader_refresh_id', 'reader_code_sha', 'reader_workflow_sha', 'reader_generation',
                                       'reader_catalog_sha256', 'search_generation', 'reader_publisher_run', 'reader_publisher_sha'})
        self.assertEqual((self.claim['created'], self.claim['expires']), (CREATED, EXPIRES))
        self.assertEqual(self.make_claim(now=NOW.replace(microsecond=987654)), self.claim)
        self.assertEqual(self.claim['target']['search_head'], sha256(self.journal.head).hexdigest())
        self.assertEqual(self.claim['maintenance_sha256'], self.maintenance_sha)
        self.assertEqual(self.key, f'{gate.pages.PREFIX}{"e" * 64}/{SEARCH}.json')
        self.assertEqual((request['reader_publisher_run'], request['reader_publisher_sha'],
                          request['reader_code_sha'], request['reader_workflow_sha']), (PUBLISHER, PIPELINE_SHA, CODE, CODE))
        wire = {k: v for k, v in request.items() if k != 'reader_refresh_id'}
        basis = [wire, CREATED, self.claim['parent'], self.claim['target'], PIPELINE_SHA, self.maintenance_sha, EXPIRES]
        self.assertEqual(self.claim['operation'], sha256(gate.reader.encode(basis)).hexdigest()[:32])
        for change in ({'code': '9' * 40}, {'run': '76'}, {'pipeline_sha': '3' * 40}, {'maintenance_sha': '4' * 64}):
            with self.subTest(change=change):
                other = self.make_claim(**change)
                self.assertNotEqual(self.claim['operation'], other['operation'])
                self.assertEqual(gate.check_claim(other, change.get('run', PUBLISHER),
                                                  change.get('pipeline_sha', PIPELINE_SHA)), self.key)
        for change in ({'version': 1}, {'version': True}, {'dispatch': 'legacy'}, {'pipeline_sha': CODE},
                       {'created': '2026-12-07T17:00:00+00:00'}, {'created': '2026-12-07T17:00:00.000Z'},
                       {'created': '2026-12-7T17:00:00Z'}, {'expires': '2026-12-07T18:25:01Z'},
                       {'parent': gate.identity(self.review['target_pointer'])}, {'request': request | {'extra': ''}},
                       {'request': request | {'reader_publisher_run': '76'}},
                       {'request': request | {'reader_publisher_sha': CODE}}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                gate.check_claim(self.claim | change, PUBLISHER, PIPELINE_SHA)
        with self.assertRaisesRegex(ValueError, 'exact managed request'):
            gate.check_claim(self.claim, PUBLISHER, CODE)
        with self.assertRaisesRegex(ValueError, 'invalid Pages claim JSON'):
            gate._json(self.raw.replace(b'"version":2', b'"version":2,"version":2'), 'Pages claim')

    def test_unique_live_first_attempt_job_and_step(self):
        self.listed[:] = [self.run | {'status': 'queued'}]
        run, job = self.inspect(run_id=PAGE_RUN)
        self.assertEqual((run, job), (self.run, self.job))
        self.assertTrue(gate.ready(run, job))
        self.assertEqual([c.args[1] for c in self.api.call_args_list], [
            '/actions/workflows/static.yml/runs', ATTEMPT_JOBS, CURRENT_RUN])
        self.listed.clear()
        self.assertEqual(self.inspect(), (None, None))
        with self.assertRaisesRegex(ValueError, 'disappeared'):
            self.inspect(run_id=PAGE_RUN)
        self.listed.extend([self.run, self.run | {'id': 999}])
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            self.inspect()

    def test_run_detail_must_bind_owner_repo_workflow_title_and_attempt(self):
        listed = self.run.copy()
        self.listed[:] = [listed]
        for key, value in (('actor', {'login': gate.OWNER, 'id': 9}),
                           ('triggering_actor', {'login': gate.OWNER, 'id': 9}),
                           ('actor', {'login': 'other', 'id': OWNER}),
                           ('repository', {'full_name': 'other/search', 'id': gate.PAGES_REPO_ID}),
                           ('head_repository', {'full_name': gate.pages.REPO, 'id': 99}),
                           ('path', gate.pages.STATIC + '@refs/heads/private'), ('workflow_id', 99),
                           ('display_title', 'different'), ('head_sha', 'b' * 40), ('head_branch', 'other'),
                           ('run_attempt', 2), ('event', 'push'), ('created_at', '2026-12-07T16:59:59Z'),
                           ('created_at', '2026-12-07T17:00:01.000Z'), ('created_at', EXPIRES)):
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.run[key] = value
                self.inspect()
            self.run[key] = listed[key]
        self.run.update(status='completed', conclusion='cancelled')
        with self.assertRaisesRegex(RuntimeError, 'without dispatching again'):
            self.inspect()

    def test_jobs_and_wait_evidence_fail_closed(self):
        for change in ({'id': True}, {'run_id': 99}, {'run_attempt': True}, {'head_sha': 'b' * 40},
                       {'name': 'arbitrary'}, {'steps': self.job['steps'] + [self.job['steps'][0]]}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.jobs['jobs'][:] = [self.job | change]
                self.inspect()
        self.jobs['jobs'][:] = [self.job]
        self.next_jobs = True
        with self.assertRaises(ValueError):
            self.inspect()
        for status, conclusion in (('in_progress', None), ('completed', 'failure'), ('completed', 'skipped')):
            claim_step = dict(name=gate.CLAIM_STEP, status=status, conclusion=conclusion)
            job = self.job | {'steps': [claim_step, self.job['steps'][1]]}
            self.assertFalse(gate.ready(self.run, job))
        self.assertFalse(gate.ready(self.run, self.job | {'steps': self.job['steps'][:1]}))
        no_conclusion = {k: v for k, v in self.job['steps'][1].items() if k != 'conclusion'}
        self.assertFalse(gate.ready(self.run, self.job | {'steps': [self.job['steps'][0], no_conclusion]}))

    def test_incomplete_prepare_steps_allow_only_polling_of_exact_live_run(self):
        unknown_job = {k: v for k, v in self.job.items() if k != 'steps'}
        for job in (unknown_job, unknown_job | {'steps': None}, unknown_job | {'steps': []}):
            with self.subTest(job=job):
                self.jobs['jobs'][:] = [job]
                self.assertFalse(gate.ready(*self.inspect()))
                if job.get('steps') is None:
                    with self.assertRaisesRegex(ValueError, 'invalid expected workflow step inventory'):
                        self.inspect(run_id=PAGE_RUN)
        for change in (GOOD, {'steps': {}}, {'steps': [None]}, {'run_attempt': 2}, {'run_id': 74}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.jobs['jobs'][:] = [unknown_job | change]
                self.inspect()
        self.jobs['jobs'][:] = [unknown_job]
        self.after_jobs.side_effect = lambda: self.run.update(status='completed', conclusion='cancelled')
        with self.assertRaisesRegex(RuntimeError, 'without dispatching again'):
            self.inspect()

    def test_public_receipt_uses_a_fresh_standalone_read(self):
        client = Mock()
        http = self.patch(gate.httpx, 'Client', return_value=nullcontext(client))
        receipt = {'run_id': PAGE_RUN}
        read = self.patch(gate.managed_pages, 'get', return_value=(receipt, False))
        self.assertEqual(gate.public_receipt(), receipt)
        self.assertEqual(gate.public_receipt(), receipt)
        http.assert_called_with(timeout=18, trust_env=False, follow_redirects=False,
                                headers={'Accept-Encoding': 'identity'})
        first, second = read.call_args_list
        for call in (first, second):
            self.assertIs(call.args[0], client)
            base, query = call.args[1].split('?', 1)
            self.assertEqual(base, gate.pages.RECEIPT)
            self.assertRegex(query, r'^reader_check=[0-9a-f]{32}$')
            self.assertEqual(call.kwargs, {'standalone': True})
        self.assertNotEqual(first.args[1], second.args[1])
        read.return_value = receipt, True
        with self.assertRaisesRegex(ValueError, 'incomplete public Pages release receipt'):
            gate.public_receipt()


class CentralOwnerTests(TestCase):
    def setUp(self):
        repo = {'full_name': gate.CENTRAL, 'id': gate.CENTRAL_REPO_ID}
        self.run = dict(BUSY, id=int(PUBLISHER), run_attempt=1, workflow_id=gate.CENTRAL_WORKFLOW_ID,
                        repository=repo, head_repository=dict(repo), path=gate.WORKFLOW + '@refs/heads/main',
                        head_sha=PIPELINE_SHA, head_branch='main', event='workflow_dispatch',
                        display_title='v3 replace-managed-web / apply')
        self.operation = dict(BUSY, name=gate.OPERATION_STEP)
        self.verify = {'name': gate.FINISH_STEP, 'status': 'queued', 'conclusion': None}
        self.job = dict(BUSY, id=81, run_id=int(PUBLISHER), run_attempt=1, head_sha=PIPELINE_SHA,
                        name='publish', steps=[self.operation, self.verify])
        self.endpoint = f'repos/{gate.CENTRAL}/actions/runs/{PUBLISHER}'
        self.attempt_jobs = self.endpoint + '/attempts/1/jobs?per_page=50'
        self.after_jobs = Mock()

        def observe(path):
            if path == self.attempt_jobs:
                snapshot = {'total_count': 1, 'jobs': [deepcopy(self.job)]}
                self.after_jobs()
                return snapshot
            if path == self.endpoint:
                return deepcopy(self.run)
            self.assertEqual(path, f'repos/{gate.CENTRAL}/git/ref/heads/main')
            return {'ref': 'refs/heads/main', 'object': {'type': 'commit', 'sha': PIPELINE_SHA}}

        self.fence = Mock()
        self.fence.single.side_effect = observe

    def check(self, *, finishing=False):
        gate.central_owner(self.fence, run=PUBLISHER, head=PIPELINE_SHA, finishing=finishing)

    def test_exact_operation_and_finish_phases(self):
        self.check()
        with self.assertRaisesRegex(RuntimeError, 'publication step is not active'):
            self.check(finishing=True)
        self.operation.update(GOOD)
        with self.assertRaisesRegex(RuntimeError, 'publication step is not active'):
            self.check(finishing=True)  # the finish step has only been queued
        self.verify.update(BUSY)
        self.check(finishing=True)
        with self.assertRaisesRegex(RuntimeError, 'publication step is not active'):
            self.check()  # a finish step cannot authorize apply
        self.operation['conclusion'] = 'skipped'
        with self.assertRaisesRegex(RuntimeError, 'publication step is not active'):
            self.check(finishing=True)
        self.operation.update(GOOD)
        self.verify['name'] += ' copy'
        with self.assertRaisesRegex(RuntimeError, 'publication step is not active'):
            self.check(finishing=True)

    def test_running_requires_explicit_null_not_missing_or_other_falsey_conclusions(self):
        for row in (self.run, self.job, self.operation, self.verify):
            finishing = row is self.verify
            if finishing:
                self.operation.update(GOOD)
                self.verify.update(BUSY)
            with self.subTest(row=row.get('name', 'run')):
                self.check(finishing=finishing)
                del row['conclusion']
                with self.assertRaisesRegex(RuntimeError, 'not active'):
                    self.check(finishing=finishing)
                for invalid in ('', False, 'success'):
                    row['conclusion'] = invalid
                    with self.assertRaisesRegex(RuntimeError, 'not active'):
                        self.check(finishing=finishing)
                row['conclusion'] = None

    def test_current_central_attempt_is_reread_after_attempt_jobs(self):
        self.after_jobs.side_effect = lambda: self.run.update(run_attempt=2)
        with self.assertRaisesRegex(RuntimeError, 'publisher attempt is not active'):
            self.check()
        self.assertEqual([c.args[0] for c in self.fence.single.call_args_list][-2:],
                         [self.attempt_jobs, self.endpoint])


class IntervalFixture(Fixture):
    def setUp(self):
        super().setUp()
        dir_ = TemporaryDirectory()
        self.addCleanup(dir_.cleanup)
        self.output = Path(dir_.name) / 'claim.json'
        self.objects = {gate.DURABLE_JOURNAL: self.maintenance,
                        gate.reader.POINTER: gate.reader.encode(self.review['parent_pointer'])}
        self.claims = Mock()
        self.hub = Mock()
        self.claims._get.side_effect = lambda k, maximum=None: (self.objects.get(k), '"exact"')
        self.resolved_search = None

        def resolve(bucket, key):
            if (bucket, key) == (gate.search_pointer.BUCKET, gate.search_pointer.KEY):
                return self.journal.pointer if self.resolved_search is None else self.resolved_search
            self.assertEqual(bucket, gate.reader.ASSETS)
            return self.objects[key]

        self.hub.read_bytes.side_effect = resolve

        def create(k, raw, *, maximum, IfNoneMatch):
            self.assertEqual(IfNoneMatch, '*')
            self.assertEqual(maximum, gate.MAX_CLAIM)
            if k in self.objects:
                return False
            self.objects[k] = raw
            return True

        self.claims._put.side_effect = create
        self.patch(gate.search_daily, 'inspect_published', side_effect=lambda: {
            'generation': self.settled['generation'], 'transition': self.settled['pointer_transition']})
        self.default = self.patch(gate.defaults, 'observe_pages')
        self.date = self.patch(gate, 'datetime', wraps=datetime)
        self.date.now.return_value = NOW
        self.prior = {'version': 1, 'code_sha': CODE, 'workflow_sha': CODE, 'run_id': 20, 'run_attempt': 1,
                      'event': 'push', 'reader_refresh_id': None, 'search_generation': SEARCH,
                      'reader_generation': 'c' * 64, 'reader_catalog_sha256': 'd' * 64,
                      'code_proof_run_id': 20, 'code_proof_run_attempt': 1}
        self.live_receipt = self.prior
        self.patch(gate, 'public_receipt', side_effect=lambda: self.live_receipt.copy())
        self.effective = {'release_run': PAGE_RUN, 'release_attempt': 1, 'code_sha': CODE, 'search_generation': SEARCH,
                          'reader_generation': 'e' * 64, 'catalog_sha256': 'f' * 64, 'full_run': 20, 'full_attempt': 1,
                          'deployment': 38, 'deploy_job': 17}
        self.proof = {'pages': dict(self.effective, release_run=20, reader_generation='c' * 64,
                                    catalog_sha256='d' * 64, deployment=37, deploy_job=16)}

        def observe_deployment(pointer, **kwargs):
            if pointer == self.review['parent_pointer']:
                return self.proof['pages'].copy()
            self.assertEqual(pointer, self.review['target_pointer'])
            return self.effective.copy()

        self.deploy = self.patch(gate.managed_pages, 'current', side_effect=observe_deployment)
        self.competing = self.patch(gate.managed_pages, 'assert_no_competing_deploy')
        self.patch(gate.reader, 'current', side_effect=lambda _: (
            gate._json(self.objects[gate.reader.POINTER], 'Reader pointer'), {}))
        self.session = object()
        self.window = Mock(return_value=True)
        self.owner = Mock()
        self.operator = self.new_operator()
        self.clock = Mock(return_value=0)

    def new_operator(self):
        return gate.Operator(self.session, self.claims, self.hub, self.journal, run=PUBLISHER, pipeline_sha=PIPELINE_SHA,
                             verify_window=self.window, verify_owner=self.owner)

    def start(self, operator=None):
        (operator or self.operator).start(self.review, self.proof, self.output, clock=self.clock,
                                         sleep=Mock(side_effect=AssertionError('unexpected admission wait')))

    def promoted(self, **kwargs):
        self.objects[gate.reader.POINTER] = gate.reader.encode(self.review['target_pointer'])
        self.run.update(GOOD)
        self.job.update(GOOD)
        self.job['steps'][1].update(GOOD)
        self.live_receipt = dict(self.prior, event='workflow_dispatch', run_id=PAGE_RUN,
                                 reader_refresh_id=self.claim['operation'], reader_generation='e' * 64,
                                 reader_catalog_sha256='f' * 64)
        return {'applied': True, 'confirmed': True, 'generation': 'e' * 64, 'pointer': self.review['target_pointer'],
                'pages_operator_run': PAGE_RUN, 'pages_prepare_job': PREPARE,
                'pages_claim_sha256': sha256(self.raw).hexdigest(), 'pages_maintenance_sha256': self.maintenance_sha} | kwargs

    def accept(self, publication):
        return self.new_operator().finish(self.claim, publication,
                                          sleep=Mock(side_effect=AssertionError('unexpected finish wait')))


class IntervalTests(IntervalFixture):
    def setUp(self):
        super().setUp()
        # Exercise the dormant interval mechanics, not production authority.
        self.patch(gate.managed_authority, 'require_selected_artifact_contract', return_value=None)

    def test_waits_for_real_claim_step_then_accepts_only_exact_public_deployment(self):
        steps = self.job.pop('steps')
        steps[0].update(BUSY)

        def populate(_):
            self.assertEqual((self.operator.run_id, self.operator.prepare_id), (None, None))
            self.assertEqual(self.objects[gate.reader.POINTER], gate.reader.encode(self.review['parent_pointer']))
            if 'steps' not in self.job:
                self.job['steps'] = steps
            else:
                self.job['steps'][0].update(GOOD)

        sleep = Mock(side_effect=populate)
        self.operator.start(self.review, self.proof, self.output, clock=self.clock, sleep=sleep)
        self.assertEqual(sleep.call_count, 2)
        self.assertEqual(self.output.read_bytes(), self.raw)
        self.assertEqual((self.operator.run_id, self.operator.prepare_id), (PAGE_RUN, PREPARE))
        self.assertTrue(self.operator.check())
        self.claims._put.assert_called_once()
        self.default.assert_called_with(SEARCH, session=self.session, standalone=True)
        self.deploy.assert_called_once_with(self.review['parent_pointer'], expected=self.proof['pages'],
                                            expected_receipt=self.prior, standalone=True)
        self.owner.assert_called_with(finishing=False)
        self.competing.assert_called_with(self.session, PAGE_RUN, validate_admitted=ANY, before_read=ANY)
        validate_run = self.competing.call_args.kwargs['validate_admitted']
        validate_run(self.run)
        with self.assertRaisesRegex(ValueError, 'owner-dispatched'):
            validate_run(self.run | {'triggering_actor': {'login': gate.OWNER, 'id': 42}})
        self.deploy.reset_mock()
        publication = self.promoted()
        result = self.accept(publication)
        self.assertEqual((result['pages_run'], result['pages_prepare_job']), (PAGE_RUN, PREPARE))
        self.assertEqual(result['publication_sha256'], sha256(gate.reader.encode(publication)).hexdigest())
        self.assertEqual(result['pages_receipt_sha256'], sha256(gate.reader.encode(self.live_receipt)).hexdigest())
        self.assertEqual(result['effective_pages'], self.effective)
        self.deploy.assert_called_once()
        proof_call = self.deploy.call_args
        self.assertEqual(proof_call.args, (self.review['target_pointer'],))
        self.assertEqual(proof_call.kwargs['expected_receipt'], self.live_receipt)
        self.assertIs(proof_call.kwargs['standalone'], True)
        self.assertEqual(proof_call.kwargs.get('admitted_run_id'), PAGE_RUN)
        self.owner.assert_called_with(finishing=True)
        self.competing.assert_called_with(self.session, None)
        self.effective['release_run'] = PAGE_RUN + 1
        with self.assertRaisesRegex(ValueError, 'effective Pages deployment'):
            self.accept(publication)
        with self.assertRaisesRegex(ValueError, 'maintenance journal moved'):
            self.accept(publication | {'pages_maintenance_sha256': 'a' * 64})

    def test_finish_cli_saves_consumer_projections_bound_to_canonical_acceptance(self):
        self.start()
        publication = self.promoted()
        publication_path = self.output.with_name('publication.json')
        publication_path.write_bytes(gate.reader.encode(publication))
        release = self.output.with_name('pages-release.json')
        consumers = self.output.with_name('web-verification.json')
        generation = publication['generation']
        projections = {s: {'version': 1, 'surface': s, 'active': True, 'generation': generation,
                           'projection_verified': True, 'catalog_sha256': self.claim['target']['reader_catalog_sha256']}
                       for s in ('pages', 'hf')}

        def observe(_, surface, http):
            self.assertEqual(gate.read_evidence(release, 'Pages acceptance')['pages_prepare_job'], PREPARE)
            self.assertFalse(consumers.exists())
            return projections[surface]

        self.patch(gate.reader, 'observe_consumer', side_effect=observe)
        self.patch(gate, 'pages_session', side_effect=lambda: nullcontext(self.session))
        self.patch(gate, 'operator', side_effect=lambda *_: self.new_operator())
        self.patch(gate.reader, 'CentralHubStore', return_value=self.hub)
        self.patch(gate.httpx, 'Client', side_effect=lambda **_: nullcontext(Mock()))
        with patch.object(sys, 'argv', ['reader_web_pages_operator', '--claim', str(self.output),
                                        '--publication', str(publication_path), '--output', str(release),
                                        '--consumers-output', str(consumers)]):
            gate.main()
        self.assertEqual(gate.read_evidence(release, 'Pages acceptance'), self.accept(publication))
        report = gate.read_evidence(consumers, 'consumer verification')
        self.assertEqual(report['pages_release_sha256'], sha256(release.read_bytes()).hexdigest())
        self.assertEqual(report['generation'], generation)
        self.assertIs(report['complete'], True)
        self.assertEqual(report['consumers'], projections)

    def test_unavailable_window_pristine_parent_or_default_does_not_spend_pair(self):
        self.window.return_value = False
        with self.assertRaisesRegex(RuntimeError, 'window is not available'):
            self.start()
        self.window.return_value = True
        self.objects[gate.DURABLE_JOURNAL] = gate.reader.encode(self.maintenance_state | {'callback_recovery_required': True})
        with self.assertRaisesRegex(RuntimeError, 'unfinished callback'):
            self.start()
        self.objects[gate.DURABLE_JOURNAL] = self.maintenance
        self.default.side_effect = ValueError('not exact default')
        with self.assertRaisesRegex(ValueError, 'not exact default'):
            self.start()
        self.default.side_effect = None
        self.objects[gate.reader.POINTER] = gate.reader.encode(self.review['target_pointer'])
        with self.assertRaisesRegex(ValueError, 'outside the claimed phase'):
            self.start()
        self.claims._put.assert_not_called()
        self.assertFalse(self.output.exists())

    def test_metadata_requires_exact_pages_repository_owner_and_workflow(self):
        for record, key, wrong in ((self.repo, 'id', 99), (self.repo['owner'], 'id', 99),
                                   (self.repo['owner'], 'type', 'Organization'), (self.workflow, 'id', True),
                                   (self.workflow, 'state', 'disabled_manually')):
            with self.subTest(key=key, wrong=wrong), patch.dict(record, {key: wrong}):
                with self.assertRaisesRegex(ValueError, 'unknown Pages owner or repository|exact Pages publisher is not active'):
                    self.start()
        self.claims._put.assert_not_called()
        self.assertFalse(self.output.exists())

    def test_competing_deploy_blocks_claim_apply_and_cleanup(self):
        failure = ValueError('competing Pages static workflow run')
        self.competing.side_effect = failure
        with self.assertRaisesRegex(ValueError, 'competing Pages'):
            self.start()
        self.competing.assert_called_once_with(self.session, None)
        self.claims._put.assert_not_called()
        self.assertFalse(self.output.exists())
        self.competing.side_effect = None
        self.start()
        self.competing.side_effect = failure
        with self.assertRaisesRegex(ValueError, 'competing Pages'):
            self.operator.check()
        self.competing.assert_called_with(self.session, PAGE_RUN, validate_admitted=ANY, before_read=ANY)
        self.competing.side_effect = None
        publication = self.promoted()
        guard = self.new_operator().cleanup_guard(self.claim, publication, self.accept(publication))
        self.competing.side_effect = failure
        with self.assertRaisesRegex(ValueError, 'competing Pages'):
            guard()
        self.competing.assert_called_with(self.session, None)
        self.claims._put.assert_called_once()

    def test_unknown_put_or_prior_claim_never_authorizes_write_or_dispatch(self):
        self.claims._put.side_effect = WriteUnconfirmed('observe-only')
        with self.assertRaises(WriteUnconfirmed):
            self.start()
        self.claims._put.assert_called_once()
        self.claims._put.side_effect = None
        self.claims._put.return_value = False
        with self.assertRaisesRegex(RuntimeError, 'already reserved'):
            self.start(self.new_operator())
        self.assertIsNone(self.operator.run_id)
        self.assertFalse(self.output.exists())
        self.assertFalse(any('/actions/runs/' in c.args[1] for c in self.api.call_args_list))

    def test_never_use_admission_after_deadline_during_evidence(self):
        def late_evidence():
            if self.after_jobs.call_count == 2:  # final admission recheck, after the first ready snapshot
                self.clock.return_value = 15 * 60

        self.after_jobs.side_effect = late_evidence
        with self.assertRaisesRegex(TimeoutError, 'admission timed out'):
            self.start()
        self.assertEqual(self.output.read_bytes(), self.raw)
        self.assertEqual(self.objects[self.key], self.raw)
        self.assertEqual((self.operator.run_id, self.operator.prepare_id), (None, None))
        with self.assertRaisesRegex(RuntimeError, 'not been admitted'):
            self.operator.check()
        self.claims._put.assert_called_once()

    def test_parent_lease_is_rechecked_after_evidence_and_reserves_time_for_finish(self):
        self.start()
        parent_cutoff = NOW + timedelta(minutes=50)  # 85-minute lease minus the 35-minute target reserve
        self.date.now.return_value = parent_cutoff - timedelta(seconds=1)
        self.assertTrue(self.operator.check())
        self.after_jobs.side_effect = lambda: setattr(self.date.now, 'return_value', parent_cutoff)
        with self.assertRaisesRegex(TimeoutError, 'lease time budget exhausted'):
            self.operator.check()
        self.after_jobs.side_effect = None
        publication = self.promoted()
        self.date.now.return_value = NOW + timedelta(minutes=85, seconds=-1)
        acceptance = self.accept(publication)
        self.assertEqual(acceptance['pages_run'], PAGE_RUN)
        guard = self.new_operator().cleanup_guard(self.claim, publication, acceptance)
        self.assertTrue(guard())
        self.date.now.return_value += timedelta(seconds=1)
        with self.assertRaisesRegex(TimeoutError, 'lease time budget exhausted'):
            guard()
        with self.assertRaisesRegex(TimeoutError, 'lease time budget exhausted'):
            self.accept(publication)
        self.claims._put.assert_called_once()

    def test_cancellation_or_rerun_after_jobs_revokes_parent_admission(self):
        self.start()
        self.listed[:] = [deepcopy(self.run)]
        for drift, error, message in (({'status': 'completed', 'conclusion': 'cancelled'}, RuntimeError, 'failed'),
                                      ({'run_attempt': 2}, ValueError, 'does not match the Reader request')):
            with self.subTest(drift=drift), patch.dict(self.run):
                self.after_jobs.side_effect = lambda: self.run.update(drift)
                with self.assertRaisesRegex(error, message):
                    self.operator.check()
                self.assertEqual([c.args[1] for c in self.api.call_args_list][-2:], [ATTEMPT_JOBS, CURRENT_RUN])
        self.assertEqual(self.objects[gate.reader.POINTER], gate.reader.encode(self.review['parent_pointer']))
        self.claims._put.assert_called_once()

    def test_prepare_id_must_match_admission_and_saved_publication(self):
        self.start()
        with patch.dict(self.job, id=PREPARE + 1), self.assertRaisesRegex(RuntimeError, 'prepare job differs'):
            self.operator.check()
        publication = self.promoted(pages_prepare_job=PREPARE + 1)
        self.deploy.reset_mock()
        with self.assertRaisesRegex(RuntimeError, 'prepare job differs'):
            self.accept(publication)
        self.deploy.assert_not_called()
        self.claims._put.assert_called_once()

    def test_lost_claim_github_gate_parent_or_maintenance_aborts(self):
        self.start()
        for key, raw, message in ((self.key, self.raw + b'\n', 'durable Pages claim'),
                                  (gate.DURABLE_JOURNAL, self.maintenance + b'\n', 'maintenance journal changed'),
                                  (gate.reader.POINTER, gate.reader.encode(pointer('9', '8')), 'outside the claimed phase')):
            with self.subTest(key=key), patch.dict(self.objects, {key: raw}):
                with self.assertRaisesRegex((RuntimeError, ValueError), message):
                    self.operator.check()
        self.job['steps'][1].update(status='completed', conclusion='failure')
        with self.assertRaisesRegex(RuntimeError, 'no longer admitted'):
            self.operator.check()
        self.job['steps'][1].update(BUSY)
        self.prior['run_id'] += 1
        with self.assertRaisesRegex(ValueError, 'prior public Pages receipt moved'):
            self.operator.check()
        self.prior['run_id'] -= 1
        self.journal.head = None
        self.journal.etag = None
        with self.assertRaisesRegex(ValueError, 'Search journal'):
            self.operator.check()
        self.claims._put.assert_called_once()

    def assert_exact_search(self):
        original = self.journal.pointer
        head = self.journal.head
        decoded = gate.search.decode_pointer(original)
        counts = self.journal.writes, self.journal.creates, self.journal.pointer_writes
        self.assertTrue(self.operator.check())
        for previous, transition in (('8' * 64, decoded['transition']), (decoded['previous'], '9' * 32)):
            with self.subTest(previous=previous, transition=transition):
                different = make_pointer(decoded['desired'], previous, transition)
                self.journal.pointer = different
                self.resolved_search = different
                with self.assertRaisesRegex(ValueError, 'pinned terminal journal'):
                    self.operator.check()
                self.journal.pointer = original
                with self.assertRaisesRegex(ValueError, 'exact pointer changed'):
                    self.operator.check()
                self.resolved_search = None
        self.assertEqual((self.journal.head, self.journal.pointer), (head, original))
        self.assertEqual((self.journal.writes, self.journal.creates, self.journal.pointer_writes), counts)
        self.claims._put.assert_called_once()

    def test_completed_search_journal_binds_all_pointer_fields(self):
        self.start()
        self.assert_exact_search()
        self.default.side_effect = lambda *a, **k: setattr(self.journal, 'etag', '"moved"')
        with self.assertRaisesRegex(ValueError, 'journal or exact pointer changed'):
            self.operator.check()

    def test_rolled_back_search_journal_binds_the_original_parent_pointer(self):
        f = search_fixtures.SearchTransitionTests()
        f.setUp()
        current = f.begin()
        prior = search_fixtures.A
        result = gate.search.finish_rollback(f.s, current, prepared_head=current.head['record'],
            pages_receipt=search_fixtures.receipt('pages', prior), space_receipt=search_fixtures.receipt('space', prior),
            pages_default=search_fixtures.default_receipt('pages', prior), space_default=search_fixtures.default_receipt('space', prior))
        self.assertEqual(result.record['state'], 'rolled-back')
        self.journal = f.s
        self.bind_search()
        self.prior['search_generation'] = self.proof['pages']['search_generation'] = prior
        self.operator = self.new_operator()
        self.start()
        self.assert_exact_search()

    def test_waiting_and_requested_are_not_admission_or_cleanup_success(self):
        self.start()
        for status in ('waiting', 'requested'):
            with self.subTest(status=status), patch.dict(self.run, status=status):
                with self.assertRaisesRegex(RuntimeError, 'no longer admitted'):
                    self.operator.check()
        publication = self.promoted()
        self.run.update(status='waiting', conclusion=None)

        def complete(_):
            self.assertEqual(sleep.call_count, 1)
            self.run.update(GOOD)

        sleep = Mock(side_effect=complete)
        acceptance = self.new_operator().finish(self.claim, publication, sleep=sleep)
        sleep.assert_called_once()
        guard = self.new_operator().cleanup_guard(self.claim, publication, acceptance)
        for status in ('in_progress', 'waiting', 'requested'):
            with self.subTest(status=status), patch.dict(self.run, status=status, conclusion=None):
                with self.assertRaisesRegex(RuntimeError, 'first attempt to have succeeded'):
                    guard()
        for job_step in self.job['steps']:
            with patch.dict(job_step, BUSY), self.assertRaisesRegex(RuntimeError, 'no longer admitted'):
                guard()
        with patch.dict(self.job, conclusion='failure'), self.assertRaisesRegex(RuntimeError, 'no longer admitted'):
            guard()
        self.assertTrue(guard())
        self.claims._put.assert_called_once()

    def test_observing_the_exact_target_does_not_authorize_parent_writes(self):
        self.start()
        publication = self.promoted()
        acceptance = self.accept(publication)
        # The writer can observe the exact target in its cleanup phase, but
        # that observation cannot be reused as parent-write authority.
        guard = self.operator.cleanup_guard(self.claim, publication, acceptance)
        self.assertTrue(guard())
        with patch.object(self, 'live_receipt', self.prior):
            with self.assertRaisesRegex((ValueError, RuntimeError), 'outside the claimed phase|parent'):
                self.operator.check()
        self.claims._put.assert_called_once()

    def test_maintenance_allows_committed_legacy_history_but_not_unfinished_work(self):
        historical = self.maintenance_state | {
            'repositories': {'anftm/pipeline': {'restored': True}, 'example/retired': {'restored': True}},
            'restore_errors': [], 'restore_attempt_errors': [{'error': 'TimeoutError'}],
            'callback_mutation_started': True, 'callback_recovery_required': False, 'callback_committed': True,
            'callback_handoff_ready': False, 'callback_owner_run_id': '23', 'callback_plan_sha256': '4' * 64,
            'terminal_restore_exclusions': ['example/retired:actions']}
        binding = {'version': 1, 'sha256': '5' * 64, 'repositories': sorted(historical['repositories'])}
        for stage in ('references-retired', 'exact-terminal-bridge'):
            state = historical | {'callback_handoff_stage': stage}
            for journal in (state, state | {'producer_scope': binding}):
                raw = gate.reader.encode(journal)
                self.objects[gate.DURABLE_JOURNAL] = raw
                self.assertEqual(self.operator._maintenance(), raw)
        for change in ({'restored': False}, {'version': True}, {'restore_errors': [{'repository': 'anftm/pipeline'}]},
                       {'repositories': {'anftm/pipeline': {'restored': False}}}, {'repositories': {}},
                       {'callback_recovery_required': True}, {'callback_committed': False}, {'callback_handoff_ready': True},
                       {'callback_mutation_started': False, 'callback_handoff_stage': 'references-retired', 'callback_committed': False},
                       {'producer_scope': binding | {'repositories': ['anftm/pipeline']}},
                       {'producer_scope': binding, 'producer_scope_inventory_validated': 'true'}):
            with self.subTest(change=change), self.assertRaises((ValueError, RuntimeError)):
                self.objects[gate.DURABLE_JOURNAL] = gate.reader.encode(historical | change)
                self.start()
        del self.objects[gate.DURABLE_JOURNAL]
        with self.assertRaisesRegex(RuntimeError, 'maintenance journal views differ'):
            self.start()
        self.claims._put.assert_not_called()
        self.assertFalse(self.output.exists())

    def test_reconstructed_release_rechecks_live_authority(self):
        self.start()
        publication = self.promoted()
        acceptance = self.accept(publication)
        guard = self.new_operator().cleanup_guard(self.claim, publication, acceptance)
        self.assertTrue(guard())
        for value, field, changed, message in (
                (self.objects, self.key, None, 'durable Pages claim'),
                (self.run, 'run_attempt', 2, 'does not match the Reader request'),
                (self.run, 'id', PAGE_RUN + 1, 'exact owner-dispatched run'),
                (self.live_receipt, 'code_proof_run_attempt', 2, 'exact operator dispatch'),
                (self.live_receipt, 'code_proof_run_id', 99, 'effective Pages deployment'),
                (self.live_receipt, 'reader_refresh_id', '9' * 32, 'exact operator dispatch'),
                (self.effective, 'deployment', 99, 'changed after acceptance')):
            with self.subTest(field=field):
                before, value[field] = value[field], changed
                try:
                    with self.assertRaisesRegex(ValueError, message):
                        guard()
                finally:
                    value[field] = before
        self.objects[gate.DURABLE_JOURNAL] = self.maintenance + b'\n'
        with self.assertRaisesRegex(RuntimeError, 'maintenance journal changed'):
            guard()
        self.objects[gate.DURABLE_JOURNAL] = self.maintenance
        self.default.side_effect = ValueError('configured Search default moved')
        with self.assertRaisesRegex(ValueError, 'default moved'):
            guard()
        self.default.side_effect = None
        self.window.return_value = False
        with self.assertRaisesRegex(RuntimeError, 'window is not available'):
            guard()
        self.window.return_value = True
        self.assertTrue(guard())
        self.claims._put.assert_called_once()

    def test_window_checks_the_owning_attempt_on_both_sides_of_the_fence(self):
        owner = (PUBLISHER, '1', PIPELINE_SHA)
        changed = (PUBLISHER, '2', PIPELINE_SHA)
        current = self.patch(gate, '_owner', side_effect=[owner, changed, owner, changed])
        window = self.patch(gate, 'guard_window', return_value=True)
        self.patch(gate, 'S3ClaimStore', return_value=self.claims)
        self.patch(gate.search, 'S3TransitionStore', return_value=self.journal)
        guarded = gate.operator(None, self.hub)
        with self.assertRaisesRegex(RuntimeError, 'owning attempt changed'):
            guarded._window()
        window.assert_not_called()
        with self.assertRaisesRegex(RuntimeError, 'owning attempt changed'):
            guarded._window()
        window.assert_called_once_with(self.hub, True)
        self.assertEqual(current.call_count, 4)


class ManagedLiveTests(IntervalFixture):
    """The real authority gate stays closed even with exact local evidence."""

    BLOCKED = 'authenticated Pages selected-artifact ID unavailable'

    def assert_no_observations(self):
        for mock in (self.api, self.claims, self.hub, self.window, self.owner, self.deploy, self.default,
                     self.competing, self.clock, gate.public_receipt, gate.search_daily.inspect_published):
            self.assertEqual(mock.mock_calls, [])

    def test_operator_cannot_reserve_or_reuse_admission(self):
        unexpected = AssertionError('admission I/O before the selected-artifact gate')
        with (patch.object(Path, 'stat', side_effect=unexpected), patch.object(Path, 'open', side_effect=unexpected),
              patch.object(gate.search_daily_journal, 'inspect', side_effect=unexpected)):
            with self.assertRaisesRegex(RuntimeError, self.BLOCKED):
                self.start()
            self.assertEqual((self.operator.run_id, self.operator.prepare_id), (None, None))
            self.assertNotIn(self.key, self.objects)

            # Seed a previously admitted interval without calling start.
            self.objects[self.key] = self.raw
            self.operator.run_id, self.operator.prepare_id = PAGE_RUN, PREPARE
            self.operator.claim, self.operator.raw, self.operator.path = self.claim, self.raw, self.key
            self.operator.maintenance = self.maintenance
            self.operator.parent_raw = self.objects[gate.reader.POINTER]
            self.operator.prior_pages = gate.reader.encode(self.prior)
            with self.assertRaisesRegex(RuntimeError, self.BLOCKED):
                self.operator.check()
        self.assertFalse(self.output.exists())
        self.assert_no_observations()

    def test_terminal_paths_cannot_advance_with_saved_reports(self):
        cohort = hold_fixtures.HoldAdmissionTests()
        cohort.make_batch('remaining_mht_parity_anchors', 1, extension='mht', reason='parity_anchors')
        sealed = cohort.review | self.review
        row, = sealed['rows']
        raw = plan.canonical(cohort.parents, [(row['old'], row['new'])], '1' * 32, managed=True)['mht']
        sealed['canonical'] = {'mht': {'path': 'documents/web/mht/index.json', 'target_sha256': sha256(raw).hexdigest()}}
        data = {admission.MEMBER: hold_fixtures.encode(cohort.source), 'target-mht.json': raw}
        hint = retirement.record([{'bucket': gate.reader.ASSETS, 'path': row['old']['object']}], [],
                                 '1' * 32, 'catalog-replacement')
        pins = {'bundle_sha256': '1' * 64, 'review_sha256': '2' * 64}
        self.objects[self.key] = self.raw
        publication = self.promoted(**pins, retirement_hint=list(hint), hold_admission=cohort.proof(),
                                    failure_notices_retained=True, changed_rows=1)
        acceptance = {'kind': 'reader-pages-release', 'status': 'deployed', 'operation': self.claim['operation'],
                      'pages_run': PAGE_RUN, 'pages_prepare_job': PREPARE, 'code_sha': CODE,
                      'publication_sha256': sha256(gate.reader.encode(publication)).hexdigest(),
                      'pages_receipt_sha256': sha256(gate.reader.encode(self.live_receipt)).hexdigest(),
                      'effective_pages': self.effective}
        release_sha = sha256(gate.reader.encode(acceptance)).hexdigest()
        generation = publication['generation']
        consumers = {'generation': generation, 'complete': True, 'objects_deleted': False,
                     'pages_release_sha256': release_sha, 'consumers': {
                         surface: {'version': 1, 'active': True, 'surface': surface, 'generation': generation,
                                   'catalog_sha256': self.claim['target']['reader_catalog_sha256'],
                                   'projection_verified': True} for surface in ('hf', 'pages')}}
        gate.check_consumers(consumers, release_sha, publication['pointer'])

        names = ('publication', 'pages_release', 'consumers', 'output', 'hold_cleanup')
        args = SimpleNamespace(pages_claim=self.output, **{n: self.output.with_name(n + '.json') for n in names})
        for path, value in ((args.pages_claim, self.claim), (args.pages_release, acceptance), (args.consumers, consumers)):
            path.write_bytes(gate.reader.encode(value))
        out_release, out_consumers = (self.output.with_name(n) for n in ('new-release.json', 'new-consumers.json'))
        cps, client, store = Mock(), Mock(), Mock()
        unexpected = AssertionError('terminal I/O before the selected-artifact gate')
        for module, name in ((gate, 'pages_session'), (gate.reader, 'CentralHubStore'), (gate.httpx, 'Client'),
                             (batch, 'ConditionalCheckpointStore'), (batch, 'live')):
            self.patch(module, name, side_effect=unexpected)

        def cli(main, *argv):
            with patch.object(sys, 'argv', [main.__module__, *map(str, argv)]):
                main()

        unmarked = {k: v for k, v in publication.items() if not k.startswith('pages_')}
        for label, report in (
                ('missing-file', None), ('absent-metadata', unmarked),
                ('partial', unmarked | {'pages_prepare_job': PREPARE}),
                ('malformed', publication | {'pages_claim_sha256': []}),
                ('mismatched', publication | {'pages_claim_sha256': '0' * 64}), ('synthetic-full', publication)):
            if report is not None:
                args.publication.write_bytes(gate.reader.encode(report))
            operations = {
                'finish': lambda: self.accept(report),
                'cleanup_guard': lambda: self.operator.cleanup_guard(self.claim, report, acceptance),
                'managed_live': lambda: batch.managed_live(args, pins, sealed, data, cps, client, store),
                'operator CLI': lambda: cli(gate.main, '--claim', args.pages_claim, '--publication', args.publication,
                                            '--output', out_release, '--consumers-output', out_consumers),
                'batch live CLI': lambda: cli(batch.main, 'live', '--managed', '--resource-json', gate.reader.encode(pins).decode(),
                                              '--pages-claim', args.pages_claim, '--publication', args.publication,
                                              '--pages-release', args.pages_release, '--consumers', args.consumers,
                                              '--output', args.output, '--hold-cleanup', args.hold_cleanup),
            }
            with patch.object(Path, 'open', side_effect=unexpected), patch.object(Path, 'stat', side_effect=unexpected):
                for name, operation in operations.items():
                    with self.subTest(report=label, operation=name), self.assertRaisesRegex(RuntimeError, self.BLOCKED):
                        operation()
        for mock in (cps, client, store):
            self.assertEqual(mock.mock_calls, [])
        self.assert_no_observations()
        self.assertFalse(any(p.exists() for p in (out_release, out_consumers, args.output, args.hold_cleanup)))


class WorkflowTests(TestCase):
    def test_managed_lane_carries_the_same_evidence_and_does_not_dispatch(self):
        workflows = Path(__file__).resolve().parents[1] / '.github/workflows'
        pipeline = yaml.safe_load((workflows / 'reader-v3-publish.yml').read_text())
        inventory = yaml.safe_load((workflows / 'search-directory-tests.yml').read_text())
        inputs = pipeline[True]['workflow_dispatch']['inputs']
        self.assertEqual(set(inputs), {
            'automation_id', 'operation', 'resource_json', 'recovery_phase', 'expected_parent', 'surface', 'apply'})
        self.assertIn('replace-managed-web', inputs['operation']['options'])
        job = pipeline['jobs']['publish']
        steps = job['steps']
        block = steps[0]
        self.assertEqual(block['if'], "inputs.operation == 'replace-managed-web'")
        self.assertTrue({'uses', 'env', 'continue-on-error'}.isdisjoint(block))
        self.assertNotIn('continue-on-error', job)
        self.assertIn('authenticated Pages selected-artifact ID unavailable', block['run'])
        self.assertEqual(block['run'].splitlines()[-1], 'exit 1')
        operation = next(s for s in steps if s.get('id') == 'operation')
        managed = next(s for s in steps if s.get('name') == gate.FINISH_STEP)
        self.assertEqual(operation['name'], gate.OPERATION_STEP)
        self.assertEqual(managed['if'], "steps.operation.outputs.changed == 'true' && inputs.operation == 'replace-managed-web'")
        self.assertNotIn('READER_PAGES_DISPATCH_TOKEN', managed['env'])
        self.assertNotIn('READER_WEB_PAGES_PROOF_TOKEN', managed['env'])
        self.assertIn('READER_WEB_PAGES_READ_TOKEN', managed['env'])
        claim, publication, acceptance, verify = ('output/v3/' + p for p in (
            'pages-operator-claim.json', 'publication.json', 'pages-release.json', 'web-verification.json'))

        def commands(script):
            return [shlex.split(line) for line in script.replace('\\\n', ' ').splitlines() if line.strip().startswith('python ')]

        apply, = (c for c in commands(operation['run']) if c[3:6] == ['scripts.reader_web_batch_cli', 'apply', '--managed'])
        self.assertEqual(apply[-4:], ['--pages-claim', claim, '--output', publication])
        self.assertNotIn('verify-generation', managed['run'])
        finish, live = commands(managed['run'])
        self.assertEqual(finish[:4], ['python', '-B', '-m', 'scripts.reader_web_pages_operator'])
        self.assertCountEqual(zip(finish[4::2], finish[5::2], strict=True), [
            ('--claim', claim), ('--publication', publication), ('--output', acceptance), ('--consumers-output', verify)])
        self.assertEqual(live, ['python', '-B', '-m', 'scripts.reader_web_batch_cli', 'live', '--managed',
                                '--resource-json', '$review', '--pages-claim', claim, '--pages-release', acceptance,
                                '--publication', publication, '--consumers', verify,
                                '--output', 'output/v3/web-batch-object-readback.json',
                                '--hold-cleanup', 'output/v3/web-hold-cleanup.json'])
        for name, legacy_report in (('Publish and verify exact web consumer projections', verify),
                                    ('Publish and verify automatic web profile on both sites',
                                     'output/v3/format-automation-verification.json')):
            legacy = next(s for s in steps if s.get('name') == name)
            dispatch, projections, *_ = commands(legacy['run'])
            self.assertEqual(dispatch, ['python', '-B', '-m', 'scripts.reader_pages_release',
                                        '--publication', publication, '--output', acceptance])
            self.assertEqual(projections, ['python', 'scripts/publish_reader_v3.py', 'verify-generation',
                                           '--expected-parent', '$generation', '--wait-seconds', '1200',
                                           '--output', legacy_report])
            self.assertIn('READER_PAGES_DISPATCH_TOKEN', legacy['env'])
            self.assertNotIn('--pages-claim', legacy['run'])
            self.assertNotIn('--consumers-output', legacy['run'])
        self.assertIn('scripts.reader_web_hold_finish', legacy['run'])
        report = next(s for s in steps if s.get('with', {}).get('name') == 'v3-publication-report')
        self.assertEqual(report['if'], 'always()')
        self.assertIn('output/v3/*.json', report['with']['path'].splitlines())
        publisher = next(s['run'] for s in steps if s.get('name') == 'Test managed web preparation and release gate')
        directory = next(s['run'] for s in inventory['jobs']['tests']['steps']
                         if s.get('name') == 'Verify web typography and exact one-row replacement')
        for mod in ('test_reader_web_pages_operator', 'test_reader_web_managed_paths', 'test_reader_web_hold_admission'):
            self.assertIn('tests.' + mod, publisher.split())
            self.assertIn('tests.' + mod, directory.split())

    def test_offline_managed_acceptance_and_compatibility_run_in_directory_ci(self):
        from fnmatch import fnmatchcase

        path = Path(__file__).resolve().parents[1] / '.github/workflows/search-directory-tests.yml'
        workflow = yaml.safe_load(path.read_text())
        paths = workflow[True]['push']['paths']
        steps = workflow['jobs']['tests']['steps']
        step = next(s for s in steps if s.get('name') == 'Verify offline managed Web evidence and publisher compatibility')
        self.assertTrue({'if', 'env', 'continue-on-error'}.isdisjoint(step))
        modules = shlex.split(step['run'])
        for stem in ('reader_web_managed_authority', 'reader_web_managed_compare', 'reader_web_managed_projection',
                     'reader_web_pages_artifact', 'reader_web_managed_wire', 'reader_web_live_evidence',
                     'publish_reader_v3'):
            self.assertIn('tests.test_' + stem, modules)
            for source in (f'scripts/{stem}.py', f'tests/test_{stem}.py'):
                self.assertTrue(any(fnmatchcase(source, pattern) for pattern in paths), source)
        for source in ('scripts/reader_web_managed_space.py', 'scripts/reader_web_hold_finish.py'):
            self.assertTrue(any(fnmatchcase(source, pattern) for pattern in paths), source)
