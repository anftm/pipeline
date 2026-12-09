"""Authorize managed Reader promotion with a Pages-local GitHub dispatch.

The publisher does not dispatch to another repository. It reserves one exact
Reader/Search pair, then requires the Pages owner's first-attempt run to pass
the claim check *while the Reader parent is still current*. Switching code or
restarting the publisher cannot free a reserved pair. Observe unknown writes;
never delete the claim or dispatch again to try to finish the same request.
"""
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import time
from uuid import uuid4

import httpx
import requests

from . import publish_reader_v3 as reader, reader_pages_release as pages
from . import reader_web_managed_authority as managed_authority, reader_web_managed_pages as managed_pages
from . import search_daily, search_daily_journal, search_default_receipts as defaults
from . import search_publication_pointer as search_pointer, search_transition as search
from .chm_gc_terminal_guard import current_state
from .reader_gc_fence import GitHubProducerFence
from .reader_gc_maintenance import DURABLE_JOURNAL
from .reader_image_history_fence import CENTRAL, WORKFLOW, _owner
from .reader_image_history_store import S3ClaimStore
from .reader_producer_scope_transition import validate_journal_binding
from .reader_web_exact_apply import guard_window
from .reader_web_exact_plan import _json

OWNER = 'vomebook'
PAGES_REPO_ID, PAGES_OWNER_ID, PAGES_WORKFLOW_ID = 1262238802, 271956776, 290900954
CENTRAL_REPO_ID, CENTRAL_WORKFLOW_ID = 1443726000, 405229108
CREATED = '%Y-%m-%dT%H:%M:%SZ'
CLAIM_STEP = 'Verify Reader publisher claim'
TARGET_STEP = 'Wait for exact Reader promotion'
OPERATION_STEP = 'Verify and execute the central v3 operation'
FINISH_STEP = 'Publish and verify managed web consumer projections'
MAX_CLAIM = 8192
LEASE_SECONDS, ADMISSION_SECONDS, TARGET_RESERVE = 85 * 60, 15 * 60, 35 * 60
RUNNING = {'in_progress'}
WAITING = {'queued', 'pending', 'in_progress'}
AFTER_TARGET = {'in_progress', 'waiting', 'requested'}


def identity(pointer):
    return {'generation': pages.hex_id(pointer['generation'], 64),
            'catalog_sha256': pages.hex_id(pointer['catalog']['sha256'], 64)}


def make_claim(parent, successor, settled, sha, run, now, *, pipeline_sha, maintenance_sha256):
    if (not re.fullmatch('[1-9][0-9]{0,19}', run or '') or parent['generation'] == successor['generation']
            or parent['catalog_sha256'] == successor['catalog_sha256']):
        raise ValueError('exact managed publisher run and distinct Reader target required')
    pages.hex_id(sha, 40)
    target = {'reader_generation': successor['generation'], 'reader_catalog_sha256': successor['catalog_sha256'],
              'search_generation': pages.hex_id(settled['generation'], 64),
              'search_head': pages.hex_id(settled['head_sha256'], 64)}
    request = {k: target[k] for k in ('reader_generation', 'reader_catalog_sha256', 'search_generation')}
    pages.hex_id(pipeline_sha, 40)
    pages.hex_id(maintenance_sha256, 64)
    request.update(reader_code_sha=sha, reader_workflow_sha=sha, reader_publisher_run=run, reader_publisher_sha=pipeline_sha)
    created = now.strftime(CREATED)
    expires = (now + timedelta(seconds=LEASE_SECONDS)).strftime(CREATED)
    operation = sha256(reader.encode([request, created, parent, target, pipeline_sha, maintenance_sha256, expires])).hexdigest()[:32]
    return dict(version=2, dispatch='operator', operation=operation, created=created, expires=expires, workflow_sha=sha,
                pipeline_run=run, pipeline_sha=pipeline_sha, maintenance_sha256=maintenance_sha256,
                parent=parent, target=target, request={**request, 'reader_refresh_id': operation})


def claim_time(value):
    if not isinstance(value, str) or not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z', value):
        raise ValueError('Pages claim and run times must be UTC at second precision')
    return datetime.strptime(value, CREATED).replace(tzinfo=timezone.utc)


def check_claim(claim, run, pipeline_sha):
    t = claim['target']
    expected = make_claim(claim['parent'], {'generation': t['reader_generation'], 'catalog_sha256': t['reader_catalog_sha256']},
                          {'generation': t['search_generation'], 'head_sha256': t['search_head']}, claim['workflow_sha'], run,
                          claim_time(claim['created']), pipeline_sha=pipeline_sha,
                          maintenance_sha256=claim['maintenance_sha256'])
    parent = claim['parent']
    if (type(claim.get('version')) is not int or expected != claim or claim['pipeline_run'] != run
            or set(parent) != {'generation', 'catalog_sha256'}):
        raise ValueError('Pages operator claim differs from the exact managed request')
    for p in (parent['generation'], parent['catalog_sha256'], t['reader_generation'], t['reader_catalog_sha256']):
        pages.hex_id(p, 64)
    return pages.claim_key(t['reader_generation'], t['search_generation'])


def read_evidence(path, label):
    raw = path.read_bytes()
    value = _json(raw, label)
    if not isinstance(value, dict) or reader.encode(value) != raw:
        raise ValueError(f'{label} must be the exact saved JSON')
    return value


def check_consumers(report, release_sha256, pointer):
    target = identity(pointer)
    receipts = report.get('consumers')
    if (report.get('pages_release_sha256') != release_sha256 or report.get('complete') is not True
            or report.get('objects_deleted') is not False or report.get('generation') != target['generation']
            or not isinstance(receipts, dict) or receipts.keys() != {'pages', 'hf'}):
        raise ValueError('consumer verification does not bind the exact Pages acceptance')
    for surface, receipt in receipts.items():
        if (not isinstance(receipt, dict) or not number(receipt.get('version'), 1) or receipt.get('surface') != surface
                or receipt.get('active') is not True or receipt.get('projection_verified') is not True
                or any(receipt.get(k) != v for k, v in target.items())):
            raise ValueError('consumer verification does not bind the exact Reader target')


def success(row):
    return row.get('status') == 'completed' and row.get('conclusion') == 'success'


def pending(row, statuses):
    return row.get('status') in statuses and row.get('conclusion') is None and 'conclusion' in row


def number(value, expected=None):
    return type(value) is int and value > 0 and (expected is None or value == expected)


def repo_identity(row, name, repo_id):
    return all(isinstance(repo, dict) and repo.get('full_name') == name and number(repo.get('id'), repo_id)
               for repo in (row.get('repository'), row.get('head_repository')))


def unique_job(job, run_id, head):
    return (number(job.get('id')) and number(job.get('run_id'), run_id) and number(job.get('run_attempt'), 1)
            and job.get('head_sha') == head)


def central_owner(fence, *, run, head, finishing):
    prefix = f'repos/{CENTRAL}'
    ref = fence.single(prefix + '/git/ref/heads/main')
    if (ref.get('ref') != 'refs/heads/main' or ref['object'].get('type') != 'commit' or ref['object'].get('sha') != head):
        raise RuntimeError('Pipeline main differs from the exact central publisher')
    endpoint = f'{prefix}/actions/runs/{run}'
    body = fence.single(endpoint + '/attempts/1/jobs?per_page=50')
    jobs = body['jobs']
    live = fence.single(endpoint)
    if (not number(live.get('id'), int(run)) or not number(live.get('run_attempt'), 1)
            or not number(live.get('workflow_id'), CENTRAL_WORKFLOW_ID)
            or not repo_identity(live, CENTRAL, CENTRAL_REPO_ID)
            or live.get('path') not in {WORKFLOW, WORKFLOW + '@refs/heads/main'}
            or live.get('head_sha') != head or live.get('head_branch') != 'main'
            or live.get('event') != 'workflow_dispatch' or live.get('display_title') != 'v3 replace-managed-web / apply'
            or not pending(live, RUNNING) or not number(body.get('total_count'), 1) or len(jobs) != 1):
        raise RuntimeError('exact central managed publisher attempt is not active')
    job, = jobs
    if (not unique_job(job, int(run), head) or job.get('name') != 'publish' or not pending(job, RUNNING)):
        raise RuntimeError('exact central managed publish job is not active')
    active, verify = (step(job, n) for n in (OPERATION_STEP, FINISH_STEP))
    if not (success(active) and pending(verify, RUNNING) if finishing else pending(active, RUNNING)):
        raise RuntimeError('exact central managed publication step is not active')


def validate_page_run(row, claim, owner_id, workflow_id, run_id):
    if (pages.matching_run([row], claim) is None or row['id'] != run_id
            or not claim_time(claim['created']) <= claim_time(row['created_at']) < claim_time(claim['expires'])
            or not number(row.get('workflow_id'), workflow_id)
            or row.get('path') not in {pages.STATIC, pages.STATIC + '@refs/heads/main'}
            or not repo_identity(row, pages.REPO, PAGES_REPO_ID)
            or not all(isinstance(actor, dict) and number(actor.get('id'), owner_id) and actor.get('login') == OWNER
                       for actor in (row.get('actor'), row.get('triggering_actor')))):
        raise ValueError('Pages request was not received by the exact owner-dispatched run')


def inspect_run(session, claim, owner_id, workflow_id, *, run_id=None):
    # Only accept an authoritative run created by an exact workflow_dispatch.
    # A failed run, wrong actor or duplicate is never permission to send again.
    run = pages.matching_run(pages.list_runs(session, created=claim['created']), claim)
    if run is None:
        if run_id is not None:
            raise ValueError('previously admitted Pages run disappeared')
        return None, None
    rid = run['id']
    if run_id is not None and rid != run_id:
        raise ValueError('Pages request was not received by the exact owner-dispatched run')
    validate_page_run(run, claim, owner_id, workflow_id, rid)
    body, more = pages.get_json(session, f'/actions/runs/{rid}/attempts/1/jobs', params={'per_page': 50})
    jobs = body.get('jobs') if isinstance(body, dict) else None
    message = 'Pages jobs do not bind the claimed run and attempt'
    if (more or not isinstance(jobs, list) or len(jobs) > 2 or type(body.get('total_count')) is not int
            or body['total_count'] != len(jobs) or any(not isinstance(j, dict) or j.get('name') not in ('prepare', 'deploy')
            or not unique_job(j, rid, claim['workflow_sha']) for j in jobs)
            or len({j['name'] for j in jobs}) != len(jobs) or len({j['id'] for j in jobs}) != len(jobs)):
        raise ValueError(message)
    prepare = next((j for j in jobs if j['name'] == 'prepare'), None)
    # Attempt job history can still look live after cancellation; read the
    # latest run, not the attempt endpoint, after reading the jobs.
    latest, more = pages.get_json(session, f'/actions/runs/{rid}')
    if more or not isinstance(latest, dict) or latest.get('created_at') != run['created_at']:
        raise ValueError('Pages request was not received by the exact owner-dispatched run')
    validate_page_run(latest, claim, owner_id, workflow_id, rid)
    if latest['status'] == 'completed' and not success(latest):
        raise RuntimeError('claimed Pages run failed; reconcile without dispatching again')
    if not (success(latest) or pending(latest, WAITING | AFTER_TARGET)):
        raise ValueError('unknown claimed Pages run status')
    if (prepare is not None and prepare.get('steps') is None and run_id is None
            and pending(latest, WAITING | AFTER_TARGET) and pending(prepare, WAITING | AFTER_TARGET)):
        # Newly visible job without its steps: keep polling, never admit it.
        return latest, None
    for name in (CLAIM_STEP, TARGET_STEP):
        step(prepare, name)
    return latest, prepare


def step(job, name):
    steps = job.get('steps') if job else []
    if not isinstance(steps, list) or any(not isinstance(s, dict) or not isinstance(s.get('name'), str) for s in steps):
        raise ValueError('invalid expected workflow step inventory')
    hits = [s for s in steps if s['name'] == name]
    if len(hits) > 1:
        raise ValueError('ambiguous expected workflow step')
    return hits[0] if hits else {}


def ready(run, prepare):
    return (run is not None and prepare is not None and pending(run, RUNNING)
            and pending(prepare, RUNNING) and success(step(prepare, CLAIM_STEP))
            and pending(step(prepare, TARGET_STEP), RUNNING))


def pages_session():
    # Provision independently: Pages-only Actions/Contents/Deployments/Variables
    # read. Never fall back to the legacy dispatch secret, even on read failure.
    token = managed_pages.token(standalone=True)
    session = requests.Session()
    session.trust_env = False
    session.headers.update({'Authorization': 'Bearer ' + token, 'Accept': 'application/vnd.github+json',
                            'Cache-Control': 'no-cache', 'Accept-Encoding': 'identity',
                            'User-Agent': 'reader-web-pages-operator'})
    return session


def public_receipt():
    with httpx.Client(timeout=18, trust_env=False, follow_redirects=False,
                      headers={'Accept-Encoding': 'identity'}) as http:
        receipt, more = managed_pages.get(http, f'{pages.RECEIPT}?reader_check={uuid4().hex}', standalone=True)
    if more:
        raise ValueError('incomplete public Pages release receipt')
    return receipt


class Operator:
    def __init__(self, session, claims, hub, journal, *, run, pipeline_sha, verify_window, verify_owner):
        self.session, self.claims, self.hub, self.journal = session, claims, hub, journal
        self.run, self.pipeline_sha = run, pipeline_sha
        self.verify_window, self.verify_owner = verify_window, verify_owner
        self.run_id = self.prepare_id = None

    def _metadata(self, sha):
        repo, more = pages.get_json(self.session, '')
        owner = repo['owner']
        if (more or repo.get('full_name') != pages.REPO or not number(repo.get('id'), PAGES_REPO_ID)
                or repo.get('default_branch') != 'main' or owner.get('login') != OWNER or owner.get('type') != 'User'
                or not number(owner.get('id'), PAGES_OWNER_ID)):
            raise ValueError('unknown Pages owner or repository')
        flow, more = pages.get_json(self.session, '/actions/workflows/static.yml')
        if (more or flow.get('path') != pages.STATIC or flow.get('state') != 'active'
                or not number(flow.get('id'), PAGES_WORKFLOW_ID)):
            raise ValueError('exact Pages publisher is not active')
        self._ref(sha)

    def _ref(self, sha):
        ref, more = pages.get_json(self.session, '/git/ref/heads/main')
        if (more or ref.get('ref') != 'refs/heads/main' or ref['object'].get('type') != 'commit'
                or ref['object'].get('sha') != sha):
            raise ValueError('Pages main differs from the approved code')

    def _maintenance(self):
        raw, _ = self.claims._get(DURABLE_JOURNAL, maximum=1024 * 1024)
        if raw is None or self.hub.read_bytes(reader.ASSETS, DURABLE_JOURNAL) != raw:
            raise RuntimeError('Reader maintenance journal views differ')
        state = _json(raw, 'maintenance journal')
        current_state(raw)  # Reuse the legacy window and per-repository restoration checks.
        if (type(state['version']) is not int or not isinstance(state['maintenance_id'], str)
                or state.get('restored') is not True or state.get('restore_errors', []) != []
                or state.get('callback_handoff_ready', False) is not False
                or (state.get('callback_handoff_stage') in ('references-retired', 'exact-terminal-bridge')
                    and state.get('callback_committed') is not True)):
            raise RuntimeError('Reader maintenance is not restored or requires recovery')
        # A restored legacy window can retain its owner, plan, stage and old
        # inventory. Check its recorded binding if present, not a future scope.
        validate_journal_binding(state)
        return raw

    def _window(self):
        if self.verify_window() is not True:
            raise RuntimeError('managed Reader publisher window is not available')

    def _before(self, reserve=0):
        now = datetime.now(timezone.utc)
        if not claim_time(self.claim['created']) <= now < claim_time(self.claim['expires']) - timedelta(seconds=reserve):
            raise TimeoutError('Pages publisher lease time budget exhausted; observe without further writes')

    def _pins(self, *, parent):
        claim = self.claim
        target = claim['target']
        state = search.load(self.journal)
        if state is None or sha256(state.head_raw).hexdigest() != target['search_head']:
            raise ValueError('Search journal changed during managed release')
        intended = search_daily_journal.terminal_pointer(state.record)
        if (self.journal.read_pointer() != intended
                or search.decode_pointer(intended)['desired'] != target['search_generation']):
            raise ValueError('Search pointer does not match the pinned terminal journal')
        defaults.observe_pages(target['search_generation'], session=self.session, standalone=True)
        self._ref(claim['workflow_sha'])
        if parent and reader.encode(pages.validate_live(public_receipt(), target['search_generation'])) != self.prior_pages:
            raise ValueError('approved prior public Pages receipt moved before Reader promotion')
        if (self.hub.read_bytes(search_pointer.BUCKET, search_pointer.KEY) != intended
                or self.journal.read_head() != (state.head_raw, state.etag)
                or self.journal.read_pointer() != intended):
            raise ValueError('Search journal or exact pointer changed during managed release')
        raw, _ = self.claims._get(reader.POINTER, maximum=64 * 1024)
        if raw is None or self.hub.read_bytes(reader.ASSETS, reader.POINTER) != raw:
            raise ValueError('Reader pointer views differ during Pages admission')
        if raw != (self.parent_raw if parent else self.target_raw):
            raise ValueError('Reader pointer moved outside the claimed phase')

    def _read_claim(self):
        raw, _ = self.claims._get(self.path, maximum=MAX_CLAIM)
        if raw != self.raw or self.hub.read_bytes(reader.ASSETS, self.path) != raw:
            raise ValueError('durable Pages claim differs on S3 or Hub')

    def _observed(self):
        return inspect_run(self.session, self.claim, PAGES_OWNER_ID, PAGES_WORKFLOW_ID, run_id=self.run_id)

    def start(self, review, proof, claim_output, *, clock=time.monotonic, sleep=time.sleep, wait=ADMISSION_SECONDS):
        managed_authority.require_selected_artifact_contract()
        # The full Search check and fresh hosted review gates precede the one
        # claim write. A moving default or Reader parent cannot spend a pair.
        settled = search_daily_journal.inspect(self.journal)
        code = proof['pages']['code_sha']
        published = search_daily.inspect_published()
        if ((published['generation'], published['transition']) != (settled['generation'], settled['pointer_transition'])
                or proof['pages']['search_generation'] != settled['generation']):
            raise ValueError('Search differs from the hosted review')
        if claim_output.exists():
            raise ValueError('Pages claim output already exists; observe only')
        self._metadata(code)
        self.maintenance = self._maintenance()
        self.parent_raw, self.target_raw = reader.encode(review['parent_pointer']), reader.encode(review['target_pointer'])
        parent, target = map(identity, (review['parent_pointer'], review['target_pointer']))
        prior = pages.validate_live(public_receipt(), settled['generation'])
        if ((prior['code_sha'], prior['workflow_sha'], prior['run_id'], prior['run_attempt'],
             prior['reader_generation'], prior['reader_catalog_sha256']) !=
                (code, code, proof['pages']['release_run'], proof['pages']['release_attempt'],
                 parent['generation'], parent['catalog_sha256'])):
            raise ValueError('prior public Pages receipt does not bind the hosted proof and Reader parent')
        managed_pages.current(review['parent_pointer'], expected=proof['pages'], expected_receipt=prior, standalone=True)
        self.prior_pages = reader.encode(prior)
        self._window()
        deadline = clock() + min(wait, ADMISSION_SECONDS)
        self.claim = make_claim(parent, target, settled, code, self.run, datetime.now(timezone.utc),
                                pipeline_sha=self.pipeline_sha, maintenance_sha256=sha256(self.maintenance).hexdigest())
        self.path = check_claim(self.claim, self.run, self.pipeline_sha)
        self.raw = reader.encode(self.claim)
        if self.claims._get(self.path, maximum=MAX_CLAIM)[0] is not None:
            raise RuntimeError('Pages request already reserved; observe existing claim, do not resend')
        self._pins(parent=True)
        if self._maintenance() != self.maintenance:
            raise ValueError('Reader maintenance journal drifted before the Pages claim')
        managed_pages.assert_no_competing_deploy(self.session, None)
        self.verify_owner(finishing=False)
        self._before(TARGET_RESERVE)
        if clock() >= deadline:
            raise TimeoutError('Pages admission timed out before claim')
        managed_authority.require_selected_artifact_contract()
        if self.claims._put(self.path, self.raw, maximum=MAX_CLAIM, IfNoneMatch='*') is not True:
            raise RuntimeError('Pages request already reserved; observe existing claim, do not resend')
        self._read_claim()
        with claim_output.open('xb') as f:
            f.write(self.raw)
        print('Waiting for the Pages owner to dispatch the exact request: ' + json.dumps(self.claim['request'], sort_keys=True), flush=True)
        while clock() < deadline:
            self._before(TARGET_RESERVE)
            run, prepare = self._observed()
            if run is not None and run['status'] == 'completed':
                raise RuntimeError('Pages publisher finished before the Reader switch')
            if ready(run, prepare):
                self.run_id, self.prepare_id = run['id'], prepare['id']
                try:
                    self._window()
                    self.check()
                    if clock() >= deadline:
                        raise TimeoutError('Pages admission timed out; observe without switching Reader')
                except Exception:
                    self.run_id = self.prepare_id = None
                    raise
                return
            sleep(min(10, max(0, deadline - clock())))
        raise TimeoutError('No authorized Pages claim receipt; observe without redispatch or switching Reader')

    def _check(self, *, parent, require_deployed=False):
        if self.run_id is None or self.prepare_id is None:
            raise RuntimeError('Pages run and prepare job have not been admitted')
        reserve = TARGET_RESERVE if parent else 0
        self._before(reserve)
        self._read_claim()
        self._pins(parent=parent)
        if self._maintenance() != self.maintenance:
            raise RuntimeError('Reader maintenance journal changed during managed apply')
        if require_deployed:
            managed_pages.assert_no_competing_deploy(self.session, None)
        else:
            managed_pages.assert_no_competing_deploy(self.session, self.run_id,
                validate_admitted=lambda row: validate_page_run(row, self.claim, PAGES_OWNER_ID,
                                                               PAGES_WORKFLOW_ID, self.run_id),
                before_read=lambda: self._before(reserve))
        self.verify_owner(finishing=not parent)
        run, prepare = self._observed()
        if prepare is None or prepare['id'] != self.prepare_id:
            raise RuntimeError('Pages prepare job differs from the admitted job')
        live_wait = ready(run, prepare)
        promoted = (not parent and success(step(prepare, CLAIM_STEP)) and success(step(prepare, TARGET_STEP))
                    and (success(prepare) if success(run) else pending(run, AFTER_TARGET)
                         and (success(prepare) or pending(prepare, AFTER_TARGET))))
        if not (live_wait or promoted):
            raise RuntimeError('Pages claim/wait is no longer admitted in this publisher interval')
        if require_deployed and not success(run):
            raise RuntimeError('cleanup requires the admitted Pages first attempt to have succeeded')
        self._before(reserve)
        return run

    def check(self):
        """Check original-parent admission for an imminent write, never target readback."""
        managed_authority.require_selected_artifact_contract()
        self._check(parent=True)
        return True

    def _published(self, claim, publication):
        self.path, self.raw = check_claim(claim, self.run, self.pipeline_sha), reader.encode(claim)
        self.claim = _json(self.raw, 'Pages claim')
        target = self.claim['target']
        if (publication.get('applied') is not True or publication.get('confirmed') is not True
                or publication.get('generation') != target['reader_generation']
                or publication.get('pages_claim_sha256') != sha256(self.raw).hexdigest()):
            raise ValueError('managed publication does not bind the Pages request')
        self.run_id, self.prepare_id = publication['pages_operator_run'], publication['pages_prepare_job']
        pointer = publication['pointer']
        if (not number(self.run_id) or not number(self.prepare_id) or identity(pointer) !=
                {'generation': target['reader_generation'], 'catalog_sha256': target['reader_catalog_sha256']}):
            raise ValueError('invalid admitted Pages operator run/job or promoted Reader pointer')
        self.parent_raw, self.target_raw = None, reader.encode(pointer)
        self._before()
        self.maintenance = self._maintenance()
        if sha256(self.maintenance).hexdigest() != claim['maintenance_sha256'] or (
                publication.get('pages_maintenance_sha256') != claim['maintenance_sha256']):
            raise ValueError('Reader maintenance journal moved after the managed switch')
        self._metadata(self.claim['workflow_sha'])
        return {'kind': 'reader-pages-release', 'status': 'deployed', 'operation': self.claim['operation'],
                'pages_run': self.run_id, 'pages_prepare_job': self.prepare_id, 'code_sha': self.claim['workflow_sha'],
                'publication_sha256': sha256(reader.encode(publication)).hexdigest()}

    def _deployed(self, *, expected=None):
        self._before()
        self._window()
        claim = self.claim
        target = claim['target']
        receipt = pages.validate_live(public_receipt(), target['search_generation'])
        if ((receipt['code_sha'], receipt['workflow_sha'], receipt['run_id'], receipt['run_attempt'],
             receipt.get('reader_refresh_id'), receipt['reader_generation'], receipt['reader_catalog_sha256']) !=
                (claim['workflow_sha'], claim['workflow_sha'], self.run_id, 1, claim['operation'],
                 target['reader_generation'], target['reader_catalog_sha256'])
                or type(receipt.get('code_proof_run_attempt')) is not int or receipt['code_proof_run_attempt'] != 1
                or type(receipt.get('code_proof_run_id')) is not int or receipt['code_proof_run_id'] <= 0):
            raise ValueError('public Pages receipt differs from the exact operator dispatch')
        # The caller and the recheck below both require these exact live bytes.
        pointer = _json(self.target_raw, 'promoted Reader pointer')
        effective = managed_pages.current(pointer, expected=expected, expected_receipt=receipt, standalone=True,
                                          admitted_run_id=self.run_id)
        if ((effective['release_run'], effective['release_attempt'], effective['code_sha'],
             effective['search_generation'], effective['reader_generation'], effective['catalog_sha256'],
             effective['full_run'], effective['full_attempt']) !=
                (self.run_id, 1, claim['workflow_sha'], target['search_generation'], target['reader_generation'],
                 target['reader_catalog_sha256'], receipt['code_proof_run_id'], receipt['code_proof_run_attempt'])):
            raise ValueError('effective Pages deployment does not bind the claimed run and receipt')
        receipt_raw = reader.encode(receipt)
        if reader.encode(reader.current(self.hub)[0]) != self.target_raw:
            raise ValueError('Pages deployment does not bind the exact Reader target')
        self._check(parent=False, require_deployed=True)
        if reader.encode(public_receipt()) != receipt_raw:
            raise RuntimeError('claimed release moved during verification')
        self._before()
        return {'pages_receipt_sha256': sha256(receipt_raw).hexdigest(), 'effective_pages': effective}

    def remaining(self):
        self._before()
        return (claim_time(self.claim['expires']) - datetime.now(timezone.utc)).total_seconds()

    def finish(self, claim, publication, *, sleep=time.sleep):
        managed_authority.require_selected_artifact_contract()
        release = self._published(claim, publication)
        self._window()
        while True:
            if success(self._check(parent=False)):
                return release | self._deployed()
            sleep(min(10, max(0, self.remaining())))

    def cleanup_guard(self, claim, publication, acceptance):
        """Reconstruct the accepted release; never wait for or admit another run."""
        managed_authority.require_selected_artifact_contract()
        release = self._published(claim, publication)
        accepted = reader.encode(acceptance)
        expected = _json(accepted, 'Pages acceptance').get('effective_pages')
        receipt_sha = pages.hex_id(acceptance.get('pages_receipt_sha256'), 64)
        if (not isinstance(expected, dict) or accepted != reader.encode(release | {
                'effective_pages': expected, 'pages_receipt_sha256': receipt_sha})):
            raise ValueError('Pages acceptance does not bind the exact managed publication')

        def check():
            self._check(parent=False, require_deployed=True)
            if reader.encode(release | self._deployed(expected=expected)) != accepted:
                raise ValueError('effective Pages deployment or receipt changed after acceptance')
            return True

        return check


def operator(session, hub):
    owner = _owner()
    run, attempt, pipeline_sha = owner
    if attempt != '1':
        raise ValueError('exact managed publisher first attempt required')

    def window():
        if _owner() != owner or guard_window(hub, True) is not True or _owner() != owner:
            raise RuntimeError('managed publisher window or owning attempt changed')
        return True

    def verify_owner(*, finishing):
        central_owner(GitHubProducerFence(), run=run, head=pipeline_sha, finishing=finishing)
        if _owner() != owner:
            raise RuntimeError('managed publisher owning attempt changed')

    return Operator(session, S3ClaimStore(), hub, search.S3TransitionStore(), run=run,
                    pipeline_sha=pipeline_sha, verify_window=window, verify_owner=verify_owner)


def main():
    import argparse
    from .reader_web_batch_cli import save_evidence

    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--claim', required=True, type=Path)
    p.add_argument('--publication', required=True, type=Path)
    p.add_argument('--output', required=True, type=Path)
    p.add_argument('--consumers-output', required=True, type=Path)
    a = p.parse_args()
    managed_authority.require_selected_artifact_contract()
    if (any(path.exists() or path.is_symlink() for path in (a.output, a.consumers_output))
            or a.output.resolve() == a.consumers_output.resolve()):
        p.error('acceptance and consumer outputs must be distinct and new')
    claim = read_evidence(a.claim, 'Pages claim')
    publication = read_evidence(a.publication, 'managed publication')
    hub = reader.CentralHubStore()
    with pages_session() as session:
        gate = operator(session, hub)
        acceptance = gate.finish(claim, publication)
        release_sha = sha256(save_evidence(a.output, acceptance)).hexdigest()
        guard = gate.cleanup_guard(claim, publication, acceptance)
        # The projection verifier writes no ACK. Keep the acceptance even if
        # either consumer never converges or the Pages deployment changes.
        with httpx.Client(timeout=30, trust_env=False, follow_redirects=False) as http:
            proof = reader.verify_generation(hub, http, publication['generation'],
                                             timeout_seconds=min(1200, max(0, gate.remaining())))
        proof['pages_release_sha256'] = release_sha
        check_consumers(proof, release_sha, publication['pointer'])
        guard()
        save_evidence(a.consumers_output, proof)


if __name__ == '__main__':
    main()
