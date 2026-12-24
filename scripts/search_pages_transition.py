"""Persist, dispatch once, and reconcile one Pages search-data deployment.

A workflow completion is not a consumer receipt. Exact main revision, unique
operation ID, run result, live deployed corpus and Space state are separate
observations. Unknown dispatch outcomes must be inspected, not replayed.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import secrets
from datetime import UTC, datetime

try:
    from . import search_adopt as adoption
    from . import search_consumer_receipts as receipts
    from . import search_default_receipts as defaults
    from . import search_pages_deploy as deploy
    from . import search_space_deploy as space_deploy
    from . import search_transition as tx
    from .reader_bucket_store import HubBucketStore
    from .search_daily import bounded_get
    from .search_space_transition import search_parent_bytes, _verify_candidate_sources
except ImportError:
    import search_adopt as adoption
    import search_consumer_receipts as receipts
    import search_default_receipts as defaults
    import search_pages_deploy as deploy
    import search_space_deploy as space_deploy
    import search_transition as tx
    from reader_bucket_store import HubBucketStore
    from search_daily import bounded_get
    from search_space_transition import search_parent_bytes, _verify_candidate_sources


REV = re.compile(r'[0-9a-f]{40}\Z')
# Independently reviewed static workflow topology for this recovery only.
SUPERSESSION_WORKFLOW_BLOBS = frozenset({'a62e59ff2ac2272df619f93d6be7444d4dd717dc',
                                       'cc069b7850abae7662c166b85c2b294cc5786e18',
                                       # Same deploy topology; only preparation's pinned esbuild invocation changed.
                                       '48314066794d01036f1321a8906e72707e3f9bf8',
                                       # Same two-job deploy topology; preparation also runs the Reader refresh checks.
                                       '3c9d21d5131d9d2e695369d272c3e0bedc8e2ed3',
                                       # Same two-job deploy topology; only pinned Node and pypdf patch versions changed.
                                       '7156a0cdfc7fd6267c5e260251f29edc7f4b4897',
                                       # Same deploy topology; normal pushes and Reader refreshes resolve and preserve the live Search generation.
                                       '59b24e2eade3e8005c4ee34543049a5c0507dfaf',
                                       # Same deploy topology; only the bounded public readback wait increased for CDN propagation.
                                       'af4742cb3e2a63346dd6505c20962109510f3709'})


def _pending(store, operation: str) -> tuple[tx.Current, dict]:
    current = tx.load(store)
    pending = current.record['pending'] if current is not None else None
    if (current is None or not isinstance(pending, dict) or pending.get('site') != 'pages'
            or pending.get('operation') not in {'apply', 'rollback'} or pending.get('operation_id') != operation):
        raise ValueError('no exact pending Pages operation')
    tx.audit_history(store, current)
    if store.read_pointer() != search_parent_bytes(current):
        raise ValueError('search desired pointer changed during Pages operation')
    return current, pending


def _main(session) -> str:
    response = session.get(f'{deploy.BASE}/branches/main', timeout=20); response.raise_for_status()
    value = response.json(); revision = value.get('commit', {}).get('sha') if isinstance(value, dict) else None
    if not isinstance(revision, str) or not REV.fullmatch(revision):
        raise ValueError('Pages main revision is unavailable')
    return revision


def _space_loaded(current: tx.Current, *, api, hub, get) -> dict:
    manifest = adoption.validate_generation(hub, current.record['candidate'])
    configured, updated = space_deploy.variable(api)
    if configured != current.record['candidate']:
        raise ValueError('Space configured generation is not the candidate')
    state = api.get_space_runtime(space_deploy.SPACE)
    if state.stage != 'RUNNING' or not isinstance(state.raw, dict) or not REV.fullmatch(str(state.raw.get('sha', ''))):
        raise ValueError('Space runtime is not running a known revision')
    space_deploy.runtime(api, expected_sha=state.raw['sha'])
    receipt = receipts.observe('space', current.record['candidate'], manifest, get=get)
    if space_deploy.variable(api) != (configured, updated):
        raise ValueError('Space configuration changed during candidate observation')
    space_deploy.runtime(api, expected_sha=state.raw['sha'])
    return {'runtime_revision': state.raw['sha'], 'receipt': json.loads(receipt)}


def _load_ready_transaction(store, *, rollback: bool) -> tx.Current:
    current = tx.load(store)
    allowed = {'applying', 'verified', 'rolling-back'} if rollback else {'applying'}
    if current is None or current.record['state'] not in allowed or current.record['pending'] is not None:
        raise ValueError('search transaction is not ready for Pages')
    tx.audit_history(store, current)
    if not rollback and current.record['observed']['space']['generation'] != current.record['candidate']:
        raise ValueError('Space has not been durably observed on the candidate')
    return current


def _observe_prepare_parent(current, *, rollback, session, api, hub, get, expected_revision):
    if _main(session) != expected_revision:
        raise ValueError('Pages main differs from requested revision')
    deploy.assert_idle(session)
    if not rollback:
        _space_loaded(current, api=api, hub=hub, get=get)
    parent = current.record['parent_pointer']['desired']
    defaults.observe_pages(parent, session=session)
    observed = current.record['candidate'] if rollback else parent
    manifest = adoption.validate_generation(hub, observed)
    receipts.observe('pages', observed, manifest, get=get)
    if rollback:
        adoption.validate_generation(hub, parent)
    return parent


def _verify_prepare_parent(current, parent, *, rollback, session, api, hub, get, expected_revision):
    if _main(session) != expected_revision:
        raise ValueError('Pages main changed during intent preparation')
    defaults.observe_pages(parent, session=session)
    deploy.assert_idle(session)
    if not rollback:
        _space_loaded(current, api=api, hub=hub, get=get)


def prepare(store, *, session, api, hub, get, expected_revision: str, operation_id: str, created_at: str,
            rollback: bool = False) -> tx.Current:
    current = _load_ready_transaction(store, rollback=rollback)
    parent = _observe_prepare_parent(current, rollback=rollback, session=session, api=api, hub=hub, get=get,
                                     expected_revision=expected_revision)
    _verify_prepare_parent(current, parent, rollback=rollback, session=session, api=api, hub=hub, get=get,
                           expected_revision=expected_revision)
    return tx.start_site(store, current, site='pages', operation_id=operation_id,
                         expected_revision=expected_revision, created_at=created_at, rollback=rollback)


def apply_once(store, *, session, api, hub, get, operation_id: str) -> dict:
    current, pending = _pending(store, operation_id)
    if deploy.inspect_runs(session, operation=operation_id, not_before=pending['created_at'],
                           expected_sha=pending['expected_revision']) is not None:
        raise ValueError('Pages operation already has a run; reconcile instead of redispatch')
    if pending['operation'] == 'apply':
        _space_loaded(current, api=api, hub=hub, get=get)
        # Do not dispatch if candidate source identity differs from the
        # durable intent after the Space switch; live branches may advance.
        manifest = adoption.validate_generation(hub, current.record['candidate'])
        _verify_candidate_sources(manifest, current.record['source_revisions_sha256'])
        if store.read_pointer() != search_parent_bytes(current):
            raise ValueError('search desired pointer changed during Pages preflight')
    target = current.record['parent_pointer']['desired'] if pending['operation'] == 'rollback' else current.record['candidate']
    if pending['operation'] == 'rollback':
        adoption.validate_generation(hub, target)
    defaults.observe_pages(current.record['parent_pointer']['desired'], session=session)
    # Refuse drift or a busy/unknown queue before spending an available claim.
    # Already-spent and legacy intents still go to the journal's refusal below.
    if pending.get('write_claim', 'missing') is None:
        deploy.assert_dispatch_ready(session, expected_sha=pending['expected_revision'])
    # A run not yet visible does not prove a prior dispatch was never sent.
    # Persist a unique write claim before issuing the one allowed request.
    current = tx.claim_write(store, current, site='pages', operation=pending['operation'], operation_id=operation_id)
    tx.check_write_claim(store, current)
    deploy.dispatch(session, generation=target, operation=operation_id, expected_sha=pending['expected_revision'])
    return {'kind': 'search-pages-dispatch', 'operation': operation_id, 'dispatch_confirmed': True,
            'loaded_verified': False, 'journal_advanced': False, 'external_writers_verified': False}


def reconcile(store, *, session, api, hub, get, operation_id: str) -> dict:
    current, pending = _pending(store, operation_id)
    run = deploy.inspect_runs(session, operation=operation_id, not_before=pending['created_at'],
                              expected_sha=pending['expected_revision'])
    if run is None:
        return {'kind': 'search-pages-observation', 'operation': operation_id, 'status': 'run-not-visible',
                'journal_advanced': False, 'external_writers_verified': False}
    if run['status'] != 'completed':
        return {'kind': 'search-pages-observation', 'operation': operation_id, 'status': 'deploying',
                'run_id': run['id'], 'journal_advanced': False, 'external_writers_verified': False}
    if run['conclusion'] != 'success':
        raise ValueError('Pages deployment failed; inspect before recovery')
    # The exact operation run already succeeded. Data publication depends on
    # the live generation below, not on unrelated later Search code commits.
    deploy.assert_idle(session, allow_data_neutral=True)
    if pending['operation'] == 'apply':
        _space_loaded(current, api=api, hub=hub, get=get)
    target = current.record['parent_pointer']['desired'] if pending['operation'] == 'rollback' else current.record['candidate']
    defaults.observe_pages(current.record['parent_pointer']['desired'], session=session)
    manifest = adoption.validate_generation(hub, target)
    actual = receipts.observe('pages', target, manifest, get=get)
    if store.read_pointer() != search_parent_bytes(current):
        raise ValueError('Pages or desired pointer changed during acceptance')
    defaults.observe_pages(current.record['parent_pointer']['desired'], session=session)
    deploy.assert_idle(session, allow_data_neutral=True)
    if pending['operation'] == 'apply':
        _space_loaded(current, api=api, hub=hub, get=get)
    result = tx.observe_site(store, current, site='pages', generation=target, receipt=actual)
    status = 'parent-loaded' if pending['operation'] == 'rollback' else 'candidate-loaded'
    return {'kind': 'search-pages-observation', 'operation': operation_id, 'status': status,
            'run_id': run['id'], 'generation': target, 'sequence': result.record['sequence'],
            'journal_advanced': True, 'external_writers_verified': False}


def _current_push_deploy(session, *, main: str, since: str) -> dict:
    runs = deploy._complete_runs(session, status='completed', event='push',
                                 created='>=' + since)
    matches = [run for run in runs
               if run.get('head_sha') == main and run.get('head_branch') == 'main'
               and run.get('event') == 'push' and run.get('run_attempt') == 1
               and run.get('path', '').split('@', 1)[0] == '.github/workflows/static.yml'
               and run.get('status') == 'completed' and run.get('conclusion') == 'success'
               and deploy._timestamp(run.get('created_at')) >= deploy._timestamp(since)]
    if len(matches) != 1:
        raise ValueError('current Pages main needs one exact successful push deployment')
    return matches[0]


def recover_unclaimed_rollback(store, *, session, api, hub, get, operation_id: str) -> dict:
    """Record an already-loaded parent after an unclaimed rollback intent went stale.

    A later successful reviewed push deployment of the current main replaced the
    pending rollback without using its operation ID. Accept that state only after
    proving the intent was never claimed or dispatched, the current main's unique
    push deploy succeeded, Space still carries the candidate, and live Pages
    serves the exact parent twice.
    """
    current, pending = _pending(store, operation_id)
    if pending['operation'] != 'rollback' or pending.get('write_claim', 'missing') is not None:
        raise ValueError('only an unclaimed Pages rollback can be recovered')
    if deploy.inspect_runs(session, operation=operation_id, not_before=pending['created_at'],
                           expected_sha=pending['expected_revision']) is not None:
        raise ValueError('Pages rollback run exists; reconcile instead')
    main = _main(session)
    if main == pending['expected_revision']:
        raise ValueError('Pages main has not advanced; use apply or reconcile')
    deploy.assert_idle(session)
    run = _current_push_deploy(session, main=main, since=pending['created_at'])
    _deployment_evidence(session, run)
    parent = current.record['parent_pointer']['desired']
    default_before = defaults.observe_pages(parent, session=session)
    manifest = adoption.validate_generation(hub, parent)
    receipts.observe('pages', parent, manifest, get=get)
    _space_loaded(current, api=api, hub=hub, get=get)
    if _main(session) != main or store.read_pointer() != search_parent_bytes(current):
        raise ValueError('Pages or desired pointer changed during rollback recovery')
    deploy.assert_idle(session)
    if deploy.inspect_runs(session, operation=operation_id, not_before=pending['created_at'],
                           expected_sha=pending['expected_revision']) is not None:
        raise ValueError('Pages rollback run appeared during recovery')
    second_run = _current_push_deploy(session, main=main, since=pending['created_at'])
    if second_run.get('id') != run.get('id'):
        raise ValueError('Pages push deployment changed during rollback recovery')
    actual = receipts.observe('pages', parent, manifest, get=get)
    default_after = defaults.observe_pages(parent, session=session)
    tx._check_default(default_before, site='pages', generation=parent)
    tx._check_default(default_after, site='pages', generation=parent)
    if _main(session) != main or store.read_pointer() != search_parent_bytes(current):
        raise ValueError('Pages or desired pointer changed during rollback acceptance')
    active = tx.load(store)
    if active is None or active.head_raw != current.head_raw or active.etag != current.etag:
        raise ValueError('journal changed during rollback recovery')
    result = tx.observe_site(store, current, site='pages', generation=parent, receipt=actual)
    return {'kind': 'search-pages-unclaimed-rollback-recovery', 'operation': operation_id,
            'status': 'parent-loaded', 'main_revision': main, 'run_id': run['id'],
            'generation': parent, 'sequence': result.record['sequence'],
            'journal_advanced': True, 'external_writers_verified': False}


def abandon_unclaimed_apply(store, *, session, api, hub, get, operation_id: str) -> dict:
    """Close a stale, never-claimed Pages intent after exact parent observations."""
    current, pending = _pending(store, operation_id)
    if pending['operation'] != 'apply' or pending.get('write_claim', 'missing') is not None:
        raise ValueError('only an explicitly unclaimed Pages apply may be abandoned')
    if deploy.inspect_runs(session, operation=operation_id, not_before=pending['created_at'],
                           expected_sha=pending['expected_revision']) is not None:
        raise ValueError('Pages run exists; inspect instead of abandoning')
    if _main(session) != pending['expected_revision']:
        raise ValueError('Pages main changed before abandonment')
    deploy.assert_idle(session)
    parent = current.record['parent_pointer']['desired']
    defaults.observe_pages(parent, session=session)
    manifest = adoption.validate_generation(hub, parent)
    receipt = receipts.observe('pages', parent, manifest, get=get)
    _space_loaded(current, api=api, hub=hub, get=get)
    if _main(session) != pending['expected_revision'] or store.read_pointer() != search_parent_bytes(current):
        raise ValueError('Pages or pointer changed during abandonment')
    deploy.assert_idle(session)
    if deploy.inspect_runs(session, operation=operation_id, not_before=pending['created_at'],
                           expected_sha=pending['expected_revision']) is not None:
        raise ValueError('Pages run appeared during abandonment')
    active = tx.load(store)
    if active is None or active.head_raw != current.head_raw or active.etag != current.etag:
        raise ValueError('journal changed during abandonment')
    result = tx.observe_failed_apply(store, current, site='pages', receipt=receipt)
    return {'kind': 'search-pages-unclaimed-abandonment', 'operation': operation_id,
            'sequence': result.record['sequence'], 'external_writers_verified': False}


_SUPERSESSION_RUN_IDENTITY = ('id', 'head_sha', 'head_branch', 'path', 'display_title', 'event',
                              'status', 'conclusion', 'run_attempt', 'created_at')


def _validate_supersession_request(pending: dict, successor_revision: str, successor_run_id: int) -> None:
    if (pending['operation'] != 'apply' or not pending.get('write_claim')
            or not REV.fullmatch(successor_revision) or type(successor_run_id) is not int
            or successor_run_id <= 0 or successor_revision == pending['expected_revision']):
        raise ValueError('exact claimed apply and distinct successor required')


def _valid_succession(successor, original: dict, successor_run_id: int, successor_revision: str) -> bool:
    return (isinstance(successor, dict) and successor.get('id') == successor_run_id
            and successor.get('head_sha') == successor_revision and successor.get('head_branch') == 'main'
            and successor.get('event') == 'push' and successor.get('run_attempt') == 1
            and successor.get('path', '').split('@', 1)[0] == '.github/workflows/static.yml'
            and successor.get('status') == 'completed' and successor.get('conclusion') == 'success'
            and deploy._timestamp(successor.get('created_at')) > deploy._timestamp(original.get('created_at')))


def _inspect_supersession(*, session, operation_id: str, pending: dict,
                          successor_revision: str, successor_run_id: int) -> tuple[dict, dict]:
    original = deploy.inspect_runs(session, operation=operation_id, not_before=pending['created_at'],
                                   expected_sha=pending['expected_revision'])
    if not original or original.get('status') != 'completed' or original.get('conclusion') != 'success':
        raise ValueError('original exact Pages apply is not terminal success')
    response = session.get(f'{deploy.BASE}/actions/runs/{successor_run_id}', timeout=20)
    response.raise_for_status(); successor = response.json()
    if not _valid_succession(successor, original, successor_run_id, successor_revision):
        raise ValueError('successor is not an exact later successful Pages push deployment')
    if _main(session) != successor_revision:
        raise ValueError('Pages main differs from reviewed successor')
    deploy.assert_idle(session)
    return original, successor


def _deployment_metadata(session, run: dict) -> dict:
    response = session.get(f"{deploy.BASE}/contents/.github/workflows/static.yml",
                           params={'ref': run['head_sha']}, timeout=20)
    response.raise_for_status(); metadata = response.json()
    if not isinstance(metadata, dict) or metadata.get('sha') not in SUPERSESSION_WORKFLOW_BLOBS:
        raise ValueError('Pages workflow topology has not been reviewed')
    return metadata


def _deployment_jobs(session, run: dict) -> list:
    response = session.get(f"{deploy.BASE}/actions/runs/{run['id']}/attempts/1/jobs",
                           params={'per_page': 100}, timeout=20)
    response.raise_for_status(); body = response.json()
    if (not isinstance(body, dict) or not isinstance(body.get('jobs'), list)
            or body.get('total_count') != len(body['jobs']) or getattr(response, 'links', {}).get('next')):
        raise ValueError('Pages deployment jobs are incomplete')
    return body['jobs']


def _deployment_job(jobs: list) -> dict:
    jobs = [j for j in jobs if j.get('name') == 'deploy']
    if len(jobs) != 1 or jobs[0].get('status') != 'completed' or jobs[0].get('conclusion') != 'success':
        raise ValueError('Pages deployment job did not succeed')
    return jobs[0]


def _deployment_step(job: dict) -> dict:
    steps = [s for s in job.get('steps', []) if s.get('name') == 'Deploy to GitHub Pages']
    if len(steps) != 1 or steps[0].get('conclusion') != 'success':
        raise ValueError('Pages deploy step did not succeed')
    return steps[0]


def _deployment_evidence(session, run: dict) -> dict:
    metadata = _deployment_metadata(session, run)
    jobs = _deployment_jobs(session, run)
    job = _deployment_job(jobs)
    step = _deployment_step(job)
    start, end = step.get('started_at'), step.get('completed_at')
    if deploy._timestamp(start) > deploy._timestamp(end):
        raise ValueError('Pages deploy times are invalid')
    return {'job_id': job['id'], 'started_at': start, 'completed_at': end,
            'workflow_blob': metadata['sha']}


def _runs_without_later_deploy(session, original: dict) -> tuple[list, list]:
    response = session.get(f'{deploy.BASE}/actions/workflows/{deploy.WORKFLOW}/runs',
                           params={'per_page': 100, 'created': '>=' + original['created_at']}, timeout=20)
    response.raise_for_status(); body = response.json()
    if (not isinstance(body, dict) or not isinstance(body.get('workflow_runs'), list)
            or type(body.get('total_count')) is not int or body['total_count'] != len(body['workflow_runs'])
            or 'next' in getattr(response, 'links', {})):
        raise ValueError('Pages run inventory after apply is incomplete')
    runs = body['workflow_runs']
    if not any(all(run.get(k) == original.get(k) for k in _SUPERSESSION_RUN_IDENTITY) for run in runs):
        raise ValueError('original Pages apply is missing from the recent inventory')
    later = [run for run in runs if run.get('id') != original['id']]
    for run in later:
        deploy.failed_before_deploy(session, run, expected_sha=run.get('head_sha'))
    return runs, later


def recover_unchanged_apply(store, *, session, api, hub, get, operation_id: str) -> dict:
    """Accept a successful claimed Pages apply after main advanced without deploying.

    The original exact apply run must have succeeded with reviewed deploy evidence;
    every later workflow run must be a reviewed failure whose deploy job was skipped;
    the current main push run must be among them, and live Pages must still serve the
    exact candidate. No write is issued and the journal CAS occurs only after all
    observations are repeated.
    """
    current, pending = _pending(store, operation_id)
    if pending['operation'] != 'apply' or not pending.get('write_claim'):
        raise ValueError('only a claimed Pages apply can be accepted after main advance')
    original = deploy.inspect_runs(session, operation=operation_id, not_before=pending['created_at'],
                                   expected_sha=pending['expected_revision'])
    if not original or original.get('status') != 'completed' or original.get('conclusion') != 'success':
        raise ValueError('original exact Pages apply is not terminal success')
    _deployment_evidence(session, original)
    advanced = _main(session)
    if advanced == pending['expected_revision']:
        raise ValueError('Pages main has not advanced; use reconcile')
    runs, later = _runs_without_later_deploy(session, original)
    if not any(run.get('head_sha') == advanced and run.get('head_branch') == 'main'
               and run.get('event') == 'push' and run.get('run_attempt') == 1 for run in later):
        raise ValueError('current Pages main has no reviewed non-deploying push run')
    parent = current.record['parent_pointer']['desired']
    default_before = defaults.observe_pages(parent, session=session)
    manifest = adoption.validate_generation(hub, current.record['candidate'])
    actual = receipts.observe('pages', current.record['candidate'], manifest, get=get)
    _space_loaded(current, api=api, hub=hub, get=get)
    if _main(session) != advanced or store.read_pointer() != search_parent_bytes(current):
        raise ValueError('Pages or desired pointer changed during advanced-main recovery')
    deploy.assert_idle(session)
    default_after = defaults.observe_pages(parent, session=session)
    tx._check_default(default_before, site='pages', generation=parent)
    tx._check_default(default_after, site='pages', generation=parent)
    def projections(values):
        return [{key: run.get(key) for key in _SUPERSESSION_RUN_IDENTITY} for run in values]

    later_runs, later_again = _runs_without_later_deploy(session, original)
    if (projections(later_runs) != projections(runs) or projections(later_again) != projections(later)
            or deploy.inspect_runs(session, operation=operation_id, not_before=pending['created_at'],
                                   expected_sha=pending['expected_revision']) != original):
        raise ValueError('Pages run evidence changed during advanced-main recovery')
    result = tx.observe_site(store, current, site='pages',
                             generation=current.record['candidate'], receipt=actual)
    return {'kind': 'search-pages-advanced-main-observation', 'operation': operation_id,
            'status': 'candidate-loaded', 'main_revision': advanced, 'run_id': original['id'],
            'generation': current.record['candidate'], 'sequence': result.record['sequence'],
            'journal_advanced': True, 'external_writers_verified': False}


def _observe_supersession_parent(current, *, store, hub, get, session, api):
    parent = current.record['parent_pointer']['desired']
    default_before = defaults.observe_pages(parent, session=session)
    manifest = adoption.validate_generation(hub, parent)
    actual = receipts.observe('pages', parent, manifest, get=get)
    space_observation = _space_loaded(current, api=api, hub=hub, get=get)
    if store.read_pointer() != search_parent_bytes(current):
        raise ValueError('search pointer changed during supersession recovery')
    default_after = defaults.observe_pages(parent, session=session)
    tx._check_default(default_before, site='pages', generation=parent)
    tx._check_default(default_after, site='pages', generation=parent)
    return parent, actual, space_observation, default_before, default_after


def _canonical_supersession_evidence(current, pending: dict, operation_id: str,
                                     original: dict, original_deploy: dict, successor: dict, successor_deploy: dict,
                                     space_observation: dict, default_before: bytes, default_after: bytes,
                                     actual: bytes) -> tuple[bytes, dict]:
    # The exact parent receipt is immutable and linked from the journal; embed
    # the run/job evidence in its existing extensible details field.
    evidence = json.loads(actual)
    evidence['details']['supersession_recovery'] = {
        'operation': operation_id, 'write_claim': pending['write_claim'],
        'transaction': current.record['transition'], 'observed_head': current.head['record'],
        'original_run': {k: original.get(k) for k in _SUPERSESSION_RUN_IDENTITY},
        'original_deploy': original_deploy,
        'successor_run': {k: successor.get(k) for k in _SUPERSESSION_RUN_IDENTITY},
        'successor_deploy': successor_deploy,
        'space_observation': space_observation,
        'pages_default_before': json.loads(default_before), 'pages_default_after': json.loads(default_after),
        'external_writers_verified': False}
    try:
        from . import search_snapshot
    except ImportError:
        import search_snapshot
    canonical = search_snapshot.canonical(evidence)
    return canonical, evidence['details']['supersession_recovery']


def _run_identity_changed(original: dict, later: dict) -> bool:
    return any(original.get(k) != later.get(k) for k in _SUPERSESSION_RUN_IDENTITY)


def recover_superseded_apply(store, *, session, api, hub, get, operation_id: str,
                             successor_revision: str, successor_run_id: int, inspect_only: bool = False) -> dict:
    """Recover a claimed, successful Pages apply superseded by a parent deployment.

    Both exact runs must be terminal and immutable; actual deployed bytes and
    defaults must independently agree with the parent before the journal CAS.
    Queue checks are not a global fence: all external writers must be coordinated.
    """
    current, pending = _pending(store, operation_id)
    _validate_supersession_request(pending, successor_revision, successor_run_id)
    original, successor = _inspect_supersession(session=session, operation_id=operation_id, pending=pending,
                                                successor_revision=successor_revision,
                                                successor_run_id=successor_run_id)
    original_deploy = _deployment_evidence(session, original)
    successor_deploy = _deployment_evidence(session, successor)
    if deploy._timestamp(original_deploy['completed_at']) >= deploy._timestamp(successor_deploy['started_at']):
        raise ValueError('Pages deployment order is not established')
    parent, actual, space_observation, default_before, default_after = _observe_supersession_parent(
        current, store=store, hub=hub, get=get, session=session, api=api)
    later_original, later_successor = _inspect_supersession(
        session=session, operation_id=operation_id, pending=pending,
        successor_revision=successor_revision, successor_run_id=successor_run_id)
    if (_deployment_evidence(session, later_original) != original_deploy
            or _deployment_evidence(session, later_successor) != successor_deploy):
        raise ValueError('Pages deployment evidence changed during recovery')
    actual, recovery_evidence = _canonical_supersession_evidence(
        current, pending, operation_id, original, original_deploy, successor, successor_deploy,
        space_observation, default_before, default_after, actual)
    if (_run_identity_changed(original, later_original)
            or _run_identity_changed(successor, later_successor)):
        raise ValueError('Pages run identity changed during recovery')
    active = tx.load(store)
    if active is None or active.head_raw != current.head_raw or active.etag != current.etag:
        raise ValueError('journal changed during supersession recovery')
    if inspect_only:
        return {'kind': 'search-pages-supersession-preview', 'journal_advanced': False,
                'generation': parent, 'evidence': recovery_evidence}
    result = tx.observe_failed_apply(store, current, site='pages', receipt=actual)
    return {'kind': 'search-pages-superseded-apply-observation', 'operation': operation_id,
            'original_run': original['id'], 'successor_run': successor_run_id,
            'successor_revision': successor_revision, 'generation': parent,
            'sequence': result.record['sequence'], 'external_writers_verified': False}


def recover_failed_apply(store, *, session, hub, get, operation_id: str) -> dict:
    """Record parent after a reviewed workflow failed before deployment.

    Operators must coordinate both writers and anyone able to re-run the Pages
    workflow. A terminal response and two queue observations are not a fence;
    a failed deploy, missing run or unreviewed topology remains unresolved.
    """
    current, pending = _pending(store, operation_id)
    if pending['operation'] != 'apply':
        raise ValueError('only a failed apply can be accepted on the parent')
    run = deploy.inspect_runs(session, operation=operation_id, not_before=pending['created_at'],
                              expected_sha=pending['expected_revision'])
    if (run is None or run.get('status') != 'completed'
            or run.get('conclusion') not in {'failure', 'cancelled', 'timed_out'}):
        raise ValueError('no exact terminal failed Pages run; keep intent pending')
    deploy.failed_before_deploy(session, run, expected_sha=pending['expected_revision'])
    if _main(session) != pending['expected_revision']:
        raise ValueError('Pages main changed before failed-run recovery')
    deploy.assert_idle(session)
    parent = current.record['parent_pointer']['desired']
    defaults.observe_pages(parent, session=session)
    manifest = adoption.validate_generation(hub, parent)
    actual = receipts.observe('pages', parent, manifest, get=get)
    if _main(session) != pending['expected_revision'] or store.read_pointer() != search_parent_bytes(current):
        raise ValueError('Pages or desired pointer changed during failed-run recovery')
    defaults.observe_pages(parent, session=session)
    deploy.assert_idle(session)
    later = deploy.inspect_runs(session, operation=operation_id, not_before=pending['created_at'],
                               expected_sha=pending['expected_revision'])
    if later != run:
        raise ValueError('Pages run changed during failed-run recovery')
    deploy.failed_before_deploy(session, later, expected_sha=pending['expected_revision'])
    result = tx.observe_failed_apply(store, current, site='pages', receipt=actual)
    return {'kind': 'search-pages-failed-apply-observation', 'operation': operation_id,
            'run_id': run['id'], 'status': 'parent-loaded', 'generation': parent,
            'sequence': result.record['sequence'], 'journal_advanced': True, 'external_writers_verified': False}


def retarget_failed_apply(store, *, session, api, hub, get, operation_id: str) -> dict:
    """Retarget one claimed Pages apply after a verified pre-deployment failure.

    The original exact run must be a reviewed terminal failure whose deploy
    action was skipped; live Pages must still serve the parent and Space the
    candidate. Only then is the consumed claim cleared and bound to current main.
    """
    current, pending = _pending(store, operation_id)
    if pending['operation'] != 'apply' or not pending.get('write_claim'):
        raise ValueError('only a claimed failed Pages apply can be retargeted')
    original = deploy.inspect_runs(session, operation=operation_id, not_before=pending['created_at'],
                                   expected_sha=pending['expected_revision'])
    if (original is None or original.get('status') != 'completed'
            or original.get('conclusion') not in {'failure', 'cancelled', 'timed_out'}):
        raise ValueError('no exact terminal failed Pages run; keep intent pending')
    deploy.failed_without_deployment(session, original, expected_sha=pending['expected_revision'])
    new_main = _main(session)
    if not REV.fullmatch(new_main) or new_main == pending['expected_revision']:
        raise ValueError('Pages main has not advanced to a valid retarget revision')
    new_operation = secrets.token_hex(16)
    created_at = datetime.now(UTC).isoformat(timespec='seconds').replace('+00:00', 'Z')
    if deploy.inspect_runs(session, operation=new_operation, not_before=created_at,
                           expected_sha=new_main) is not None:
        raise ValueError('Pages run already exists for the retarget intent')
    deploy.assert_idle(session)
    parent = current.record['parent_pointer']['desired']
    defaults.observe_pages(parent, session=session)
    manifest = adoption.validate_generation(hub, parent)
    parent_receipt = receipts.observe('pages', parent, manifest, get=get)
    _space_loaded(current, api=api, hub=hub, get=get)
    if (_main(session) != new_main or store.read_pointer() != search_parent_bytes(current)
            or deploy.inspect_runs(session, operation=operation_id, not_before=pending['created_at'],
                                   expected_sha=pending['expected_revision']) != original):
        raise ValueError('Pages or run changed during failed-apply retarget')
    defaults.observe_pages(parent, session=session)
    deploy.assert_idle(session)
    if deploy.inspect_runs(session, operation=new_operation, not_before=created_at,
                           expected_sha=new_main) is not None:
        raise ValueError('Pages run appeared for the retarget intent')
    deploy.failed_without_deployment(session, original, expected_sha=pending['expected_revision'])
    result = tx.retarget_failed_apply(store, current, expected_revision=new_main,
                                      operation_id=new_operation, created_at=created_at)
    return {'kind': 'search-pages-retargeted-failed-apply', 'operation': new_operation,
            'previous_operation': operation_id, 'run_id': original['id'],
            'previous_revision': pending['expected_revision'],
            'expected_revision': new_main, 'sequence': result.record['sequence'],
            'external_writers_verified': False}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', required=True, choices=('prepare', 'rollback-prepare', 'apply', 'reconcile',
                                                          'recover-failed-apply', 'retarget-failed-apply',
                                                          'recover-unchanged-apply',
                                                          'abandon-unclaimed', 'recover-unclaimed-rollback',
                                                          'recover-superseded', 'inspect-superseded'))
    parser.add_argument('--successor-revision', default='')
    parser.add_argument('--successor-run', type=int, default=0)
    parser.add_argument('--expected-revision', default='')
    parser.add_argument('--operation', default='')
    args = parser.parse_args(argv)
    import requests
    from huggingface_hub import HfApi
    token = os.environ.get('PAGES_TOKEN', '')
    if not token: raise ValueError('existing Pages credential is required')
    session = requests.Session(); session.headers.update({'Authorization': 'Bearer ' + token,
                                                           'Accept': 'application/vnd.github+json',
                                                           'User-Agent': 'pipeline-search-pages-transition/1.0'})
    api = HfApi(token=os.environ.get('HF_TOKEN')); hub = HubBucketStore(); store = tx.S3TransitionStore()
    if args.mode in {'prepare', 'rollback-prepare'}:
        if not REV.fullmatch(args.expected_revision) or args.operation:
            raise ValueError('prepare requires one exact Pages revision and no caller operation ID')
        op = secrets.token_hex(16); now = datetime.now(UTC).isoformat(timespec='seconds').replace('+00:00', 'Z')
        print(json.dumps({'kind': 'search-pages-intent-start', 'operation': op, 'revision': args.expected_revision},
                         sort_keys=True), flush=True)
        current = prepare(store, session=session, api=api, hub=hub, get=bounded_get,
                          expected_revision=args.expected_revision, operation_id=op, created_at=now,
                          rollback=args.mode == 'rollback-prepare')
        result = {'kind': 'search-pages-intent', 'operation': op, 'sequence': current.record['sequence'],
                  'candidate': current.record['candidate'], 'site_changed': False, 'pointer_written': False}
    elif args.mode == 'apply':
        result = apply_once(store, session=session, api=api, hub=hub, get=bounded_get, operation_id=args.operation)
    elif args.mode == 'abandon-unclaimed':
        result = abandon_unclaimed_apply(store, session=session, api=api, hub=hub, get=bounded_get, operation_id=args.operation)
    elif args.mode == 'recover-unclaimed-rollback':
        result = recover_unclaimed_rollback(store, session=session, api=api, hub=hub, get=bounded_get,
                                            operation_id=args.operation)
    elif args.mode in {'recover-superseded', 'inspect-superseded'}:
        result = recover_superseded_apply(store, session=session, api=api, hub=hub, get=bounded_get,
                                          operation_id=args.operation, successor_revision=args.successor_revision,
                                          successor_run_id=args.successor_run, inspect_only=args.mode == 'inspect-superseded')
    elif args.mode == 'recover-failed-apply':
        result = recover_failed_apply(store, session=session, hub=hub, get=bounded_get, operation_id=args.operation)
    elif args.mode == 'retarget-failed-apply':
        result = retarget_failed_apply(store, session=session, api=api, hub=hub, get=bounded_get,
                                       operation_id=args.operation)
    elif args.mode == 'recover-unchanged-apply':
        result = recover_unchanged_apply(store, session=session, api=api, hub=hub, get=bounded_get,
                                         operation_id=args.operation)
    else:
        result = reconcile(store, session=session, api=api, hub=hub, get=bounded_get, operation_id=args.operation)
    print(json.dumps(result, ensure_ascii=False, sort_keys=True), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
