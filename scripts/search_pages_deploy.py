"""Correlate one explicitly dispatched Pages deployment with a durable intent.

Dispatch and run discovery are separate on purpose: if a response is lost,
inspect the unique operation ID and live site before considering any recovery.
A GitHub run result alone is not proof of the site's loaded generation.
"""
from __future__ import annotations

import re
import time
from datetime import datetime

try:
    from .search_publication_pointer import _generation
except ImportError:
    from search_publication_pointer import _generation


REPO = "vomebook/search"
BASE = f"https://api.github.com/repos/{REPO}"
WORKFLOW = "static.yml"
OPERATION = re.compile(r"[0-9a-f]{32}\Z")
SHA = re.compile(r"[0-9a-f]{40}\Z")
BUSY = "Pages deployment is active, queued or incomplete to inspect"
# Reviewed topology: the preparation job cannot deploy, and the only deploy
# job requires its success. An exact workflow blob selects the topology.
RECOVERY_WORKFLOW_BLOBS = frozenset({'3e13f0e4c9ca38d4019151cf07becc756d8da1f0'})
PREPARE_RECOVERY_WORKFLOW_BLOBS = frozenset({'cc069b7850abae7662c166b85c2b294cc5786e18',
                                              # Same two-job topology with the reviewed Reader refresh preparation.
                                              '3c9d21d5131d9d2e695369d272c3e0bedc8e2ed3',
                                              # Same topology; only pinned Node and pypdf patch versions changed.
                                              '7156a0cdfc7fd6267c5e260251f29edc7f4b4897',
                                              # Same topology; normal pushes and Reader refreshes resolve and preserve the live Search generation.
                                              '59b24e2eade3e8005c4ee34543049a5c0507dfaf',
                                              # Same topology; only the bounded public readback wait increased for CDN propagation.
                                              'af4742cb3e2a63346dd6505c20962109510f3709'})
# Only reviewed workflow blobs make normal push and Reader-refresh Pages
# deployments data-neutral against the generation already live.
DATA_NEUTRAL_WORKFLOW_BLOBS = frozenset({'59b24e2eade3e8005c4ee34543049a5c0507dfaf',
                                         'af4742cb3e2a63346dd6505c20962109510f3709'})


def _operation(value: str) -> str:
    if not isinstance(value, str) or not OPERATION.fullmatch(value):
        raise ValueError("invalid Pages operation identity")
    return value


def run_name(operation: str) -> str:
    return f"search-transition/{_operation(operation)}"


def _timestamp(value: str) -> datetime:
    if not isinstance(value, str) or not value.endswith("Z"):
        raise ValueError("invalid UTC timestamp")
    try:
        return datetime.fromisoformat(value)
    except ValueError as error:
        raise ValueError("invalid UTC timestamp") from error


def _matching_runs(runs: list, name: str) -> dict | None:
    if not isinstance(runs, list):
        raise TypeError("invalid Pages run list")
    matches = [run for run in runs if isinstance(run, dict) and run.get("display_title") == name]
    if len(matches) > 1:
        raise ValueError("duplicate Pages runs for one operation; inspect before recovery")
    return matches[0] if matches else None


def _run_matches_identity(run: dict, path, expected_sha: str) -> bool:
    return not (
        type(run.get("id")) is not int or run["id"] <= 0
        or type(run.get("run_attempt")) is not int or run["run_attempt"] != 1
        or run.get("event") != "workflow_dispatch"
        or run.get("head_branch") != "main" or run.get("head_sha") != expected_sha
        or not isinstance(path, str) or path.split("@", 1)[0] != ".github/workflows/static.yml"
    )


def _validate_run_status(run: dict) -> None:
    if run.get("status") not in {"requested", "queued", "waiting", "pending", "in_progress", "completed"}:
        raise ValueError("unknown Pages run status")
    if run["status"] == "completed" and not isinstance(run.get("conclusion"), str):
        raise ValueError("completed Pages run has no conclusion")


def matching_run(runs: list, *, operation: str, not_before: str, expected_sha: str) -> dict | None:
    """Fail closed on duplicate, malformed, stale or differently pinned runs."""
    name = run_name(operation)
    start = _timestamp(not_before)
    if not isinstance(expected_sha, str) or not SHA.fullmatch(expected_sha):
        raise ValueError("invalid expected Pages revision")
    run = _matching_runs(runs, name)
    if run is None:
        return None
    path = run.get("path")
    if not _run_matches_identity(run, path, expected_sha) or _timestamp(run.get("created_at")) < start:
        raise ValueError("Pages run does not match its operation intent")
    _validate_run_status(run)
    return run


RUN_LIST_ATTEMPTS = 5
RUN_LIST_RETRY_SECONDS = 1.0


def _complete_runs(session, **filters) -> list:
    """Require one complete page; a partial run inventory is not evidence of absence.

    GitHub's filtered run inventory can transiently report a matching total_count
    with an empty or stale page around a run transition. Retry only while the
    response remains structurally a single unpaginated page; accept it only when
    total_count equals the exact returned rows.
    """
    for attempt in range(RUN_LIST_ATTEMPTS):
        response = session.get(f"{BASE}/actions/workflows/{WORKFLOW}/runs",
                               params={"per_page": 100, **filters}, timeout=20)
        response.raise_for_status()
        body = response.json()
        if not isinstance(body, dict) or not isinstance(body.get("workflow_runs"), list):
            raise TypeError("invalid Pages workflow runs response")
        if "next" in getattr(response, "links", {}):
            raise ValueError("Pages run list is paginated; narrow the inspection window")
        runs = body["workflow_runs"]
        if type(body.get("total_count")) is int and body["total_count"] == len(runs):
            return runs
        if attempt + 1 < RUN_LIST_ATTEMPTS:
            time.sleep(RUN_LIST_RETRY_SECONDS)
    raise ValueError("Pages run list is incomplete")


def _workflow_blob(session, revision: str) -> str:
    response = session.get(f'{BASE}/contents/.github/workflows/static.yml',
                           params={'ref': revision}, timeout=20)
    response.raise_for_status()
    metadata = response.json()
    blob = metadata.get('sha') if isinstance(metadata, dict) else None
    if (not isinstance(metadata, dict) or metadata.get('type') != 'file'
            or not isinstance(blob, str) or not SHA.fullmatch(blob)):
        raise ValueError('Pages workflow topology is not available for review')
    return blob


def _data_neutral_activity(session, run: dict) -> bool:
    """Recognize only reviewed push/Reader deployments that preserve live data."""
    if not isinstance(run, dict):
        return False
    path = run.get('path')
    if (run.get('head_branch') != 'main' or not isinstance(path, str)
            or path.split('@', 1)[0] != '.github/workflows/static.yml'):
        return False
    event, title, revision = run.get('event'), run.get('display_title'), run.get('head_sha')
    if event == 'push':
        pass
    elif event == 'workflow_dispatch' and isinstance(title, str) and title.startswith('reader-refresh/'):
        pass
    else:
        return False
    if not isinstance(revision, str) or not SHA.fullmatch(revision):
        return False
    return _workflow_blob(session, revision) in DATA_NEUTRAL_WORKFLOW_BLOBS


def assert_idle(session, *, allow_data_neutral: bool = False) -> None:
    """Never dispatch into a Pages queue whose ordering can cancel pending work.

    Finalization observations may proceed while a reviewed data-neutral push
    or Reader-refresh Pages deployment is active; any transition, override,
    unreviewed or unknown activity remains fail-closed.
    """
    for state in ("in_progress", "queued", "waiting", "pending", "requested"):
        runs = _complete_runs(session, status=state)
        if not runs:
            continue
        if not allow_data_neutral or any(not _data_neutral_activity(session, run) for run in runs):
            raise ValueError(BUSY)


def _validate_failed_run_identity(run: dict, expected_sha: str) -> int:
    run_id = run.get('id') if isinstance(run, dict) else None
    if (type(run_id) is not int or run_id <= 0 or run.get('run_attempt') != 1
            or not isinstance(expected_sha, str) or not SHA.fullmatch(expected_sha)):
        raise ValueError('invalid failed Pages run identity')
    return run_id


def _reviewed_workflow_preparation(session, expected_sha: str) -> str:
    # Job names alone do not prove the topology: another workflow version could
    # deploy from a different job. Refuse new revisions until independently
    # reviewed and explicitly added; never execute or evaluate remote YAML.
    response = session.get(f'{BASE}/contents/.github/workflows/static.yml',
                           params={'ref': expected_sha}, timeout=20)
    response.raise_for_status()
    metadata = response.json()
    if not isinstance(metadata, dict) or metadata.get('type') != 'file':
        raise ValueError('Pages workflow topology is not reviewed for failed-run recovery')
    blob = metadata.get('sha')
    if blob in RECOVERY_WORKFLOW_BLOBS:
        preparation = 'source-checks'
    elif blob in PREPARE_RECOVERY_WORKFLOW_BLOBS:
        preparation = 'prepare'
    else:
        raise ValueError('Pages workflow topology is not reviewed for failed-run recovery')
    return preparation


def _failed_run_jobs(session, run_id: int) -> list:
    response = session.get(f'{BASE}/actions/runs/{run_id}/attempts/1/jobs', params={'per_page': 100}, timeout=20)
    response.raise_for_status()
    body = response.json()
    if (not isinstance(body, dict) or not isinstance(body.get('jobs'), list)
            or type(body.get('total_count')) is not int or body['total_count'] != len(body['jobs'])
            or getattr(response, 'links', {}).get('next')):
        raise ValueError('Pages failed-run job list is incomplete')
    return body['jobs']


def _failed_run_deployment_jobs(jobs: list, preparation: str) -> tuple[dict, dict]:
    if (len(jobs) != 2 or any(not isinstance(job, dict) for job in jobs)
            or {job.get('name') for job in jobs} != {preparation, 'deploy'}):
        raise ValueError('Pages failed-run jobs differ from the pinned workflow')
    source = next(job for job in jobs if job['name'] == preparation)
    deployment = next(job for job in jobs if job['name'] == 'deploy')
    return source, deployment


def _validate_skipped_deployment(source: dict, deployment: dict) -> None:
    if (source.get('status') != 'completed' or source.get('conclusion') not in {'failure', 'cancelled', 'timed_out'}
            or deployment.get('status') != 'completed' or deployment.get('conclusion') != 'skipped'):
        raise ValueError('Pages deployment may have started; keep intent pending')
    steps = deployment.get('steps')
    if not isinstance(steps, list) or any(not isinstance(step, dict) or step.get('conclusion') != 'skipped' for step in steps):
        raise ValueError('Pages deploy step status is unknown; keep intent pending')


def failed_before_deploy(session, run: dict, *, expected_sha: str) -> None:
    """Accept only the known pinned workflow and an unstarted deployment job."""
    run_id = _validate_failed_run_identity(run, expected_sha)
    preparation = _reviewed_workflow_preparation(session, expected_sha)
    jobs = _failed_run_jobs(session, run_id)
    source, deployment = _failed_run_deployment_jobs(jobs, preparation)
    _validate_skipped_deployment(source, deployment)


def _validate_predeploy_action_failure(source: dict, deployment: dict) -> None:
    if (source.get("status") != "completed" or source.get("conclusion") != "success"
            or deployment.get("status") != "completed"
            or deployment.get("conclusion") not in {"failure", "cancelled", "timed_out"}):
        raise ValueError("Pages deployment job did not fail before deployment")
    steps = deployment.get("steps")
    if not isinstance(steps, list) or not steps or any(not isinstance(step, dict) for step in steps):
        raise ValueError("Pages deployment steps are unknown; keep intent pending")
    actions = [step for step in steps if step.get("name") == "Deploy to GitHub Pages"]
    readbacks = [step for step in steps if step.get("name") == "Read back the public Pages release"]
    if len(actions) != 1 or len(readbacks) != 1:
        raise ValueError("Pages deployment steps differ from the pinned workflow")
    if (actions[0].get("conclusion") != "skipped" or readbacks[0].get("conclusion") != "skipped"):
        raise ValueError("Pages deployment may have started; keep intent pending")
    action_index, readback_index = steps.index(actions[0]), steps.index(readbacks[0])
    if readback_index != action_index + 1:
        raise ValueError("Pages deployment steps differ from the pinned workflow")
    before = steps[:action_index]
    failures = [step for step in before if step.get("conclusion") in {"failure", "cancelled", "timed_out"}]
    if (not before or any(step.get("status") != "completed" for step in before)
            or any(step.get("conclusion") not in {"success", "failure", "cancelled", "timed_out", "skipped"}
                   for step in before)
            or len(failures) != 1 or before[-1] is not failures[0]):
        raise ValueError("Pages deployment pre-action failure is not exact")


def failed_without_deployment(session, run: dict, *, expected_sha: str) -> None:
    """Accept reviewed failures that terminated before the deploy action ran."""
    run_id = _validate_failed_run_identity(run, expected_sha)
    preparation = _reviewed_workflow_preparation(session, expected_sha)
    jobs = _failed_run_jobs(session, run_id)
    source, deployment = _failed_run_deployment_jobs(jobs, preparation)
    if deployment.get("status") != "completed":
        raise ValueError("Pages deployment may have started; keep intent pending")
    if deployment.get("conclusion") == "skipped":
        _validate_skipped_deployment(source, deployment)
    else:
        _validate_predeploy_action_failure(source, deployment)


def inspect_runs(session, *, operation: str, not_before: str, expected_sha: str) -> dict | None:
    """Read a bounded run set; pagination or errors are unknown, never absent."""
    _timestamp(not_before)
    runs = _complete_runs(session, created=">=" + not_before)
    return matching_run(runs, operation=operation, not_before=not_before, expected_sha=expected_sha)


def assert_dispatch_ready(session, *, expected_sha: str) -> None:
    """Check the exact main revision and idle inventory; these reads are not a writer fence."""
    if not isinstance(expected_sha, str) or not SHA.fullmatch(expected_sha):
        raise ValueError("invalid expected Pages revision")
    response = session.get(f"{BASE}/branches/main", timeout=20)
    response.raise_for_status()
    body = response.json()
    if not isinstance(body, dict) or not isinstance(body.get("commit"), dict) or body["commit"].get("sha") != expected_sha:
        raise ValueError("Pages main changed before dispatch")
    assert_idle(session)


def dispatch(session, *, generation: str, operation: str, expected_sha: str) -> None:
    """Send once, rechecking main and the queue before the POST."""
    _generation(generation)
    _operation(operation)
    assert_dispatch_ready(session, expected_sha=expected_sha)
    response = session.post(f"{BASE}/actions/workflows/{WORKFLOW}/dispatches", timeout=25,
                            json={"ref": "main", "inputs": {"search_generation": generation,
                                                              "search_transition": operation}})
    if response.status_code != 204:
        raise RuntimeError("Pages dispatch result is not confirmed; inspect before any retry")
