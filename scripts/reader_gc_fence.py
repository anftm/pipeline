#!/usr/bin/env python3
"""Verify a drained maintenance window across every configured Reader producer."""
import json
import os
import re
import subprocess
import time
from datetime import datetime, timezone

try:
    from .reader_producer_scope import load_config
    from .reader_gc_credentials import token_for
except ImportError:
    from reader_producer_scope import load_config
    from reader_gc_credentials import token_for


COLLECTOR = ".github/workflows/reader-gc-collect.yml"
PUBLISHER = '.github/workflows/reader-v3-publish.yml'
MAIN_REF = 'refs/heads/main'
# Only the two reviewed disabled states are evidence of a paused workflow.
WORKFLOW_STATES = ('active', 'disabled_manually', 'disabled_inactivity')
RUN_STATUSES = ('in_progress', 'queued', 'pending', 'waiting', 'requested')
RESIDUAL_STATUSES = ('queued', 'pending')
# GitHub-generated workflows are inventory rows, not repository workflow files.
# Recognize only these exact paths; neither writer selector includes them.
GENERATED_WORKFLOW_PATHS = frozenset({
    'dynamic/dependabot/dependabot-updates',
    'dynamic/github-code-scanning/codeql',
    'dynamic/pages/pages-build-deployment',
})
# Jobs and Check Runs have different REST conclusion enums; an Actions
# workflow attempt may also end in startup_failure, before jobs are created.
JOB_CONCLUSIONS = frozenset({'success', 'failure', 'neutral', 'cancelled', 'skipped', 'timed_out', 'action_required'})
CHECK_CONCLUSIONS = JOB_CONCLUSIONS | {'stale'}
ATTEMPT_CONCLUSIONS = CHECK_CONCLUSIONS | {'startup_failure'}


def _positive_int(value):
    return type(value) is int and value > 0


def _text(value):
    return isinstance(value, str) and bool(value.strip())


def _path_text(value):
    return _text(value) and value == value.strip() and not re.search(r'[\x00-\x1f\x7f\\]', value)


def _valid_workflow_path(path):
    # Do not normalize alternate spellings before deciding if a writer is selected.
    if not isinstance(path, str):
        return False
    return (path in GENERATED_WORKFLOW_PATHS
            or re.fullmatch(r'\.github/workflows/[A-Za-z0-9_.-]+\.ya?ml', path) is not None)


def _terminal(row, conclusions):
    conclusion = row.get('conclusion')
    return row.get('status') == 'completed' and isinstance(conclusion, str) and conclusion in conclusions


def _run_path(repo, run, error):
    if not isinstance(run, dict):
        raise RuntimeError(error)
    raw = run.get('path')
    path, at, ref = raw.partition('@') if isinstance(raw, str) else ('', '', '')
    repository = run.get('repository')
    if (not _valid_workflow_path(path) or (at and not _path_text(ref))
            or not isinstance(repository, dict) or repository.get('full_name') != repo
            or ('id' in repository and not _positive_int(repository['id']))
            or not _positive_int(run.get('id')) or not _positive_int(run.get('workflow_id'))):
        raise RuntimeError(error)
    return path


def _residual_identity(repo, run):
    error = 'residual run identity/status mismatch'
    path = _run_path(repo, run, error)
    if not _positive_int(run.get('run_attempt')) or not _positive_int(run.get('check_suite_id')):
        raise RuntimeError(error)
    return (run['id'], run['run_attempt'], run['workflow_id'], path, run['check_suite_id'],
            run['repository'].get('id'), run.get('head_branch'), run.get('head_sha'))


def _publisher_identity(repo, run):
    error = 'exact central publisher run is not in progress'
    _run_path(repo, run, error)
    repository_id = run['repository'].get('id')
    # A running owner must explicitly have no conclusion. Either documented
    # representation of the main workflow path still binds to the same owner.
    if (run['path'] not in (PUBLISHER, f'{PUBLISHER}@{MAIN_REF}') or run.get('head_branch') != 'main'
            or run.get('status') != 'in_progress' or not _positive_int(run.get('run_attempt'))
            or repository_id is None or 'conclusion' not in run or run['conclusion'] is not None):
        raise RuntimeError(error)
    return (str(run['id']), str(run['run_attempt']), run['workflow_id'], run.get('head_sha'), run.get('event'),
            str(repository_id))


def _rest_time(stamp):
    if isinstance(stamp, str):
        try:
            value = datetime.fromisoformat(stamp.replace('Z', '+00:00'))
        except ValueError:
            return None
        if value.tzinfo is not None:
            return value
    return None


def age_minutes(stamp):
    value = _rest_time(stamp)
    return max(0, (datetime.now(timezone.utc) - value).total_seconds() / 60) if value else 0


def producer_path(path):
    path = path.split("@", 1)[0]
    name = path.rsplit("/", 1)[-1]
    return path.startswith(".github/workflows/") and path not in {
        COLLECTOR, ".github/workflows/reader-maintenance.yml"} and (
        name.startswith(("reader-", "pdf-", "lin-native-text", "migrate-pdf-")) or
        # Retired/renamed filenames stay listed: their queued or rerun records
        # can still exist after the workflow file moved.
        name in {"force-ocr-book.yml", "publish-source-txt.yml", "publish-ccrd-index.yml", "promote-ccrd-generation.yml",
                 "update-ccrd-source.yml", "publish-ccrd-ocr.yml", "stage-ccrd-ocr-text.yml",
                 "repair-chm-conversions.yml"})


def producer_repositories():
    # Retired producers may still have queued or rerun jobs. This is an
    # isolation-only inventory, not an OCR lane or work scheduling plan.
    return sorted(load_config()['repositories'])


def _valid_publisher_run_values(current_id, attempt, head, event, repository_id):
    return (re.fullmatch(r'[1-9][0-9]*', current_id) is not None
            and re.fullmatch(r'[1-9][0-9]*', attempt) is not None
            and re.fullmatch(r'[1-9][0-9]*', repository_id) is not None
            and os.environ.get('GITHUB_REF') == MAIN_REF
            and re.fullmatch(r'[0-9a-f]{40}', head) is not None
            and _text(event))


def _publisher_run_identity(workflow, all_workflows):
    if workflow is None:
        return None
    if workflow != PUBLISHER or not all_workflows:
        raise ValueError('unsupported producer fence exemption')
    assert_workflow_context(workflow)
    current_id, attempt, head, event, repository_id = (os.environ.get(key, '') for key in (
        'GITHUB_RUN_ID', 'GITHUB_RUN_ATTEMPT', 'GITHUB_SHA', 'GITHUB_EVENT_NAME', 'GITHUB_REPOSITORY_ID'))
    if not _valid_publisher_run_values(current_id, attempt, head, event, repository_id):
        raise RuntimeError('publisher run identity is invalid')
    return current_id, attempt, head, event, repository_id


def _fence_repositories(all_workflows, *, use_retirement_receipts=False):
    repositories = producer_repositories()
    if not all_workflows:
        return repositories, []
    try:
        from .reader_producer_scope_transition import ADDITIONAL
    except ImportError:
        from reader_producer_scope_transition import ADDITIONAL
    # Prepared-only transition records identify further historical
    # repositories; add them conservatively, never treat preparation as
    # evidence that any of them is retired or inaccessible.
    additional = set(ADDITIONAL)
    retired = []
    if use_retirement_receipts:
        # Only the historical add-ons can be accounted for here. If a
        # name is in the current producer inventory it is still checked.
        from .reader_image_history_retired import verified_deletions
        retired = verified_deletions(ADDITIONAL, repositories)
        additional -= {item['repository'] for item in retired}
    return sorted(set(repositories) | additional), retired


def _require_paused_workflows(repo, workflows, own):
    enabled = [w['path'] for w in workflows if w['state'] == 'active' and w is not own]
    if enabled:
        raise RuntimeError(f'producers are not paused: {repo}: {enabled}')


def _workflow_by_path(repo, inventory):
    by_path = {}
    for row in inventory:
        path = row.get('path')
        if not _valid_workflow_path(path) or path in by_path:
            raise RuntimeError(f'invalid or duplicate producer workflow path: {repo}')
        if row.get('state') not in WORKFLOW_STATES:
            raise RuntimeError(f'workflow state is unknown: {repo}')
        by_path[path] = row
    return by_path


def _workflow_bindings(inventory):
    return ({w['id']: w['path'] for w in inventory},
            {w['path']: w['id'] for w in inventory})


def _bind_run(run, status, path, workflow_paths, workflow_ids, seen):
    rid, wid = run['id'], run['workflow_id']
    # A deleted workflow may no longer be listed; it is still checked by path.
    # Conflicting ID/path bindings aren't safe.
    if (run.get('status') != status or rid in seen
            or workflow_paths.setdefault(wid, path) != path
            or workflow_ids.setdefault(path, wid) != wid):
        return False
    return True


def _page_count(page, total, message):
    count = page.get('total_count') if isinstance(page, dict) else None
    if type(count) is not int or count < 0 or (total is not None and total != count):
        raise RuntimeError(message)
    return count


def _page_items(page, field, count, page_count, message):
    items = page.get(field)
    if (not isinstance(items, list) or len(items) > 100
            or (not items and (count != 0 or page_count != 1))):
        raise RuntimeError(message)
    return items


def _append_page_rows(items, ids, rows, message):
    for row in items:
        rid = row.get('id') if isinstance(row, dict) else None
        if not _positive_int(rid) or rid in ids:
            raise RuntimeError(message)
        ids.add(rid)
        rows.append(row)


def _residual_start(repo, run):
    identity = _residual_identity(repo, run)
    run_id, attempt, suite = run['id'], run['run_attempt'], run['check_suite_id']
    status, updated_at = run.get('status'), run.get('updated_at')
    listed_ref = run['path'].partition('@')[2]
    if status not in RESIDUAL_STATUSES or _rest_time(updated_at) is None:
        raise RuntimeError('residual run identity/status mismatch')
    return identity, run_id, attempt, suite, status, updated_at, listed_ref


def _verify_residual_before(repo, before, identity, status, updated_at, listed_ref):
    if (_residual_identity(repo, before) != identity
            or (before.get('status'), before.get('updated_at')) != (status, updated_at)):
        raise RuntimeError('residual run identity/status mismatch')
    before_path = before['path']
    before_ref = before_path.partition('@')[2]
    if before_ref and listed_ref and before_ref != listed_ref:
        raise RuntimeError('residual run identity/status mismatch')
    return before_path, before_ref


def _latest_jobs_match(jobs, run_id, attempt):
    for job in jobs:
        if (not _positive_int(job.get('run_id')) or job['run_id'] != run_id
                or not _positive_int(job.get('run_attempt')) or job['run_attempt'] != attempt):
            return False
    return True


def _jobs_match_run(jobs, run_id):
    for job in jobs:
        if not _positive_int(job.get('run_id')) or job['run_id'] != run_id:
            return False
    return True


def _job_is_terminal(job, attempt):
    if not _terminal(job, JOB_CONCLUSIONS) or _rest_time(job.get('completed_at')) is None:
        return False
    return _positive_int(job.get('run_attempt')) and job['run_attempt'] < attempt


def _job_history_complete(jobs, attempt):
    for job in jobs:
        if not _job_is_terminal(job, attempt):
            return False
    return True


def _check_run_matches_suite(check, suite):
    check_suite = check.get('check_suite')
    return (isinstance(check_suite, dict) and _positive_int(check_suite.get('id'))
            and check_suite['id'] == suite)


def _validate_check_runs(check_runs, repo, run_id, suite):
    for check in check_runs:
        if not _check_run_matches_suite(check, suite):
            raise RuntimeError('residual check history does not match the run suite')
        if not _terminal(check, CHECK_CONCLUSIONS):
            raise RuntimeError(f'residual run has an unfinished check: {repo}: {run_id}')


def _null_conclusions(*rows):
    for row in rows:
        if 'conclusion' not in row or row['conclusion'] is not None:
            return False
    return True


def _ghost_allowed(run, before, terminal, after, central, jobs, check_runs, status, updated_at):
    if not central or jobs or check_runs:
        return False
    if terminal.get('status') != status or terminal.get('updated_at') != updated_at:
        return False
    if not _null_conclusions(run, before, terminal, after):
        return False
    return age_minutes(updated_at) >= 30


class GitHubProducerFence:
    def __init__(self, api=None):
        self.api = api or self.github_api

    @staticmethod
    def github_api(endpoint):
        env = os.environ.copy()
        if os.environ.get("GC_PRODUCER_TOKENS_JSON"):
            parts = endpoint.split("/")
            repo = "/".join(parts[1:3]) if parts[0] == "repos" else ""
            env["GH_TOKEN"] = token_for(repo)
        for attempt in range(3):
            result = subprocess.run(["gh", "api", "--paginate", "--slurp", endpoint],
                                    capture_output=True, text=True, timeout=120, env=env)
            if not result.returncode:
                return json.loads(result.stdout)
            if attempt < 2:
                time.sleep(2 ** attempt)
        raise RuntimeError("cannot verify GitHub producer fence")

    def single(self, endpoint):
        pages = self.api(endpoint)
        if not isinstance(pages, list) or len(pages) != 1 or not isinstance(pages[0], dict):
            raise RuntimeError("invalid producer state response")
        return pages[0]

    def complete_rows(self, endpoint, field):
        """Validate the entire slurped REST collection before any filtering."""
        message = f'incomplete or invalid producer {field} inventory'
        for attempt in range(3):
            pages = self.api(endpoint)
            try:
                if not isinstance(pages, list) or not pages:
                    raise RuntimeError(message)
                total, rows, ids = None, [], set()
                for page in pages:
                    count = _page_count(page, total, message)
                    total = count
                    items = _page_items(page, field, count, len(pages), message)
                    _append_page_rows(items, ids, rows, message)
                if len(rows) != total:
                    raise RuntimeError(message)
                return rows
            except RuntimeError as error:
                if str(error) != message or attempt == 2:
                    raise
                time.sleep(0.2 * (attempt + 1))

    def _check_latest_jobs(self, endpoint, run_id, attempt):
        latest = self.complete_rows(endpoint + '/jobs?filter=latest&per_page=100', 'jobs')
        if not latest:
            return
        if not _latest_jobs_match(latest, run_id, attempt):
            raise RuntimeError('latest execution job does not match the residual run attempt')
        raise RuntimeError('queued run has a latest execution job')

    def _residual_jobs(self, repo, run_id, endpoint, attempt):
        # GitHub Jobs provide run_id and run_attempt. If latest is empty,
        # a job for this attempt in the all view contradicts that observation.
        self._check_latest_jobs(endpoint, run_id, attempt)
        jobs = self.complete_rows(endpoint + '/jobs?filter=all&per_page=100', 'jobs')
        if not _jobs_match_run(jobs, run_id):
            raise RuntimeError('residual job history does not match the run')
        if not _job_history_complete(jobs, attempt):
            raise RuntimeError(f'residual run history contains unfinished execution or an inconsistent attempt: '
                               f'{repo}: {run_id}')
        return jobs

    def _residual_checks(self, repo, run_id, suite):
        # Check Runs do not carry an Actions run_attempt. Use the exact suite
        # from the run and include all checks, not the latest of each name.
        check_runs = self.complete_rows(
            f'repos/{repo}/check-suites/{suite}/check-runs?filter=all&per_page=100', 'check_runs')
        _validate_check_runs(check_runs, repo, run_id, suite)
        return check_runs

    def _terminal_attempt(self, repo, endpoint, attempt, identity, before_ref, listed_ref):
        terminal = self.single(endpoint + f'/attempts/{attempt}')
        if _residual_identity(repo, terminal) != identity:
            raise RuntimeError('residual execution attempt identity mismatch')
        terminal_ref = terminal['path'].partition('@')[2]
        expected_ref = before_ref or listed_ref
        if terminal_ref and expected_ref and terminal_ref != expected_ref:
            raise RuntimeError('residual execution attempt identity mismatch')
        return terminal

    def _verify_residual_after(self, repo, endpoint, identity, before_path, status, updated_at):
        after = self.single(endpoint)
        if (_residual_identity(repo, after) != identity
                or (after['path'], after.get('status'), after.get('updated_at')) != (before_path, status, updated_at)):
            raise RuntimeError('residual run isolation changed during verification')
        return after

    def isolated_residual(self, repo, run, central=False):
        """A terminal attempt is not sufficient: repository execution must be off.

        The central repository hosts this maintenance run, so its repository-wide
        Actions switch cannot be disabled by the same window. There the fence
        instead requires every producer workflow to be disabled (checked by the
        caller) and the residual run itself to have no executable job or check.
        Only a stable, jobless and checkless old central run can be reported as
        a scheduler ghost. This is an observation, not a writer lock.
        """
        identity, run_id, attempt, suite, status, updated_at, listed_ref = _residual_start(repo, run)

        permissions = f'repos/{repo}/actions/permissions'
        try:
            permission = self.single(permissions)
        except RuntimeError:
            if not central:
                raise
            permission = {}
        # A repository-wide switch alone must not stand in for its workflow
        # inventory and drained runs. Require both for historical repositories.
        if not central and permission.get('enabled') is not False:
            raise RuntimeError(f'producers have not drained: {repo}: {[run_id]}')
        endpoint = f'repos/{repo}/actions/runs/{run_id}'
        before = self.single(endpoint)
        before_path, before_ref = _verify_residual_before(
            repo, before, identity, status, updated_at, listed_ref)
        jobs = self._residual_jobs(repo, run_id, endpoint, attempt)
        check_runs = self._residual_checks(repo, run_id, suite)
        terminal = self._terminal_attempt(repo, endpoint, attempt, identity, before_ref, listed_ref)
        after = self._verify_residual_after(
            repo, endpoint, identity, before_path, status, updated_at)
        attempt_status, conclusion = terminal.get('status'), terminal.get('conclusion')
        terminal_ok = _terminal(terminal, ATTEMPT_CONCLUSIONS)
        if not terminal_ok and not _ghost_allowed(
                run, before, terminal, after, central, jobs, check_runs, status, updated_at):
            raise RuntimeError('queued run has no terminal execution attempt')
        if not central and self.single(permissions).get('enabled') is not False:
            raise RuntimeError('residual run isolation changed during verification')
        return {'id': run_id, 'status': status, 'run_attempt': attempt,
                'attempt_status': attempt_status, 'attempt_conclusion': conclusion,
                'historical_jobs': len(jobs), 'latest_jobs': 0, 'check_runs': len(check_runs),
                'ghost_residual': not terminal_ok,
                'repository_actions_enabled': permission.get('enabled'), 'updated_at': updated_at}

    def _workflow_inventory(self, repo, selected, *, all_workflows, central):
        inventory = self.complete_rows(f'repos/{repo}/actions/workflows?per_page=100', 'workflows')
        by_path = _workflow_by_path(repo, inventory)
        workflows = [w for w in inventory if selected(w['path'])]
        if not any(w['path'].endswith('/pdf-account-worker.yml') for w in workflows):
            raise RuntimeError(f'producer workflow inventory is incomplete: {repo}')
        if all_workflows and not central:
            if self.single(f'repos/{repo}/actions/permissions').get('enabled') is not False:
                raise RuntimeError(f'producer repository execution is not disabled: {repo}')
        return inventory, by_path, workflows

    def _own_workflow(self, repo, by_path, central, current_id):
        if not (central and current_id is not None):
            return None
        own = by_path.get(PUBLISHER)
        if own is None or own['state'] != 'active':
            raise RuntimeError('current publisher workflow is not active in the central inventory')
        return own

    def _producer_runs(self, repo, inventory):
        workflow_paths, workflow_ids = _workflow_bindings(inventory)
        # Duplicate detection cannot catch a moving run missed by both status reads.
        # These per-status inventories are not an atomic snapshot or a start barrier.
        runs, seen = [], set()
        for status in RUN_STATUSES:
            error = f'producer run inventory does not match {status}: {repo}'
            rows = self.complete_rows(f'repos/{repo}/actions/runs?status={status}&per_page=100', 'workflow_runs')
            # GitHub's filtered run searches can cap results at 1,000.
            if len(rows) >= 1000:
                raise RuntimeError(f'producer run inventory reached the results limit for {status}: {repo}')
            for run in rows:
                path = _run_path(repo, run, error)
                if not _bind_run(run, status, path, workflow_paths, workflow_ids, seen):
                    raise RuntimeError(error)
                seen.add(run['id'])
                runs.append((path, run))
        return runs

    def _check_owner(self, repo, runs, own, owner, expected_owner):
        if own is None:
            return expected_owner
        current_id, attempt, head, event, repository_id = owner
        listed = [run for _, run in runs if str(run['id']) == current_id]
        if len(listed) != 1:
            raise RuntimeError('exact central publisher run is not in progress in the inventory')
        expected_owner = (current_id, attempt, own['id'], head, event, repository_id)
        if _publisher_identity(repo, listed[0]) != expected_owner:
            raise RuntimeError('central publisher run identity does not match the inventory')
        return expected_owner

    def _isolated_residuals(self, repo, runs, selected, *, central, own, current_id):
        residuals = []
        for path, run in runs:
            if not selected(path):
                continue
            if own is not None and str(run['id']) == current_id:
                continue
            if own is not None and path == PUBLISHER:
                raise RuntimeError(f"another publisher run has not drained: {repo}: {[run['id']]}")
            if run['status'] not in RESIDUAL_STATUSES:
                raise RuntimeError(f"producers have not drained: {repo}: {[run['id']]}")
            residuals.append(self.isolated_residual(repo, run, central=central))
        return residuals

    def _verify_owner_detail(self, central, current_id, expected_owner):
        if current_id is None:
            return
        if (expected_owner is None or _publisher_identity(
                central, self.single(f'repos/{central}/actions/runs/{current_id}')) != expected_owner):
            raise RuntimeError('exact central publisher run detail does not match the inventory')

    def check(self, *, allow_current_workflow=None, all_workflows=False, hpng_retirement_receipts=False,
              web_retirement_receipts=False):
        """Check the full configured scope, optionally exempting this exact run.

        The exemption permits a central publishing workflow to perform a fenced
        mutation. It never excludes another run of that workflow, and proves
        GitHub state only—not revocation of independent bucket credentials.
        """
        use_retirement_receipts = hpng_retirement_receipts or web_retirement_receipts
        if use_retirement_receipts and (not all_workflows or allow_current_workflow != PUBLISHER):
            raise ValueError('retirement receipts only apply to the exact central publisher fence')
        checked = []
        central = load_config()['publisher_repository']
        owner = _publisher_run_identity(allow_current_workflow, all_workflows)
        current_id = owner[0] if owner else None
        expected_owner = None
        selected = (lambda path: path.startswith('.github/workflows/')) if all_workflows else producer_path
        repositories, retired = _fence_repositories(
            all_workflows, use_retirement_receipts=use_retirement_receipts)
        for repo in repositories:
            is_central = repo == central
            inventory, by_path, workflows = self._workflow_inventory(
                repo, selected, all_workflows=all_workflows, central=is_central)
            own = self._own_workflow(repo, by_path, is_central, current_id)
            _require_paused_workflows(repo, workflows, own)
            runs = self._producer_runs(repo, inventory)
            expected_owner = self._check_owner(repo, runs, own, owner, expected_owner)
            residuals = self._isolated_residuals(
                repo, runs, selected, central=is_central, own=own, current_id=current_id)
            checked.append({'repository': repo, 'disabled_workflows': [w['path'] for w in workflows
                            if w['state'] != 'active'], 'isolated_residual_runs': residuals})
        self._verify_owner_detail(central, current_id, expected_owner)
        report = {"kind": "reader-gc-producer-fence", "repositories": checked,
                  "external_bucket_credentials_verified": False}
        if use_retirement_receipts:
            report['historical_repository_deletions'] = retired
        return report


def assert_workflow_context(workflow):
    repo = load_config()["publisher_repository"]
    if (os.environ.get("GITHUB_ACTIONS") != "true"
            or os.environ.get("GITHUB_REPOSITORY") != repo
            or os.environ.get("GITHUB_WORKFLOW_REF") != f'{repo}/{workflow}@{MAIN_REF}'
            or not os.environ.get("GITHUB_RUN_ID")):
        raise RuntimeError("object collection requires the central maintenance workflow")


def assert_collector_context():
    assert_workflow_context(COLLECTOR)
