"""Prepare, send once, and independently reconcile a BHA index request.

The caller must coordinate known index writers. A durable claim and current
status are not a global fence. If the POST response is lost and no exact job
is visible, the request remains claimed; this module never retries it.
"""
from __future__ import annotations

import json
import urllib.error
import urllib.request

try:
    from . import bha_reindex_journal as journal
    from . import bha_reindex_plan as planning
    from . import bha_empty_coverage as empty
    from . import bha_consumer_sample as consumer_samples
    from . import bha_snapshot_inspection as snapshots
    from . import check_bha_reindex_access as access
except ImportError:
    import bha_reindex_journal as journal
    import bha_reindex_plan as planning
    import bha_empty_coverage as empty
    import bha_consumer_sample as consumer_samples
    import bha_snapshot_inspection as snapshots
    import check_bha_reindex_access as access


URL = 'https://vomebook-bha-search.hf.space/api/reindex'
MAX_RESPONSE = 128 * 1024


def _status(token: str) -> dict:
    return access.read_status(token)


def _job_matches(job, record, job_id: str) -> bool:
    return (isinstance(job, dict) and isinstance(job_id, str) and journal.ID.fullmatch(job_id) is not None
            and job.get('job_id') == job_id and job.get('operation_id') == record['operation']
            and job.get('mode') == record['mode']
            and job.get('target_archive_commits') == record['archive_commits']
            and job.get('target_archive_revisions') == record['archive_revisions']
            and job.get('changed_archives') == record['changed_archives']
            and all(type(value) is int for value in job['changed_archives']))


def _raw_status(token: str) -> dict:
    """Read status during indexing without treating rebuilding as failure."""
    if not token:
        raise ValueError('existing BHA status credential is required')
    request = urllib.request.Request(access.URL, headers={'Authorization': 'Bearer ' + token,
                                                            'Accept': 'application/json',
                                                            'User-Agent': 'pipeline-bha-reindex-reconcile/1.0'})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            if response.status != 200: raise ValueError('BHA status HTTP response differs')
            raw = response.read(access.MAX_BYTES + 1)
    except (urllib.error.URLError, OSError, TimeoutError):
        raise RuntimeError('BHA status request failed') from None
    if len(raw) > access.MAX_BYTES: raise ValueError('BHA status response is oversized')
    value = json.loads(raw)
    if not isinstance(value, dict): raise ValueError('BHA status response is not an object')
    return value


def _post(token: str, *, mode: str, payload: dict) -> dict:
    if not isinstance(token, str) or not token or mode not in {'incremental', 'full'}:
        raise ValueError('existing BHA credential and explicit index mode are required')
    request = urllib.request.Request(URL + ('?full=true' if mode == 'full' else '?full=false'),
                                     data=json.dumps(payload, ensure_ascii=False, separators=(',', ':')).encode('utf8'),
                                     method='POST', headers={'Authorization': 'Bearer ' + token,
                                                             'Content-Type': 'application/json',
                                                             'User-Agent': 'pipeline-bha-reindex/1.0'})
    try:
        with urllib.request.urlopen(request, timeout=45) as response:
            if response.status != 202:
                raise RuntimeError('BHA reindex request result is unconfirmed')
            raw = response.read(MAX_RESPONSE + 1)
    except (urllib.error.URLError, OSError, TimeoutError):
        # Underlying exception strings can contain request details. Never echo
        # them; an unknown result is observed from journal/status, not retried.
        raise RuntimeError('BHA reindex request outcome is unconfirmed; inspect before recovery') from None
    if len(raw) > MAX_RESPONSE:
        raise ValueError('BHA reindex response is oversized')
    value = json.loads(raw)
    if not isinstance(value, dict): raise ValueError('BHA reindex response is invalid')
    return value


def _plan_current(current: dict, expected: dict) -> None:
    keys = ('archive_commits', 'archive_revisions', 'consumer_revisions', 'changed_archives', 'consumer_fingerprint', 'last_job')
    if any(current.get(key) != expected.get(key) for key in keys):
        raise ValueError('BHA sources or consumer changed before index request')


def prepare(store, *, plan: dict, mode: str, inspect_live, operation: str | None = None) -> journal.Current:
    fresh = inspect_live()
    _plan_current(fresh, plan)
    if mode not in {'incremental', 'full'} or mode == 'incremental' and not fresh['changed_archives']:
        raise ValueError('BHA index mode has no applicable change')
    return journal.begin(store, fresh, mode=mode, operation=operation)


def apply_once(store, *, operation: str, token: str, inspect_live, post=_post) -> dict:
    current = journal.load(store)
    if current is None or current.record['operation'] != operation or current.record['state'] != 'prepared':
        raise ValueError('BHA request is not in exact prepared state')
    journal.audit(store, current)
    fresh = inspect_live()
    expected = {'archive_commits': current.record['archive_commits'], 'archive_revisions': current.record['archive_revisions'],
                'consumer_revisions': current.record['baseline_revisions'], 'changed_archives': current.record['changed_archives'],
                'consumer_fingerprint': current.record['baseline_fingerprint'], 'last_job': current.record['baseline_job']}
    if any(fresh.get(k) != v for k, v in expected.items()):
        raise ValueError('BHA live source or consumer changed before request')
    claimed = journal.claim(store, current)
    journal.check_claim(store, claimed)
    payload = {'operation_id': operation,
               'archive_commits': current.record['archive_commits'], 'archive_revisions': current.record['archive_revisions'],
               'changed_archives': current.record['changed_archives']}
    # One POST only. A timeout may have enqueued the job; reconciliation reads
    # actual status and never sends this request again.
    result = post(token, mode=current.record['mode'], payload=payload)
    if (result.get('ok') is not True or result.get('status') != 'accepted'
            or not _job_matches(result, current.record, result.get('job_id'))):
        raise ValueError('BHA response does not confirm the requested operation and targets')
    updated = journal.accepted(store, claimed, job_id=result.get('job_id'))
    return {'kind': 'bha-reindex-request', 'operation': operation, 'job_id': updated.record['job_id'],
            'state': updated.record['state'], 'consumer_verified': False, 'external_writers_verified': False}


def _recover_claimed(store, current, job, job_id):
    # Identical trees alone never identify the request. Legacy jobs without
    # an operation ID remain blocked; recovery only records acceptance.
    # A reused operation must not adopt the job observed before this POST.
    baseline_job = current.record['baseline_job']
    if (not _job_matches(job, current.record, job_id)
            or isinstance(baseline_job, dict) and job_id == baseline_job.get('job_id')
            or job.get('state') not in {'accepted', 'running', 'succeeded', 'failed'}):
        return {'status': 'job-uncorrelated', 'journal_advanced': False, 'external_writers_verified': False}
    recovered = journal.accepted(store, current, job_id=job_id)
    return {'status': 'accepted', 'job_id': job_id, 'sequence': recovered.record['sequence'],
            'journal_advanced': True, 'external_writers_verified': False}


def _validate_sample_targets(rows, record):
    for row in rows:
        key = str(row.get('archive')) if isinstance(row, dict) else ''
        if (key not in record['archive_commits'] or row.get('commit') != record['archive_commits'][key]
                or row.get('tree') != record['archive_revisions'][key]
                or row.get('preview_article_equal') is not True or row.get('exact_title_search_found') is not True):
            raise ValueError('BHA consumer sample does not match target revision')


def _verify_consumer_samples(verify_samples, record, data):
    if verify_samples is None:
        raise ValueError('BHA actual consumer sample verification is required')
    sample_report = verify_samples()
    if (not isinstance(sample_report, dict) or sample_report.get('consumer_health_observed_twice') is not True
            or sample_report.get('remote_writes') != 0 or not isinstance(sample_report.get('samples'), list)
            or not sample_report['samples']):
        raise ValueError('BHA consumer sample verification is incomplete')
    _validate_sample_targets(sample_report['samples'], record)
    empty_rows = sample_report.get('empty_archives', [])
    empty_archives = empty.validate_serving(empty_rows, record['archive_commits'],
                                           record['archive_revisions'], data.get('build_fingerprint'))
    observed_archives = {row['archive'] for row in sample_report['samples']} | empty_archives
    if record['mode'] == 'incremental' and not set(record['changed_archives']).issubset(observed_archives):
        raise ValueError('BHA consumer samples do not cover all changed archives')
    return sample_report, empty_rows


def _require_stable_status(data, record, job, job_id, previous, message):
    observed_job = data.get('job') if isinstance(data, dict) else None
    if (not isinstance(data, dict) or not _job_matches(observed_job, record, job_id)
            or observed_job.get('state') != 'succeeded'
            or observed_job.get('finished_at') != job.get('finished_at')
            or observed_job.get('changed') != job.get('changed')
            or data.get('build_fingerprint') != previous.get('build_fingerprint')
            or data.get('index_status') != 'ready' or data.get('switch_pending') is not False
            or planning._trees(data.get('archive_revisions'), 'consumer trees') != record['archive_revisions']):
        raise ValueError(message)


def _read_health_snapshot(fetch):
    health = consumer_samples._object(fetch(consumer_samples.BASE + '/api/health',
                                           consumer_samples.MAX_HEALTH), 'health')
    observed = consumer_samples.health(json.dumps(health).encode('utf-8'))
    return observed, health.get('bucket_snapshot') if isinstance(health, dict) else None


def _snapshot_is_published(status):
    return (isinstance(status, dict) and status.get('state') == 'published'
            and status.get('stage') == 'complete')


def _snapshot_is_current(status, job):
    if (not _snapshot_is_published(status) or not isinstance(status.get('snapshot'), str)
            or not snapshots.GEN.fullmatch(status['snapshot'])
            or type(status.get('updated_at')) is not int or status['updated_at'] < job['finished_at']):
        return False
    return True


def _snapshot_identity_is_valid(snapshot):
    if (not isinstance(snapshot.get('generation'), str) or not snapshot['generation']
            or not isinstance(snapshot.get('manifest_sha256'), str)
            or not journal.SHA.fullmatch(snapshot['manifest_sha256'])):
        return False
    return True


def _validate_snapshot_evidence(snapshot, status, record):
    if (not isinstance(snapshot, dict) or snapshot.get('kind') != 'bha-durable-snapshot-observation'
            or snapshot.get('generation') != status['snapshot']
            or snapshot.get('manifest_verified') is not True or snapshot.get('sidecars_verified') is not True
            or snapshot.get('archive_revisions') != record['archive_revisions']
            or snapshot.get('remote_writes') != 0 or snapshot.get('external_writers_verified') is not False
            or not _snapshot_identity_is_valid(snapshot)):
        raise ValueError('BHA snapshot evidence is missing, incomplete or differs from target')


def _validate_snapshot_serving(snapshot, observed_health, later):
    # A snapshot hash alone cannot verify an Elasticsearch restore.
    if (snapshot.get('restore_verified') is not False
            or snapshot.get('document_count') != observed_health['document_count']
            or snapshot.get('build_fingerprint') != later.get('build_fingerprint')):
        raise ValueError('BHA snapshot evidence has an unsupported restore or serving identity claim')


def _verify_succeeded(store, current, data, job, job_id, *, status, verify_samples, verify_snapshot, fetch):
    record = current.record
    if (job.get('state') != 'succeeded' or data.get('index_status') != 'ready' or data.get('switch_pending') is not False
            or planning._trees(data.get('archive_revisions'), 'consumer trees') != record['archive_revisions']):
        raise ValueError('BHA job has not produced the exact ready target revisions')
    sample_report, empty_rows = _verify_consumer_samples(verify_samples, record, data)
    later = status()
    _require_stable_status(later, record, job, job_id, data, 'BHA consumer changed during acceptance')
    # Snapshot publication follows job success asynchronously. Only a job that
    # switched the serving generation can be paired to its published snapshot.
    if verify_snapshot is None or type(job.get('finished_at')) is not int or job.get('changed') is not True:
        return {'status': 'snapshot-unverified', 'job_id': job_id, 'journal_advanced': False,
                'external_writers_verified': False}
    # Match the post-job snapshot reported by the live service *and* full byte
    # hashes; a same-tree snapshot from an earlier full rebuild is insufficient.
    observed_health, snapshot_status = _read_health_snapshot(fetch)
    if not _snapshot_is_current(snapshot_status, job):
        return {'status': 'snapshot-pending', 'job_id': job_id, 'journal_advanced': False,
                'external_writers_verified': False}
    snapshot = verify_snapshot(record['archive_revisions'], full_sidecars=True,
                               expected_generation=snapshot_status['snapshot'], not_before=job['finished_at'])
    _validate_snapshot_evidence(snapshot, snapshot_status, record)
    _validate_snapshot_serving(snapshot, observed_health, later)
    after_health, after_snapshot = _read_health_snapshot(fetch)
    if (after_health != observed_health or not _snapshot_is_published(after_snapshot)
            or after_snapshot.get('snapshot') != snapshot_status['snapshot']):
        raise ValueError('BHA snapshot status changed during acceptance')
    final = status()
    _require_stable_status(final, record, job, job_id, later, 'BHA consumer changed during snapshot acceptance')
    result = {'job_id': job_id, 'state': 'succeeded', 'consumer_revisions_verified': True,
              'samples': sample_report['samples'], 'sample_count': len(sample_report['samples']),
              'empty_archives': empty_rows,
              'snapshot_generation': snapshot['generation'], 'snapshot_manifest_sha256': snapshot['manifest_sha256'],
              'snapshot_sidecars_verified': True, 'snapshot_restore_verified': False}
    terminal = journal.terminal(store, current, state='verified', result=result)
    return {'status': 'verified', 'job_id': job_id, 'sequence': terminal.record['sequence'],
            'journal_advanced': True, 'external_writers_verified': False}


def reconcile(store, *, operation: str, token: str, status=_raw_status, verify_samples=None,
              verify_snapshot=None, fetch=consumer_samples.get) -> dict:
    """Accept exact job, live target, samples and independently observed snapshot.

    The snapshot verifier must read the exact bucket generation itself. A
    caller-provided fixture or a manifest alone is not production evidence.
    """
    current = journal.load(store)
    if current is None or current.record['operation'] != operation or current.record['state'] not in {'claimed', 'accepted'}:
        raise ValueError('BHA request is not pending reconciliation')
    journal.audit(store, current)
    data = status(token)
    job = data.get('job') if isinstance(data, dict) else None
    if not isinstance(job, dict):
        return {'status': 'job-unknown', 'journal_advanced': False, 'external_writers_verified': False}
    job_id = job.get('job_id')
    if current.record['state'] == 'claimed':
        return _recover_claimed(store, current, job, job_id)
    if job_id != current.record['job_id'] or not _job_matches(job, current.record, job_id):
        raise ValueError('BHA status job does not match the accepted job and targets')
    if job.get('state') in {'accepted', 'running'}:
        return {'status': 'running', 'job_id': job_id, 'journal_advanced': False, 'external_writers_verified': False}
    if job.get('state') == 'failed':
        # A failed job is recorded but does not authorize automatic retry.
        result = {'job_id': job_id, 'state': 'failed', 'consumer_ready': data.get('index_status') == 'ready'}
        terminal = journal.terminal(store, current, state='failed', result=result)
        return {'status': 'failed', 'job_id': job_id, 'sequence': terminal.record['sequence'],
                'journal_advanced': True, 'external_writers_verified': False}
    return _verify_succeeded(store, current, data, job, job_id, status=lambda: status(token),
                             verify_samples=verify_samples, verify_snapshot=verify_snapshot, fetch=fetch)
