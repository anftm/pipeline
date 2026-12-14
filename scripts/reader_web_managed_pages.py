"""Read-only effective Pages full-code proof before any managed web write."""
import json
import os
import re
from urllib.parse import urlencode
from uuid import uuid4
import httpx

SITE='https://vomebook.github.io/search/'
REPO='vomebook/search'
API='https://api.github.com/repos/' + REPO
STATIC='.github/workflows/static.yml'
ENVIRONMENT='github-pages'
EVENTS=('push', 'workflow_dispatch')
RUN=re.compile(r'https://github\.com/vomebook/search/actions/runs/([1-9][0-9]*)(?:/attempts/([1-9][0-9]*))?(?:/job/([1-9][0-9]*))?(?:\?attempt=([1-9][0-9]*))?')
# Required subsequences of the receipt-bearing workflow in Search's
# static.yml and scripts/ci/pages_release.py (not the receipt-less bootstrap).
UPLOAD = ('Verify tested artifact fingerprint', 'Upload artifact', 'Verify uploaded candidate fingerprint')
PREPARE = ('Run production Pages source gates', 'Check content-addressed PDF opening',
           'Require exact Reader matrix and current source before deployment', *UPLOAD)
DEPLOY = ('Wait for the uploaded Pages artifact', 'Check final promotion',
          'Deploy to GitHub Pages', 'Read back the public Pages release')
PROVE_REFRESH = 'Prove active code and Search for Reader refresh'
REFRESH = (PROVE_REFRESH, *UPLOAD)
MANAGED_REFRESH = (PROVE_REFRESH, 'Verify Reader publisher claim', 'Wait for exact Reader promotion', *UPLOAD)


def _require(ok, message):
    if not ok:
        raise ValueError(message)


def _positive(value):
    return type(value) is int and value > 0


def _hex(value, size):
    return isinstance(value, str) and re.fullmatch(rf'(?!0+$)[0-9a-f]{{{size}}}', value) is not None


def _run_scope(row):
    return (row.get('head_branch') == 'main' and row.get('path') in (STATIC, STATIC + '@refs/heads/main')
            and all(isinstance(row.get(key), dict) and row[key].get('full_name') == REPO
                    for key in ('repository', 'head_repository')))


def _unique_object(pairs):
    value = {}
    for key, item in pairs:
        _require(key not in value, 'duplicate JSON field in Pages evidence')
        value[key] = item
    return value


def get(client, url, *, standalone=False):
    with client.stream('GET', url, headers={'Cache-Control': 'no-cache'}, follow_redirects=False) as r:
        if standalone:
            if r.status_code != 200 or r.headers.get('Content-Encoding', 'identity').lower() != 'identity':
                raise ValueError('unexpected Pages evidence response')
        else:
            r.raise_for_status()
        raw = bytearray()
        chunks = r.iter_bytes(chunk_size=65536) if standalone else r.iter_bytes()
        for chunk in chunks:
            if len(raw) + len(chunk) > 2 * 1024**2:
                raise ValueError('Pages evidence exceeds size cap')
            raw.extend(chunk)
        more = (any('next' in link.get('rel', '').split() for link in r.links.values()) if standalone
                else 'rel="next"' in r.headers.get('Link', ''))
        return json.loads(raw, object_pairs_hook=_unique_object if standalone else None), more


def _effective_deployment(api, standalone):
    # GitHub lists newest first. Only the prefix through the first success is
    # relevant; a newer failed deployment can be skipped only with its full history.
    seen = set()
    for page in range(1, 4):
        deployments, next_page = api('/deployments', {'environment': ENVIRONMENT, 'per_page': 30, 'page': page})
        if standalone:
            _require(isinstance(deployments, list) and len(deployments) <= 30 and (deployments or not next_page),
                     'invalid Pages deployment inventory')
            for d in deployments:
                _require(isinstance(d, dict) and _positive(d.get('id')) and d['id'] not in seen
                         and d.get('environment') == ENVIRONMENT and _hex(d.get('sha'), 40),
                         'invalid or duplicate Pages deployment identity')
                seen.add(d['id'])
        for d in deployments:
            if not standalone:
                _require(type(d.get('id')) is int and d['environment'] == ENVIRONMENT, 'invalid Pages deployment identity')
            path = f'/deployments/{d["id"]}'
            statuses, more = api(path + '/statuses', {'per_page': 30})
            if standalone:
                _require(not more and isinstance(statuses, list) and 0 < len(statuses) <= 30,
                         'incomplete Pages deployment status history')
                ids = set()
                for status in statuses:
                    _require(isinstance(status, dict) and status.get('state') in
                             ('success', 'failure', 'error', 'inactive', 'queued', 'pending', 'in_progress', 'waiting')
                             and status.get('deployment_url', API + path) == API + path,
                             'invalid Pages deployment status association')
                    if 'id' in status:
                        _require(_positive(status['id']) and status['id'] not in ids, 'invalid Pages deployment status ID')
                        ids.add(status['id'])
            _require(bool(statuses), 'Pages deployment has no terminal status')
            latest = statuses[0]
            if latest['state'] in {'failure', 'error'} and not more and not any(s['state'] == 'success' for s in statuses):
                continue
            _require(latest['state'] == 'success' and latest.get('environment') == ENVIRONMENT,
                     'Pages effective deployment uncertain')
            return d, latest
        if not next_page:
            break
    raise ValueError('cannot prove the effective Pages deployment')


def _association(status, standalone):
    links = []
    for key in ('log_url', 'target_url'):
        url = status.get(key)
        if url is None:
            continue
        _require(isinstance(url, str), 'invalid Pages deployment Actions URL')
        if match := RUN.fullmatch(url):
            links.append(match.groups())
        elif standalone:
            # target_url need not be an Actions URL, but it cannot contradict
            # a valid link by pointing at a different or malformed Actions run.
            _require('/actions/runs' not in url, 'invalid Pages deployment Actions URL')
    return ({int(r) for r, _, _, _ in links}, {int(a) for _, p, _, q in links for a in (p, q) if a},
            {int(j) for _, _, j, _ in links if j})


def _steps_passed(steps, required):
    if not isinstance(steps, list):
        return False
    phases, numbers = {}, set()
    for step in steps:
        if not isinstance(step, dict) or not isinstance(name := step.get('name'), str):
            return False
        phase = name in required
        number = step.get('number')
        if phase or 'number' in step:
            if not _positive(number) or number in numbers:
                return False
            numbers.add(number)
        if phase:
            if name in phases or not _success(step):
                return False
            phases[name] = number
    # REST array order is not chronology. Match the exact ordered subsequence
    # of required phases; unrelated steps and numbering gaps are allowed.
    return tuple(sorted(phases, key=phases.__getitem__)) == required


def _success(row):
    return row.get('status') == 'completed' and row.get('conclusion') == 'success'


def _check_lane(standalone, admitted_run_id):
    if admitted_run_id is not None:
        _require(standalone and _positive(admitted_run_id), 'invalid admitted standalone Pages run ID')


def verify(api, public, pointer, expected=None, *, expected_receipt=None, standalone=False, admitted_run_id=None):
    _check_lane(standalone, admitted_run_id)

    def single(path):
        value, more = api(path)
        if standalone:
            _require(not more and isinstance(value, dict), 'incomplete Pages identity evidence')
        return value

    def receipt_json(value):
        return json.dumps(value, sort_keys=True, allow_nan=False)

    receipt = public('data/pages_release_receipt.json')
    if standalone:
        _require(isinstance(receipt, dict) and type(receipt.get('version')) is int and receipt['version'] == 1
                 and all(_positive(receipt.get(k)) for k in ('run_id', 'run_attempt', 'code_proof_run_id', 'code_proof_run_attempt'))
                 and all(_hex(receipt.get(k), n) for k, n in (('code_sha', 40), ('workflow_sha', 40), ('search_generation', 64),
                                                              ('reader_generation', 64), ('reader_catalog_sha256', 64)))
                 and receipt.get('event') in EVENTS, 'invalid Pages release receipt identity')
    code, search = receipt['code_sha'], receipt['search_generation']
    rid, attempt = receipt['run_id'], receipt['run_attempt']
    full = receipt['code_proof_run_id'], receipt['code_proof_run_attempt']
    refresh = receipt.get('reader_refresh_id')
    if standalone and refresh is not None:
        _require(_hex(refresh, 32) and receipt['event'] == 'workflow_dispatch' and attempt == 1 and full[0] != rid,
                 'invalid Pages refresh identity')
    if admitted_run_id is not None:
        _require(rid == admitted_run_id and refresh is not None, 'effective Pages receipt is not the admitted Reader refresh')
    receipt_pin = receipt_json(receipt) if standalone or expected_receipt is not None else None
    if expected_receipt is not None:
        _require(receipt_pin == receipt_json(expected_receipt), 'effective Pages proof did not observe the exact release receipt')

    def check_ref():
        ref = single('/git/ref/heads/main')
        obj = ref.get('object')
        _require(isinstance(obj, dict) and obj.get('sha') == code
                 and (not standalone or (ref.get('ref'), obj.get('type')) == ('refs/heads/main', 'commit')),
                 'Pages main ref does not bind the active source')

    _require(isinstance(code, str) and re.fullmatch('[0-9a-f]{40}', code) and receipt['workflow_sha'] == code
             and (receipt['reader_generation'], receipt['reader_catalog_sha256']) ==
             (pointer['generation'], pointer['catalog']['sha256']), 'Pages active source or exact Reader parent differs')
    check_ref()
    deployment, status = _effective_deployment(api, standalone)
    deployment_id, status_id = deployment['id'], status.get('id')
    association = _association(status, standalone)
    runs, attempts, associated_jobs = association
    _require(deployment['sha'] == code and runs == {rid} and len(associated_jobs) <= 1 and attempts in (set(), {attempt}),
             'effective Pages run/attempt association differs')

    def exact_run(run, runid, runattempt):
        return (_success(run) and _positive(run.get('id')) and run['id'] == runid
                and _positive(run.get('run_attempt')) and run['run_attempt'] == runattempt
                and run.get('head_sha') == code and run.get('event') in EVENTS and _run_scope(run)
                and isinstance(run.get('display_title'), str) and bool(run['display_title']))

    implicit_run = None
    if associated_jobs:
        jid = next(iter(associated_jobs))
        job = single(f'/actions/jobs/{jid}')
        ids = job.get('id'), job.get('run_id'), job.get('run_attempt')
        _require(ids == (jid, rid, attempt) and (not standalone or
                 (all(map(_positive, ids)) and _success(job) and job.get('name') == 'deploy' and job.get('head_sha') == code)),
                 'deploy job association differs')
    elif not attempts:
        implicit_run = single(f'/actions/runs/{rid}')
        _require(attempt == implicit_run.get('run_attempt') == 1 and (not standalone or exact_run(implicit_run, rid, 1)),
                 'plain Pages run URL does not prove attempt')

    seen_jobs = set()

    def prove(runid, runattempt, prepare):
        path = f'/actions/runs/{runid}/attempts/{runattempt}'
        run = single(path)
        body, more = api(path + '/jobs', {'per_page': 50})
        message = 'exact Pages run or job inventory differs'
        if standalone:
            _require(exact_run(run, runid, runattempt) and isinstance(body, dict) and not more
                     and type(body.get('total_count')) is int and body['total_count'] == 2
                     and isinstance(body.get('jobs'), list) and len(body['jobs']) == 2, message)
            for job in body['jobs']:
                _require(isinstance(job, dict) and job.get('name') in ('prepare', 'deploy') and _positive(job.get('id'))
                         and job['id'] not in seen_jobs, message)
                seen_jobs.add(job['id'])
        else:
            _require(_success(run) and run['head_sha'] == code and run['id'] == runid and run['run_attempt'] == runattempt
                     and run['head_branch'] == 'main' and run['event'] in EVENTS and run['path'].split('@')[0] == STATIC
                     and not more and body['total_count'] == len(body['jobs']) == 2, message)
        jobs = {j['name']: j for j in body['jobs']}
        _require(jobs.keys() == {'prepare', 'deploy'}, message)
        for name, want in (('prepare', prepare), ('deploy', DEPLOY)):
            job = jobs[name]
            if standalone:
                passed = (_positive(job.get('run_id')) and _positive(job.get('run_attempt'))
                          and _steps_passed(job.get('steps'), want))
            else:
                names = [s['name'] for s in job['steps'] if _success(s)]
                passed = all(names.count(k) == 1 for k in want)
            _require(passed and _success(job) and job.get('run_id') == runid and job.get('run_attempt') == runattempt
                     and job.get('head_sha') == code, 'required Pages source/promotion step or exact job did not pass')
        return run, jobs['deploy']

    prepare = REFRESH if refresh else PREPARE
    if admitted_run_id is not None:
        prepare = MANAGED_REFRESH
    active, deploy = prove(rid, attempt, prepare)
    _require(not associated_jobs or associated_jobs == {deploy['id']}, 'effective deployment job mismatch')
    if standalone:
        _require(active['event'] == receipt['event'] and (implicit_run is None or
                 (implicit_run['event'], implicit_run['display_title']) == (active['event'], active['display_title'])),
                 'effective Pages run and receipt disagree')
    _require(full[1] == 1, 'Pages first-attempt full code proof required')
    if refresh:
        _require(active['display_title'] == 'reader-refresh/' + refresh and attempt == 1, 'Pages refresh identity mismatch')
        run, _ = prove(*full, PREPARE)
        _require(not run['display_title'].startswith('reader-refresh/'), 'Pages full proof is a refresh')
    else:
        _require(full == (rid, attempt) and not active['display_title'].startswith('reader-refresh/'),
                 'Pages full proof is not the effective full build')
    manifest = public('data/generation-manifest.json')
    if standalone:
        # Compare observed authority again before the final public receipt.
        # The reads still do not provide an atomic snapshot or stop writers.
        check_ref()
        live, latest = _effective_deployment(api, standalone)
        _require((live['id'], live['sha'], latest.get('id')) == (deployment_id, code, status_id)
                 and _association(latest, standalone) == association, 'effective Pages deployment changed during proof')
    reread = public('data/pages_release_receipt.json')
    same_receipt = receipt_json(reread) == receipt_pin if receipt_pin is not None else reread == receipt
    _require(isinstance(manifest, dict) and (not standalone or type(manifest.get('version')) is int)
             and manifest.get('version') == 1 and manifest.get('kind') == 'search-snapshot-local'
             and manifest.get('generation') == search and same_receipt, 'Pages receipt or Search data changed')
    result = {'code_sha': code, 'search_generation': search, 'reader_generation': pointer['generation'],
              'catalog_sha256': pointer['catalog']['sha256'], 'release_run': rid, 'release_attempt': attempt,
              'full_run': full[0], 'full_attempt': full[1], 'deployment': deployment_id, 'deploy_job': deploy['id']}
    _require(expected is None or (receipt_json(result) == receipt_json(expected) if standalone else result == expected),
             'effective Pages proof changed from review')
    return result


def token(*, standalone=False):
    """Select one credential lane, without falling back between lanes."""
    if not standalone:
        credential = os.environ.get('READER_WEB_PAGES_PROOF_TOKEN')
        if not credential:
            raise ValueError('dedicated Pages proof credential is required')
        return credential

    credential = os.environ.get('READER_WEB_PAGES_READ_TOKEN')
    if not credential:
        raise ValueError('standalone Pages read credential is required')
    if credential in (os.environ.get('READER_PAGES_DISPATCH_TOKEN'), os.environ.get('READER_WEB_PAGES_PROOF_TOKEN')):
        raise ValueError('standalone Pages read credential aliases a legacy Pages credential')
    # Don't let an invalid header raise an HTTP client error containing the value.
    if not re.fullmatch(r'[!-~]+', credential):
        raise ValueError('invalid standalone Pages read credential')
    return credential


def current(pointer, *, expected=None, expected_receipt=None, standalone=False, admitted_run_id=None):
    """Prove the live release, optionally requiring one admitted operator refresh."""
    _check_lane(standalone, admitted_run_id)
    credential = token(standalone=standalone)
    options = {'timeout': 18}
    public_headers = {}
    if standalone:
        options.update(trust_env=False, follow_redirects=False,
                       limits=httpx.Limits(max_connections=1, max_keepalive_connections=1))
        public_headers['Accept-Encoding'] = 'identity'
    github_headers = {**public_headers, 'Authorization': 'Bearer ' + credential,
                      'Accept': 'application/vnd.github+json', 'User-Agent': 'managed-web-pages-proof'}
    with httpx.Client(**options, headers=public_headers) as http, httpx.Client(**options, headers=github_headers) as gh:
        def api(path, params=None):
            return get(gh, API + path + ('?' + urlencode(params) if params else ''), standalone=standalone)

        def pub(path):
            if standalone:
                http.cookies.clear()
            value, more = get(http, SITE + path + '?reader_check=' + uuid4().hex, standalone=standalone)
            _require(not standalone or not more, 'incomplete public Pages evidence')
            return value

        return verify(api, pub, pointer, expected, expected_receipt=expected_receipt, standalone=standalone,
                      admitted_run_id=admitted_run_id)


def _admitted_states(session, admitted_run_id, validate_admitted, before_read):
    from . import reader_pages_release

    states = {}
    for state in ('requested', 'queued', 'pending', 'waiting', 'in_progress'):
        before_read()
        listing, more = reader_pages_release.get_json(session, '/actions/workflows/static.yml/runs',
                                                     params={'status': state, 'per_page': 100})
        rows = listing.get('workflow_runs') if isinstance(listing, dict) else None
        if (more or not isinstance(rows, list) or type(listing.get('total_count')) is not int
                or listing['total_count'] != len(rows) or len(rows) > 100):
            raise ValueError('incomplete Pages static workflow run inventory')
        seen = set()
        for row in rows:
            rid = row.get('id') if isinstance(row, dict) else None
            if not _positive(rid) or rid in seen:
                raise ValueError('invalid Pages static workflow run identity')
            seen.add(rid)
            path = row.get('path')
            if not isinstance(path, str) or path.split('@', 1)[0] != STATIC or row.get('status') != state:
                raise ValueError('unexpected run in Pages static workflow inventory')
            if rid != admitted_run_id:
                raise ValueError('competing Pages static workflow run')
            if not _positive(row.get('run_attempt')) or row['run_attempt'] != 1:
                raise ValueError('admitted Pages run is not the exact first attempt')
            if not _run_scope(row) or row.get('event') != 'workflow_dispatch' or row.get('conclusion', ...) is not None:
                raise ValueError('unexpected admitted run in Pages static workflow inventory')
            if validate_admitted is not None:
                validate_admitted(row)  # Raises unless the identity binds the sealed claim.
            states[state] = row.get('created_at')
    before_read()
    return states


def assert_no_competing_deploy(session, admitted_run_id, *, validate_admitted=None, before_read=None):
    """Sample all active static.yml lists, never a role, drain or lock proof.

    A cross-state overlap can be one transition sampled twice. Only resample
    a fully validated admitted run, at most once and within the caller's lease.
    Exact run detail and job evidence are still required by the caller.
    """
    if admitted_run_id is not None and not _positive(admitted_run_id):
        raise ValueError('invalid admitted Pages run ID')
    sample = _admitted_states(session, admitted_run_id, validate_admitted, before_read or (lambda: None))
    if len(sample) <= 1:
        return
    created = set(sample.values()) if validate_admitted is not None else set()
    if len(created) == 1 and before_read is not None:
        repeat = _admitted_states(session, admitted_run_id, validate_admitted, before_read)
        if len(repeat) <= 1 and set(repeat.values()) <= created:
            return
    raise ValueError('invalid Pages static workflow run identity: unresolved admitted run overlap')
