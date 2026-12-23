"""Request one Pages deployment for an exact Reader/Search pair, without writing Git.

The claim is conditional and durable even if GitHub never returns a response.
Its key deliberately excludes the code SHA: a new code release cannot reopen
an ambiguous request for the same data pair. Unknown outcomes are read only.
"""
from __future__ import annotations

import argparse
import base64
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import time
from uuid import uuid4

import httpx
import requests

try:
    from . import publish_reader_v3 as reader, search_daily, search_daily_journal
    from . import search_default_receipts as defaults, search_transition as search
    from .reader_web_managed_authority import reject_standalone_publication
    from .reader_bucket_store import S3BucketStore
    from .shared import READER_ASSETS_BUCKET
except ImportError:
    import publish_reader_v3 as reader
    import search_daily
    import search_daily_journal
    import search_default_receipts as defaults
    import search_transition as search
    from reader_bucket_store import S3BucketStore
    from reader_web_managed_authority import reject_standalone_publication
    from shared import READER_ASSETS_BUCKET

REPO = 'vomebook/search'
API = 'https://api.github.com/repos/' + REPO
LIVE = 'https://vomebook.github.io/search'
STATIC = '.github/workflows/static.yml'
RECEIPT = LIVE + '/data/pages_release_receipt.json'
PREFIX = 'reader-index/gc/pages-reader-releases/'


def hex_id(value, length):
    if not isinstance(value, str) or not re.fullmatch(f'[0-9a-f]{{{length}}}', value) or not int(value, 16):
        raise ValueError('invalid exact release identity')
    return value


def get_json(session, path, *, params=None):
    # Bounded retry for read-only metadata transport drops; never retry HTTP
    # status, payload validation or any mutation/dispatch operation.
    for attempt in range(3):
        try:
            with session.get(API + path, params=params, timeout=20, allow_redirects=False, stream=True) as r:
                if r.status_code != 200:
                    raise RuntimeError(f'Pages metadata HTTP {r.status_code}')
                raw = bytearray()
                for piece in r.iter_content(65536):
                    raw.extend(piece)
                    if len(raw) > 2 * 1024 * 1024:
                        raise ValueError('oversized Pages metadata')
                return json.loads(raw), bool(r.links.get('next'))
        except requests.RequestException:
            if attempt == 2:
                raise
            time.sleep(1)


def list_runs(session, *, created=None):
    query = {'per_page': 100, 'branch': 'main', 'event': 'workflow_dispatch'}
    if created:
        query['created'] = '>=' + created
    d, more = get_json(session, '/actions/workflows/static.yml/runs', params=query)
    rows = d['workflow_runs']
    if more or not isinstance(rows, list) or d['total_count'] != len(rows):
        raise ValueError('incomplete Pages run inventory')
    return rows


def _run_numbers_valid(run):
    return (type(run.get('id')) is not int or run['id'] < 1
            or type(run.get('run_attempt')) is not int or run['run_attempt'] != 1)


def _run_request_valid(run, claim):
    return (run.get('event') != 'workflow_dispatch' or run.get('head_branch') != 'main'
            or run.get('head_sha') != claim['workflow_sha'] or run.get('path', '').split('@')[0] != STATIC
            or run['created_at'] < claim['created'])


def matching_run(rows, claim):
    title = 'reader-refresh/' + claim['operation']
    hits = [r for r in rows if r.get('display_title') == title]
    if len(hits) > 1:
        raise ValueError('duplicate Pages runs for the Reader request')
    if not hits:
        return None
    [run] = hits
    if _run_numbers_valid(run) or _run_request_valid(run, claim):
        raise ValueError('Pages run does not match the Reader request')
    return run


def validate_live(value, search_generation):
    if (not isinstance(value, dict) or type(value.get('version')) is not int or value['version'] != 1
            or type(value.get('run_attempt')) is not int or value['run_attempt'] < 1
            or type(value.get('run_id')) is not int or value['run_id'] < 1
            or value.get('search_generation') != search_generation):
        raise ValueError('Pages live code receipt is missing or not on the exact Search generation')
    for k,n in (('code_sha',40),('workflow_sha',40),('reader_generation',64),('reader_catalog_sha256',64)):
        hex_id(value.get(k),n)
    return value


def read_live_receipt(*, get=search_daily.bounded_get):
    # Each before/after comparison must bypass a potentially stale CDN entry.
    # The response still has to match the exact generation, code and run.
    return json.loads(get(f'{RECEIPT}?reader_check={uuid4().hex}'))


def claim_key(generation, search_generation):
    return PREFIX + hex_id(generation,64) + '/' + hex_id(search_generation,64) + '.json'


def put_claim_once(client, bucket, path, value):
    raw=reader.encode(value)
    # boto client is configured with only one total attempt for this mutation.
    client.put_object(Bucket=bucket, Key=path, Body=raw, ContentType='application/json', IfNoneMatch='*')
    response=client.get_object(Bucket=bucket, Key=path)
    with response['Body'] as stream:
        if stream.read(32769) != raw:
            raise RuntimeError('Reader Pages claim readback differs')


def _loaded_release(value, generation, first):
    return (value.get('reader_generation'), value.get('reader_catalog_sha256')) == (
        generation, first['reader_catalog_sha256'])


def _accept_release(generation, first, value, read_target, read_live, verify):
    verify(generation)
    if read_target() != first or validate_live(read_live(), first['search_generation']) != value:
        raise ValueError('Pages evidence or Reader/Search pin changed during acceptance')


def _already_deployed_result(current, expected_code_sha, generation, first, read_target, read_live, verify):
    if expected_code_sha is not None and current['workflow_sha'] != expected_code_sha:
        raise ValueError('Pages deployment workflow differs from reviewed source')
    _accept_release(generation, first, current, read_target, read_live, verify)
    return {'kind': 'reader-pages-release', 'status': 'already-deployed', 'pages_run': current['run_id'],
            'code_sha': current['code_sha']}


def _new_claim(generation, first, current, workflow_sha, pipeline_run, now):
    now = now or datetime.now(timezone.utc)
    created = now.strftime('%Y-%m-%dT%H:%M:%SZ')
    request = {'reader_code_sha': current['code_sha'], 'reader_workflow_sha': workflow_sha,
               'reader_generation': generation, 'reader_catalog_sha256': first['reader_catalog_sha256'],
               'search_generation': first['search_generation']}
    operation = hashlib.sha256(reader.encode({**request, 'created': created,
                                              'pipeline_run': pipeline_run})).hexdigest()[:32]
    return {'version': 1, 'operation': operation, 'created': created, 'workflow_sha': workflow_sha,
            'pipeline_run': pipeline_run, 'target': first,
            'request': {**request, 'reader_refresh_id': operation}}


def _dispatch_claim(session, write_store, path, claim, first, current, read_target, read_live,
                    dispatch_guard=None):
    if read_target() != first or read_live() != current:
        raise ValueError('Pages evidence or Reader/Search pin moved before dispatch')
    if dispatch_guard is not None and dispatch_guard() is not True:
        raise RuntimeError('Reader Pages writer window closed before claim')
    write_store.create(path, claim)
    if dispatch_guard is not None and (dispatch_guard() is not True or read_target() != first or read_live() != current):
        raise RuntimeError('Reader Pages window changed after claim; do not dispatch or retry')
    with session.post(API + '/actions/workflows/static.yml/dispatches',
                      json={'ref': 'main', 'inputs': claim['request']},
                      timeout=25, allow_redirects=False) as result:
        if result.status_code not in (200, 204):
            raise RuntimeError('Pages dispatch outcome not accepted; reconcile recorded intent without resending')


def _validate_recorded_claim(claim, first, generation):
    if claim.get('version') != 1 or claim.get('target') != first:
        raise ValueError('recorded Reader Pages claim does not bind these exact pins')
    hex_id(claim.get('operation'), 32)
    hex_id(claim.get('workflow_sha'), 40)
    request = claim['request']
    expected = {'reader_refresh_id', 'reader_code_sha', 'reader_workflow_sha', 'reader_generation',
                'reader_catalog_sha256', 'search_generation'}
    if (set(request) != expected or request['reader_refresh_id'] != claim['operation']
            or request['reader_workflow_sha'] != claim['workflow_sha']
            or request['reader_generation'] != generation
            or request['reader_catalog_sha256'] != first['reader_catalog_sha256']
            or request['search_generation'] != first['search_generation']):
        raise ValueError('invalid recorded Reader Pages claim')
    hex_id(request['reader_code_sha'], 40)
    return request


def _validate_expected_claim(claim, request, expected_code_sha):
    if expected_code_sha is not None and (request['reader_code_sha'] != expected_code_sha
                                          or claim['workflow_sha'] != expected_code_sha):
        raise ValueError('Existing Pages claim differs from reviewed source')


def _claim_for_release(path, write_store, session, first, current, generation, workflow_sha,
                       pipeline_run, read_target, read_live, verify, now, observe_only,
                       expected_code_sha=None, dispatch_guard=None):
    already_loaded = _loaded_release(current, generation, first)
    # For exact EPUB releases and explicit observation, a live projection does
    # not settle a recorded intent unless it came from the original run.
    check_claim = observe_only or expected_code_sha is not None or not already_loaded
    prior = write_store.read(path) if check_claim else None
    if prior is None:
        if already_loaded:
            return None, _already_deployed_result(current, expected_code_sha, generation, first,
                                                  read_target, read_live, verify)
        if observe_only:
            raise ValueError('no Reader Pages claim to observe')
        claim = _new_claim(generation, first, current, workflow_sha, pipeline_run, now)
        _dispatch_claim(session, write_store, path, claim, first, current, read_target, read_live,
                        dispatch_guard=dispatch_guard)
        return claim, None
    request = _validate_recorded_claim(prior, first, generation)
    _validate_expected_claim(prior, request, expected_code_sha)
    return prior, None


def _receipt_matches(actual, run, claim, first, generation):
    return (actual['run_id'] == run['id'] and actual['run_attempt'] == 1
            and actual.get('reader_refresh_id') == claim['operation']
            and actual['code_sha'] == claim['request']['reader_code_sha']
            and actual['workflow_sha'] == claim['workflow_sha']
            and _loaded_release(actual, generation, first))


def _completed_release(run, claim, first, generation, read_target, read_live):
    if run.get('conclusion') != 'success':
        raise RuntimeError('claimed Pages run failed; inspect before any recovery')
    if read_target() != first:
        raise ValueError('Reader or Search pin changed since dispatch')
    actual = validate_live(read_live(), first['search_generation'])
    if not _receipt_matches(actual, run, claim, first, generation):
        raise ValueError('Pages public receipt does not match the claimed request')
    return actual


def _wait_for_release(session, claim, first, generation, read_target, read_live, verify,
                      clock, sleep, wait):
    deadline = clock() + wait
    while True:
        run = matching_run(list_runs(session, created=claim['created']), claim)
        if run and run.get('status') == 'completed':
            actual = _completed_release(run, claim, first, generation, read_target, read_live)
            _accept_release(generation, first, actual, read_target, read_live, verify)
            return {'kind': 'reader-pages-release', 'status': 'deployed', 'operation': claim['operation'],
                    'pages_run': run['id'], 'code_sha': actual['code_sha']}
        if clock() >= deadline:
            raise TimeoutError('Reader Pages outcome unresolved; inspect the existing claim without redispatch')
        sleep(min(12, max(0, deadline - clock())))


def release(*, generation, session, write_store, read_target, read_live, verify, workflow_sha, pipeline_run,
            clock=time.monotonic, sleep=time.sleep, wait=960, now=None, observe_only=False, expected_code_sha=None,
            dispatch_guard=None):
    generation, workflow_sha = hex_id(generation, 64), hex_id(workflow_sha, 40)
    if expected_code_sha is not None:
        expected_code_sha = hex_id(expected_code_sha, 40)
        if expected_code_sha != workflow_sha:
            raise ValueError('Pages workflow differs from reviewed source')
    first = read_target()
    if first['reader_generation'] != generation:
        raise ValueError('Expected Reader generation is not current')
    current = validate_live(read_live(), first['search_generation'])
    if expected_code_sha is not None and current['code_sha'] != expected_code_sha:
        raise ValueError('Pages deployment differs from reviewed source')
    path = claim_key(generation, first['search_generation'])
    claim, deployed = _claim_for_release(
        path, write_store, session, first, current, generation, workflow_sha, pipeline_run,
        read_target, read_live, verify, now, observe_only, expected_code_sha, dispatch_guard)
    if deployed is not None:
        return deployed
    return _wait_for_release(session, claim, first, generation, read_target, read_live, verify,
                             clock, sleep, wait)


class Claims:
    def __init__(self):
        import boto3
        from botocore.config import Config
        self.reader=S3BucketStore()
        namespace,self.bucket=self.reader._location(READER_ASSETS_BUCKET)
        self.writer=boto3.client('s3',endpoint_url=f'https://s3.hf.co/{namespace}',
            aws_access_key_id=os.environ['HF_S3_ACCESS_KEY_ID'],aws_secret_access_key=os.environ['HF_S3_SECRET_ACCESS_KEY'],
            config=Config(region_name='us-east-1',s3={'addressing_style':'path'},connect_timeout=10,read_timeout=20,
                          retries={'total_max_attempts':1}))

    def read(self,path):
        try: raw=self.reader.read_bytes(READER_ASSETS_BUCKET,path)
        except FileNotFoundError:return None
        if not 0<len(raw)<=32768:raise ValueError('invalid Reader Pages claim size')
        value=json.loads(raw)
        if not isinstance(value,dict):raise ValueError('invalid Reader Pages claim')
        return value

    def create(self,path,value):
        put_claim_once(self.writer,self.bucket,path,value)


def session_for_pages():
    session=requests.Session()
    token=os.environ.get('READER_PAGES_DISPATCH_TOKEN')
    if not token:
        raise ValueError('A dedicated non-admin Reader Pages dispatch credential is required')
    session.headers.update({'Authorization':'Bearer '+token,
                            'Accept':'application/vnd.github+json','Cache-Control':'no-cache',
                            'User-Agent':'reader-pages-release'})
    return session


def pages_preflight(session, generation):
    repository,_=get_json(session,'')
    permissions=repository.get('permissions') or {}
    if (repository.get('full_name')!=REPO or permissions.get('admin') is not False
            or permissions.get('maintain') is not False or permissions.get('push') is not True):
        raise ValueError('Reader Pages dispatch requires a verified Pages write role without admin or maintain access')
    ref,_=get_json(session,'/git/ref/heads/main')
    if ref.get('ref')!='refs/heads/main' or ref['object'].get('type')!='commit':
        raise ValueError('Pages default branch is not a usable workflow ref')
    sha=hex_id(ref['object']['sha'],40)
    flow,_=get_json(session,'/actions/workflows/static.yml')
    if (flow.get('state'),flow.get('path'))!=('active',STATIC):
        raise ValueError('Pages publisher workflow is not active on its known path')
    blob,_=get_json(session,'/contents/'+STATIC,params={'ref':sha})
    import yaml
    definition=yaml.load(base64.b64decode(blob['content']),Loader=yaml.BaseLoader)
    inputs=definition.get('on',{}).get('workflow_dispatch',{}).get('inputs',{})
    for k in ('reader_refresh_id','reader_code_sha','reader_workflow_sha','reader_generation',
              'reader_catalog_sha256','search_generation'):
        if inputs.get(k,{}).get('type')!='string':
            raise ValueError('Pages main does not support the pinned Reader contract')
    validate_live(read_live_receipt(),generation)
    defaults.observe_pages(generation,session=session)
    return sha


def _require_workflow_context():
    if (os.environ.get('GITHUB_REPOSITORY') != 'anftm/pipeline'
            or os.environ.get('GITHUB_REF') != 'refs/heads/main'
            or os.environ.get('GITHUB_WORKFLOW_REF') != 'anftm/pipeline/.github/workflows/reader-v3-publish.yml@refs/heads/main'
            or os.environ.get('GITHUB_RUN_ATTEMPT') != '1'):
        raise ValueError('requires exact central first-attempt workflow')


def _run_preflight(parser, args):
    if args.publication or args.output or args.observe_only:
        parser.error('--preflight is a separate read-only check')
    with session_for_pages() as session:
        search_live = search_daily.inspect_published()
        observed = search_daily_journal.inspect(search.S3TransitionStore())
        if search_live['generation'] != observed['generation']:
            raise ValueError('Search live consumers differ from the settled journal')
        print('Verified Pages workflow contract', pages_preflight(session, observed['generation']))


def _publication_authority(parser, args):
    if not args.publication or not args.output or args.output.exists():
        parser.error('requires publication receipt and new output')
    result = json.loads(args.publication.read_bytes())
    reject_standalone_publication(result)
    if result.get('applied') is not True:
        raise ValueError('Reader publication did not apply')
    generation = hex_id(result.get('generation'), 64)
    pins = result.get('pages_pins')
    if pins is not None:
        if not isinstance(pins, dict) or set(pins) != {'code_sha', 'search_generation'}:
            raise ValueError('invalid EPUB Pages authority pins')
        hex_id(pins['code_sha'], 40)
        hex_id(pins['search_generation'], 64)
    elif args.observe_only:
        parser.error('--observe-only requires exact EPUB Pages pins in the publication')
    return result, generation, pins


def _hold_dispatch_guard(result, pins, store, client):
    if result.get('hold_admission') is None:
        return None
    from .reader_web_exact_apply import guard_window
    from .reader_web_profile_replay import space_revision
    hold = result['hold_admission']
    if pins is None or (pins['code_sha'], pins['search_generation']) != (
            hold['pages_commit'], hold['search_generation']):
        raise ValueError('Web hold Pages pins differ from approved sites')
    if result.get('hold_approval_sha256') is not None:
        from .reader_web_hold_dispatch import FIELD, owner, resource_from_env
        resource = resource_from_env()
        if resource[FIELD] != result[FIELD]:
            raise ValueError('managed hold Pages authorization differs')
        active_owner = owner(store, resource)
    else:
        active_owner = lambda: guard_window(store, True)

    def guard():
        return active_owner() and space_revision(client) == hold['space_commit']
    return guard


def _publish(parser, args):
    result, generation, pins = _publication_authority(parser, args)
    store = reader.CentralHubStore()
    reader.assert_writer(store)
    journal = search.S3TransitionStore()
    p = os.environ['GITHUB_RUN_ID']
    assert p.isascii() and p.isdigit()
    with session_for_pages() as session, httpx.Client(timeout=40, follow_redirects=True) as client:
        initial = search_daily_journal.inspect(journal)
        if pins is not None and initial['generation'] != pins['search_generation']:
            raise ValueError('Search generation differs from the reviewed EPUB authority')

        def target():
            state = search.load(journal)
            if (state is None or state.record['pending'] is not None
                    or hashlib.sha256(state.head_raw).hexdigest() != initial['head_sha256']
                    or hashlib.sha256(journal.read_pointer()).hexdigest() != initial['pointer_sha256']):
                raise ValueError('Search journal or pointer changed during Reader Pages publication')
            pointer, catalog = reader.current(store)
            if not pointer or not catalog.get('base_sidecar'):
                raise ValueError('current Reader catalog does not have a pinned base')
            defaults.observe_pages(initial['generation'], session=session)
            return {'reader_generation': pointer['generation'], 'reader_catalog_sha256': pointer['catalog']['sha256'],
                    'search_generation': initial['generation'], 'search_head': initial['head_sha256']}

        def verify(generation_value):
            details = reader.verify_generation(store, client, generation_value, timeout_seconds=120)
            if not details.get('complete'):
                raise ValueError('both Reader projections were not independently verified')
            if search_daily.inspect_published()['generation'] != initial['generation']:
                raise ValueError('live Search consumers do not match the pinned generation')
            return details

        sha = pages_preflight(session, initial['generation'])
        if pins is not None and sha != pins['code_sha']:
            raise ValueError('Pages main differs from the reviewed EPUB authority')
        guard = _hold_dispatch_guard(result, pins, store, client)
        proof = release(generation=generation, session=session, write_store=Claims(), read_target=target,
                        read_live=read_live_receipt, verify=verify, workflow_sha=sha, pipeline_run=p,
                        observe_only=args.observe_only,
                        expected_code_sha=pins['code_sha'] if pins is not None else None,
                        dispatch_guard=guard)
    with args.output.open('x') as stream:
        json.dump(proof, stream, sort_keys=True)
    print('Verified Pages Reader publication', proof['status'], proof['pages_run'], flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--publication', type=Path)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--preflight', action='store_true')
    parser.add_argument('--observe-only', action='store_true',
                        help='reconcile a pinned EPUB publication without claiming or dispatching')
    args = parser.parse_args(argv)
    _require_workflow_context()
    if args.preflight:
        _run_preflight(parser, args)
        return
    _publish(parser, args)


if __name__=='__main__':
    main()
