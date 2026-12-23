"""Explicitly publish and finalize a two-site verified search transition.

Each invocation performs one journal/CAS/variable step. A lost write response
must be inspected before any retry. Source and site observations are rechecked;
coordination of independent writers remains a separate responsibility.
"""
from __future__ import annotations

import argparse
import json
import os
import secrets
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

try:
    from . import search_adopt as adoption
    from . import search_consumer_receipts as consumers
    from . import search_default_receipts as defaults
    from . import search_pages_deploy as pages
    from . import search_space_deploy as space
    from . import search_transition as tx
    from .reader_bucket_store import HubBucketStore, retry_read
    from .search_daily import bounded_get
    from .search_publication_pointer import S3SearchPointerStore, make_pointer
    from .search_space_transition import _candidate_source_revisions
except ImportError:
    import search_adopt as adoption
    import search_consumer_receipts as consumers
    import search_default_receipts as defaults
    import search_pages_deploy as pages
    import search_space_deploy as space
    import search_transition as tx
    from reader_bucket_store import HubBucketStore, retry_read
    from search_daily import bounded_get
    from search_publication_pointer import S3SearchPointerStore, make_pointer
    from search_space_transition import _candidate_source_revisions


VARIABLE = defaults.VARIABLE


def _current(store, state: str) -> tx.Current:
    current = tx.load(store)
    if current is None or current.record['state'] != state:
        raise ValueError('search transition is not in state ' + state)
    tx.audit_history(store, current)
    return current


def _verify_pinned_revisions(api, revisions):
    # Dataset branches advance independently. Promotion binds the immutable
    # source revisions recorded in the verified generation and only checks that
    # those exact revisions remain readable with identical identity.
    items = sorted(revisions.items())
    def verify(item):
        repo, expected = item
        info = retry_read(lambda: api.repo_info(repo, repo_type='dataset', revision=expected, timeout=30))
        if getattr(info, 'sha', None) != expected:
            raise ValueError('pinned search source revision is unavailable or differs: ' + repo)
    if items:
        with ThreadPoolExecutor(max_workers=min(2, len(items))) as pool:
            list(pool.map(verify, items))


def _phase(name):
    print('search-finalize-phase', name, file=sys.stderr, flush=True)


def _actual(current: tx.Current, *, hub, api, session, get) -> tuple[bytes, bytes]:
    _phase('validate-generation')
    candidate = current.record['candidate']; manifest = adoption.validate_generation(hub, candidate)
    revisions = _candidate_source_revisions(manifest, current.record['source_revisions_sha256'])
    _phase('verify-revisions-first')
    _verify_pinned_revisions(api, revisions)
    _phase('space-runtime')
    configured, _ = space.variable(api)
    if configured != candidate:
        raise ValueError('Space default is not the candidate')
    runtime = api.get_space_runtime(space.SPACE)
    if runtime.stage != 'RUNNING' or not isinstance(runtime.raw, dict):
        raise ValueError('Space runtime is not running')
    space.runtime(api, expected_sha=runtime.raw.get('sha', ''), require_repository_head=False)
    pages.assert_idle(session, allow_data_neutral=True)
    _phase('observe-consumers')
    with ThreadPoolExecutor(max_workers=2) as pool:
        pages_future = pool.submit(consumers.observe, 'pages', candidate, manifest, get=get)
        space_future = pool.submit(consumers.observe, 'space', candidate, manifest, get=get)
        first = pages_future.result()
        second = space_future.result()
    _phase('verify-revisions-second')
    _verify_pinned_revisions(api, revisions)
    if space.variable(api)[0] != candidate:
        raise ValueError('Space configuration changed during promotion')
    pages.assert_idle(session, allow_data_neutral=True)
    return first, second


def mark_publishing(store, *, hub, api, session, get) -> tx.Current:
    current = _current(store, 'verified')
    first, second = _actual(current, hub=hub, api=api, session=session, get=get)
    return tx.mark_publishing(store, current, pages_receipt=first, space_receipt=second)


def publish(store, pointer_store, *, hub, api, session, get) -> tx.Current:
    current = _current(store, 'publishing')
    first, second = _actual(current, hub=hub, api=api, session=session, get=get)
    return tx.publish_pointer(store, pointer_store, current, pages_receipt=first, space_receipt=second)


def reconcile_pointer(store, *, hub, api, session, get) -> tx.Current:
    current = _current(store, 'publishing')
    first, second = _actual(current, hub=hub, api=api, session=session, get=get)
    intended = make_pointer(current.record['candidate'], current.record['parent_pointer']['desired'],
                            current.record['transition'])
    return tx.record_pointer(store, current, observed_pointer=intended, pages_receipt=first, space_receipt=second)


def observe_space_default(store, *, hub, api, session, get, expected_revision, operation,
                          created_at, follow_space_code=False) -> tx.Current:
    current = _current(store, 'pointer-observed')
    _actual(current, hub=hub, api=api, session=session, get=get)
    if follow_space_code:
        live_revision = space.runtime(api, require_repository_head=False)['sha']
    else:
        space.runtime(api, expected_sha=expected_revision, require_repository_head=False)
        live_revision = expected_revision
    pending = current.record['pending']
    if pending is None:
        current = tx.start_default(store, current, site='space', operation_id=operation,
                                   expected_revision=live_revision, created_at=created_at)
        pending = current.record['pending']
    elif (pending.get('site') != 'space' or pending.get('operation') != 'set-default'
          or (not follow_space_code and pending.get('expected_revision') != live_revision)):
        raise ValueError('no matching Space default observation intent')
    # The prior process may have stopped after persisting the intent. Re-read
    # the live default for both first acceptance and recovery; never mutate it.
    receipt = defaults.observe_space(current.record['candidate'], api=api)
    if follow_space_code:
        space.runtime(api, require_repository_head=False)
    else:
        space.runtime(api, expected_sha=expected_revision, require_repository_head=False)
    return tx.observe_default(store, current, site='space', receipt=receipt)


def start_pages_default(store, *, session, expected_revision: str, operation: str, created_at: str) -> tx.Current:
    current = _current(store, 'pointer-observed')
    response = session.get(f'{pages.BASE}/branches/main', timeout=20); response.raise_for_status()
    if response.json().get('commit', {}).get('sha') != expected_revision:
        raise ValueError('Pages main changed before default intent')
    pages.assert_idle(session, allow_data_neutral=True)
    defaults.observe_pages(current.record['parent_pointer']['desired'], session=session)
    return tx.start_default(store, current, site='pages', operation_id=operation,
                            expected_revision=expected_revision, created_at=created_at)


def set_pages_default(store, *, session, api, hub, get, operation: str) -> dict:
    current = _current(store, 'pointer-observed'); pending = current.record['pending']
    if (not isinstance(pending, dict) or pending.get('site') != 'pages'
            or pending.get('operation') != 'set-default' or pending.get('operation_id') != operation):
        raise ValueError('no exact Pages default update intent')
    response = session.get(f'{pages.BASE}/branches/main', timeout=20); response.raise_for_status()
    if response.json().get('commit', {}).get('sha') != pending['expected_revision']:
        raise ValueError('Pages main changed before default update')
    pages.assert_idle(session, allow_data_neutral=True)
    _actual(current, hub=hub, api=api, session=session, get=get)
    defaults.observe_pages(current.record['parent_pointer']['desired'], session=session)
    url = f'{pages.BASE}/actions/variables/{VARIABLE}'
    # The claim survives process death and prevents another invocation from
    # replaying an uncertain PATCH. A claim is not an external writer fence.
    current = tx.claim_write(store, current, site='pages', operation='set-default', operation_id=operation)
    tx.check_write_claim(store, current)
    response = session.patch(url, json={'name': VARIABLE, 'value': current.record['candidate']}, timeout=25)
    if response.status_code != 204:
        raise RuntimeError('Pages default update outcome is unconfirmed; inspect before recovery')
    # A 204 confirms the request, not visibility of the new default. Readback
    # belongs to reconciliation: an eventually consistent parent must not turn
    # this consumed write into a failed candidate observation or another PATCH.
    return {'kind': 'search-pages-default-update', 'operation': operation, 'variable_written': True,
            'loaded_verified': False, 'journal_advanced': False, 'external_writers_verified': False}


def reconcile_pages_default(store, *, session, api, hub, get, operation: str) -> tx.Current:
    current = _current(store, 'pointer-observed'); pending = current.record['pending']
    if (not isinstance(pending, dict) or pending.get('site') != 'pages'
            or pending.get('operation') != 'set-default' or pending.get('operation_id') != operation):
        raise ValueError('no exact Pages default update intent')
    response = session.get(f'{pages.BASE}/branches/main', timeout=20); response.raise_for_status()
    if response.json().get('commit', {}).get('sha') != pending['expected_revision']:
        raise ValueError('Pages main changed before default reconciliation')
    _actual(current, hub=hub, api=api, session=session, get=get)
    receipt = defaults.observe_pages(current.record['candidate'], session=session)
    return tx.observe_default(store, current, site='pages', receipt=receipt)


def recover_pages_default(store, *, session, api, hub, get, operation: str) -> tx.Current:
    """Observe a consumed Pages default write after main advanced before reconcile.

    The variable PATCH was already confirmed and claimed; this records only a
    fresh candidate default observation after proving the new main has one exact
    successful push deployment and both consumers and Space remain on candidate.
    No remote write is issued and the journal CAS occurs last.
    """
    current = _current(store, 'pointer-observed'); pending = current.record['pending']
    if (not isinstance(pending, dict) or pending.get('site') != 'pages'
            or pending.get('operation') != 'set-default' or pending.get('operation_id') != operation
            or not isinstance(pending.get('write_claim'), str)):
        raise ValueError('no claimed exact Pages default update intent')
    response = session.get(f'{pages.BASE}/branches/main', timeout=20); response.raise_for_status()
    main = response.json().get('commit', {}).get('sha')
    if not isinstance(main, str) or not pages.SHA.fullmatch(main):
        raise ValueError('Pages main revision is unavailable')
    if main == pending['expected_revision']:
        raise ValueError('Pages main has not advanced; use reconcile')
    pages.assert_idle(session, allow_data_neutral=True)
    candidate = current.record['candidate']
    before = defaults.observe_pages(candidate, session=session)
    _actual(current, hub=hub, api=api, session=session, get=get)
    mid = defaults.observe_pages(candidate, session=session)
    _actual(current, hub=hub, api=api, session=session, get=get)
    after = defaults.observe_pages(candidate, session=session)
    for observed in (before, mid, after):
        tx._check_default(observed, site='pages', generation=candidate)
    response = session.get(f'{pages.BASE}/branches/main', timeout=20); response.raise_for_status()
    if response.json().get('commit', {}).get('sha') != main:
        raise ValueError('Pages main changed during default recovery')
    pages.assert_idle(session, allow_data_neutral=True)
    active = tx.load(store)
    if active is None or active.head_raw != current.head_raw or active.etag != current.etag:
        raise ValueError('journal changed during default recovery')
    return tx.observe_default(store, current, site='pages', receipt=after)


def repin_pages_default(store, *, session, api, hub, get, operation: str, expected_revision: str) -> tx.Current:
    """Re-pin an unclaimed Pages default intent after Pages main advanced.

    No remote write is issued: an absent claim proves the variable PATCH was
    never attempted. Both consumers, Space and the live Pages default must
    still match the transition before the journal CAS changes the bound SHA.
    """
    current = _current(store, 'pointer-observed'); pending = current.record['pending']
    if (not isinstance(pending, dict) or pending.get('site') != 'pages'
            or pending.get('operation') != 'set-default' or pending.get('operation_id') != operation
            or pending.get('write_claim', 'missing') is not None):
        raise ValueError('no unclaimed exact Pages default intent')
    if not isinstance(expected_revision, str) or not pages.SHA.fullmatch(expected_revision):
        raise ValueError('Pages main revision is unavailable')
    if expected_revision == pending['expected_revision']:
        raise ValueError('Pages default intent already targets this revision')
    response = session.get(f'{pages.BASE}/branches/main', timeout=20); response.raise_for_status()
    if response.json().get('commit', {}).get('sha') != expected_revision:
        raise ValueError('Pages main differs from repin revision')
    pages.assert_idle(session, allow_data_neutral=True)
    parent = current.record['parent_pointer']['desired']
    before = defaults.observe_pages(parent, session=session)
    _actual(current, hub=hub, api=api, session=session, get=get)
    after = defaults.observe_pages(parent, session=session)
    tx._check_default(before, site='pages', generation=parent)
    tx._check_default(after, site='pages', generation=parent)
    response = session.get(f'{pages.BASE}/branches/main', timeout=20); response.raise_for_status()
    if response.json().get('commit', {}).get('sha') != expected_revision:
        raise ValueError('Pages main changed during default repin')
    pages.assert_idle(session, allow_data_neutral=True)
    active = tx.load(store)
    if active is None or active.head_raw != current.head_raw or active.etag != current.etag:
        raise ValueError('journal changed during default repin')
    return tx.retarget_default(store, current, expected_revision=expected_revision)


def finish(store, *, session, api, hub, get) -> tx.Current:
    current = _current(store, 'pointer-observed')
    first, second = _actual(current, hub=hub, api=api, session=session, get=get)
    return tx.finish(store, current, pages_receipt=first, space_receipt=second,
                     pages_default=defaults.observe_pages(current.record['candidate'], session=session),
                     space_default=defaults.observe_space(current.record['candidate'], api=api))


def finish_rollback(store, *, session, api, hub, get, prepared_head=None) -> tx.Current:
    """Accept rollback only after both actual sites and defaults are parent."""
    current = _current(store, 'rolling-back' if prepared_head is None else 'prepared')
    if current.record['pending'] is not None:
        raise ValueError('rollback has a pending site operation')
    if prepared_head is not None and current.head['record'] != prepared_head:
        raise ValueError('prepared journal record differs from the requested head')
    parent = current.record['parent_pointer']['desired']
    response = session.get(f'{pages.BASE}/branches/main', timeout=20); response.raise_for_status()
    main = response.json().get('commit', {}).get('sha')
    if not isinstance(main, str) or not pages.SHA.fullmatch(main):
        raise ValueError('Pages main revision is unavailable')
    manifest = adoption.validate_generation(hub, parent)
    pages.assert_idle(session, allow_data_neutral=True)
    configured, updated = space.variable(api)
    if configured != parent:
        raise ValueError('Space configured generation is not the parent')
    runtime = api.get_space_runtime(space.SPACE)
    if runtime.stage != 'RUNNING' or not isinstance(runtime.raw, dict):
        raise ValueError('Space runtime is not running')
    sha = runtime.raw.get('sha', '')
    space.runtime(api, expected_sha=sha, require_repository_head=False)
    page_default = defaults.observe_pages(parent, session=session)
    space_default = defaults.observe_space(parent, api=api)
    first = consumers.observe('pages', parent, manifest, get=get)
    second = consumers.observe('space', parent, manifest, get=get)
    if space.variable(api) != (configured, updated):
        raise ValueError('Space configuration changed during rollback acceptance')
    space.runtime(api, expected_sha=sha, require_repository_head=False)
    defaults.observe_pages(parent, session=session)
    pages.assert_idle(session, allow_data_neutral=True)
    response = session.get(f'{pages.BASE}/branches/main', timeout=20); response.raise_for_status()
    if response.json().get('commit', {}).get('sha') != main:
        raise ValueError('Pages main changed during rollback acceptance')
    return tx.finish_rollback(store, current, pages_receipt=first, space_receipt=second,
                              pages_default=page_default, space_default=space_default,
                              prepared_head=prepared_head)


def _parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', required=True, choices=('mark', 'publish', 'reconcile-pointer', 'space-default',
                                                          'pages-default-prepare', 'pages-default-apply',
                                                          'pages-default-reconcile', 'recover-pages-default',
                                                          'repin-pages-default',
                                                          'finish', 'rollback-finish',
                                                          'abort-unpublished', 'abort-prepared'))
    parser.add_argument('--expected-revision', default=''); parser.add_argument('--operation', default='')
    parser.add_argument('--prepared-head', default='')
    parser.add_argument('--known-writers-coordinated', action='store_true')
    return parser


def _validate_args(parser, args):
    if args.mode == 'abort-prepared':
        if len(args.prepared_head) != 64 or any(c not in '0123456789abcdef' for c in args.prepared_head):
            parser.error('abort-prepared requires an exact lowercase SHA-256 journal record')
        if not args.known_writers_coordinated or args.expected_revision or args.operation:
            parser.error('abort-prepared requires writer coordination and accepts no site operation inputs')
    elif args.prepared_head or args.known_writers_coordinated:
        parser.error('prepared abort arguments are only valid for abort-prepared')


def _runtime():
    import requests
    from huggingface_hub import HfApi
    token = os.environ.get('PAGES_TOKEN', '')
    if not token: raise ValueError('existing Pages credential is required')
    session = requests.Session(); session.headers.update({'Authorization': 'Bearer ' + token,
                                                           'Accept': 'application/vnd.github+json',
                                                           'User-Agent': 'pipeline-search-finalize/1.0'})
    api = HfApi(token=os.environ.get('HF_TOKEN')); hub = HubBucketStore()
    store = tx.CachedTransitionStore(tx.S3TransitionStore())
    common = {'hub': hub, 'api': api, 'session': session, 'get': bounded_get}
    return hub, api, session, store, common


def _dispatch(args, store, common, *, session, api, hub, now):
    op = args.operation
    if args.mode == 'mark':
        return mark_publishing(store, **common), op
    if args.mode == 'publish':
        return publish(store, S3SearchPointerStore(), **common), op
    if args.mode == 'reconcile-pointer':
        return reconcile_pointer(store, **common), op
    if args.mode == 'space-default':
        op = secrets.token_hex(16); print(json.dumps({'kind': 'search-default-intent-start', 'operation': op}), flush=True)
        return observe_space_default(store, **common, expected_revision=args.expected_revision,
                                     operation=op, created_at=now), op
    if args.mode == 'pages-default-prepare':
        op = secrets.token_hex(16); print(json.dumps({'kind': 'search-default-intent-start', 'operation': op}), flush=True)
        return start_pages_default(store, session=session, expected_revision=args.expected_revision,
                                   operation=op, created_at=now), op
    if args.mode == 'pages-default-apply':
        print(json.dumps(set_pages_default(store, **common, operation=op), sort_keys=True))
        return None, op
    if args.mode == 'pages-default-reconcile':
        return reconcile_pages_default(store, **common, operation=op), op
    if args.mode == 'recover-pages-default':
        return recover_pages_default(store, **common, operation=op), op
    if args.mode == 'repin-pages-default':
        return repin_pages_default(store, **common, operation=op, expected_revision=args.expected_revision), op
    if args.mode in {'rollback-finish', 'abort-prepared'}:
        return finish_rollback(store, session=session, api=api, hub=hub, get=bounded_get,
                               prepared_head=args.prepared_head or None), op
    if args.mode == 'abort-unpublished':
        return tx.abort_publishing(store, _current(store, 'publishing')), op
    return finish(store, **common), op


def main(argv=None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    _validate_args(parser, args)
    hub, api, session, store, common = _runtime()
    now = datetime.now(UTC).isoformat(timespec='seconds').replace('+00:00', 'Z')
    current, op = _dispatch(args, store, common, session=session, api=api, hub=hub, now=now)
    if current is not None:
        print(json.dumps({'kind': 'search-finalization-step', 'mode': args.mode, 'operation': op,
                          'state': current.record['state'], 'sequence': current.record['sequence'],
                          'external_writers_verified': False}, sort_keys=True), flush=True)
    return 0


if __name__ == '__main__': raise SystemExit(main())
