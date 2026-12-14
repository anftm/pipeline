"""Read-only Space evidence for reconciling an uncertain pre-pointer raw restore."""
from __future__ import annotations

try:
    from . import ccrd_activation_recovery as recovery
    from . import ccrd_space_activation as space
except ImportError:
    import ccrd_activation_recovery as recovery
    import ccrd_space_activation as space


_STARTING = ('BUILDING', 'RUNNING_BUILDING', 'APP_STARTING', 'RUNNING_APP_STARTING')


def _raw_maps(plan: dict) -> tuple[dict, dict, set[str]]:
    try:
        recovery._plan(plan)
        if not space._raw_mode(plan):
            raise ValueError('CCRD restore requires a raw Space activation plan')
        parent, candidate = recovery._parent_map(plan), recovery._candidate_map(plan)
        return parent, candidate, recovery.expected_raw_changed_paths(parent, candidate)
    except (KeyError, TypeError) as error:
        raise ValueError('invalid CCRD raw restore plan') from error


def _read_file(revision: str, path: str, identity: dict, get) -> bytes:
    raw = get(space._url(revision, path), identity['bytes'])
    recovery._identity(raw, identity, path)
    return raw


def read_parent(plan: dict, *, get) -> dict[str, bytes]:
    """Read all seven verified parent payloads at the planned original revision."""
    parent_files, _, _ = _raw_maps(plan)
    return {path: _read_file(plan['parent_revision'], path, identity, get) for path, identity in parent_files.items()}


def _head(api):
    return getattr(api.space_info(space.SPACE, timeout=20), 'sha', None)


def _runtime(api):
    runtime = api.get_space_runtime(space.SPACE)
    raw = getattr(runtime, 'raw', None)
    return getattr(runtime, 'stage', None), raw.get('sha') if isinstance(raw, dict) else None


def observe(plan: dict, *, candidate_revision: str | None, claimed: bool, api, get,
            exact_diff=recovery.exact_diff) -> dict:
    """Observe files and runtime; never authorize dispatch, replay, or acceptance.

    The caller supplies the durably verified candidate revision (if any) and
    whether a rollback write was durably claimed. As in activation recovery,
    ``exact_diff`` must prove the single parent edge and the complete tree diff.
    Pointer, journal, closure, consumer and writer checks are caller-owned.
    """
    parent_files, candidate_files, expected_changes = _raw_maps(plan)
    parent = plan['parent_revision']
    if type(claimed) is not bool:
        raise ValueError('invalid CCRD rollback claim state')
    if candidate_revision is not None and (not isinstance(candidate_revision, str)
            or not recovery.REVISION.fullmatch(candidate_revision) or candidate_revision == parent):
        raise ValueError('invalid CCRD recorded candidate revision')
    if claimed and candidate_revision is None:
        raise ValueError('CCRD rollback claim requires a recorded candidate revision')

    current = _head(api)
    if not isinstance(current, str) or not recovery.REVISION.fullmatch(current):
        raise ValueError('CCRD restore cannot establish current Space revision')
    if current == parent:
        if candidate_revision is not None or claimed:
            raise ValueError('CCRD original parent conflicts with the recorded candidate or rollback claim')
        status, expected = 'parent', parent_files
    else:
        if candidate_revision is None:
            raise ValueError('CCRD restore requires a durably recorded candidate revision')
        if current == candidate_revision:
            status, expected, diff_parent = 'candidate', candidate_files, parent
        else:
            if not claimed:
                raise ValueError('CCRD restore child requires a durable rollback claim')
            status, expected, diff_parent = 'restored-child', parent_files, candidate_revision
        # The changed-identity subset is symmetric; unchanged sidecars must
        # not appear in the diff, but still must be read back below.
        changed = exact_diff(diff_parent, current)
        if type(changed) not in (set, frozenset) or changed != expected_changes:
            raise ValueError('CCRD restore tree diff differs from the exact changed-identity paths')

    for path, identity in expected.items():
        _read_file(current, path, identity, get)
    space._ocr_disabled(api, current, get=get, raw_mode=True)
    if _head(api) != current:
        raise RuntimeError('CCRD Space changed during raw restore inspection')
    runtime = _runtime(api)
    running = ('RUNNING', current)
    if runtime == running and _runtime(api) != running:
        raise RuntimeError('CCRD Space runtime changed during raw restore inspection')
    if _head(api) != current:
        raise RuntimeError('CCRD Space changed during raw restore inspection')
    if runtime != running:
        stage, revision = runtime
        if status == 'restored-child' and stage in _STARTING and revision in (candidate_revision, current):
            raise recovery.RuntimePending('exact CCRD restored Space deployment is still starting')
        raise ValueError('CCRD restore runtime does not match the exact observed revision')

    return {'kind': 'ccrd-raw-restore-observation', 'status': status, 'revision': current,
            'parent_revision': parent, 'candidate_revision': candidate_revision, 'plan_sha256': plan['plan_sha256'],
            'files_verified': len(expected), 'remote_writes': 0, 'external_writers_verified': False,
            'consumer_content_verified': False}
