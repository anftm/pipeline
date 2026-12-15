"""Inspect an uncertain CCRD Space activation without retrying any writes.

Recovery checks the trusted durable plan against the exact parent or a direct
child. Raw plans require all seven file identities and a complete Git tree
diff matching exactly the paths whose planned identities differ. This does not
verify live object closure or consumer content, fence writers, or roll back.
"""
from __future__ import annotations

import hashlib
import os
import re
import subprocess
import tempfile

try:
    from . import ccrd_lifecycle as lifecycle
    from . import ccrd_metadata_patch as metadata
    from . import ccrd_space_activation as space
except ImportError:
    import ccrd_lifecycle as lifecycle
    import ccrd_metadata_patch as metadata
    import ccrd_space_activation as space


REVISION = re.compile(r'[0-9a-f]{40}\Z')
_RAW_REQUIRED_CHANGES = frozenset({space.ACTIVATION, space.RAW_ACTIVATION, str(space.source.CORPUS_PATH)})
_RAW_PATHS = _RAW_REQUIRED_CHANGES.union(metadata.PATHS)


def _check_plan_header(value):
    if not isinstance(value, dict) or value.get('kind') != 'ccrd-space-activation-plan':
        raise ValueError('invalid CCRD activation intent')
    digest = value.get('plan_sha256')
    lifecycle.sha(digest)
    body = {key: item for key, item in value.items() if key != 'plan_sha256'}
    if hashlib.sha256(lifecycle.canonical(body)).hexdigest() != digest:
        raise ValueError('CCRD activation intent hash differs')


def _check_plan_parent(value):
    if value.get('space') != space.SPACE or not isinstance(value.get('parent_revision'), str) \
            or not REVISION.fullmatch(value['parent_revision']):
        raise ValueError('invalid CCRD activation parent identity')


def _original_activation(value):
    original_hex = value.get('parent_activation_hex')
    if not isinstance(original_hex, str) or len(original_hex) > 2 * space.MAX_ACTIVATION:
        raise ValueError('missing bounded original activation bytes')
    try:
        original = bytes.fromhex(original_hex)
    except ValueError as error:
        raise ValueError('invalid original activation bytes') from error
    if hashlib.sha256(original).hexdigest() != value.get('parent_activation_sha256'):
        raise ValueError('CCRD original activation identity differs')
    return original


def _plan(value: dict) -> dict:
    _check_plan_header(value)
    _check_plan_parent(value)
    _original_activation(value)
    return value


def _identity(raw: bytes, expected: dict, path: str) -> None:
    if (not isinstance(raw, bytes) or len(raw) != expected['bytes']
            or hashlib.sha256(raw).hexdigest() != expected['sha256']):
        raise ValueError('CCRD recovery path differs: ' + path)


def _parent_map(value: dict) -> dict:
    """Return the parent file identities for a validated activation intent."""
    entries = value.get('parent_files')
    expected = {*metadata.PATHS, str(space.source.CORPUS_PATH)}
    if not isinstance(entries, dict) or set(entries) != expected:
        raise ValueError('CCRD recovery parent file inventory differs')
    result = dict(entries)
    raw = bytes.fromhex(value['parent_activation_hex'])
    result[space.ACTIVATION] = {'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}
    if space._raw_mode(value):
        parent, _ = space._raw_activations(value)
        result[space.RAW_ACTIVATION] = {'bytes': len(parent), 'sha256': hashlib.sha256(parent).hexdigest()}
    return result


def _candidate_map(value: dict) -> dict:
    """Return the child file identities for a validated activation intent."""
    entries = value.get('candidate_metadata')
    if not isinstance(entries, dict) or set(entries) != set(metadata.PATHS):
        raise ValueError('CCRD recovery candidate file inventory differs')
    result = {name: {key: entry[key] for key in ('bytes', 'sha256')} for name, entry in entries.items()}
    result[str(space.source.CORPUS_PATH)] = value['new_text']
    raw = lifecycle.canonical(value['activation'])
    result[space.ACTIVATION] = {'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}
    if space._raw_mode(value):
        _, child = space._raw_activations(value)
        result[space.RAW_ACTIVATION] = {'bytes': len(child), 'sha256': hashlib.sha256(child).hexdigest()}
    return result


def expected_raw_changed_paths(parent_files: dict, candidate_files: dict) -> set[str]:
    """Derive the expected diff from the two full seven-path identity maps.

    This is symmetric for restore. Check it against a complete Git diff, and
    still read back every allowlisted file, including byte-identical sidecars.
    """
    for files in (parent_files, candidate_files):
        if not isinstance(files, dict) or files.keys() != _RAW_PATHS:
            raise ValueError('CCRD raw Space file map differs from the seven-path allowlist')
        for identity in files.values():
            if (not isinstance(identity, dict) or identity.keys() != {'bytes', 'sha256'}
                    or type(identity['bytes']) is not int or not 0 < identity['bytes'] <= space.MAX_MEMBER):
                raise ValueError('CCRD raw Space file map has an invalid byte identity')
            lifecycle.sha(identity['sha256'])
    changed = {path for path in parent_files if parent_files[path] != candidate_files[path]}
    if not _RAW_REQUIRED_CHANGES <= changed:
        raise ValueError('CCRD raw Space diff must change both activations and CW:0')
    return changed


def direct_child(parent: str, child: str) -> bool:
    """Read the two named Git commits and require one exact parent."""
    if not REVISION.fullmatch(parent) or not REVISION.fullmatch(child):
        raise ValueError('invalid CCRD commit identity')
    with tempfile.TemporaryDirectory(prefix='ccrd-recovery-parent-') as directory:
        subprocess.run(['git', 'init', '--bare', directory], check=True, capture_output=True, text=True, timeout=30)
        subprocess.run(['git', '--git-dir', directory, 'fetch', '--no-tags', '--depth=2',
                        'https://huggingface.co/spaces/vomebook/Search', child],
                       check=True, capture_output=True, text=True, timeout=120)
        result = subprocess.run(['git', '--git-dir', directory, 'rev-list', '--parents', '-n', '1', child],
                                check=True, capture_output=True, text=True, timeout=30)
        return result.stdout.strip().split() == [child, parent]


def exact_diff(parent: str, child: str) -> set[str]:
    """Read the fixed Space's exact commits and return all changed regular paths.

    This is the diff for a replacement-only commit: no added/deleted files,
    mode changes, merges, or alternate ancestors. Read Git objects (including
    LFS pointers), not an API's per-path commit or blob hints.
    """
    if (any(type(rev) is not str or not REVISION.fullmatch(rev) for rev in (parent, child)) or parent == child):
        raise ValueError('invalid CCRD commit identities for exact diff')
    env = {k: v for k, v in os.environ.items() if not k.startswith('GIT_')}
    env.update(GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL=os.devnull, GIT_TERMINAL_PROMPT='0')
    with tempfile.TemporaryDirectory(prefix='ccrd-recovery-diff-') as directory:
        def git(*args, timeout=30):
            return subprocess.run(['git', '--no-replace-objects', '-C', directory,
                                   '-c', 'protocol.allow=never', '-c', 'protocol.https.allow=always',
                                   '-c', 'http.followRedirects=false', '-c', 'fetch.fsckObjects=true', *args],
                                  check=True, capture_output=True, timeout=timeout, env=env).stdout

        git('init', '--bare', '--template=', '--object-format=sha1')
        git('fetch', '--no-tags', '--depth=2', f'https://huggingface.co/spaces/{space.SPACE}', child, timeout=120)
        header = git('cat-file', 'commit', child).split(b'\n\n', 1)[0]
        if [line for line in header.split(b'\n') if line.startswith(b'parent ')] != [b'parent ' + parent.encode()]:
            raise ValueError('CCRD current revision is not the exact direct child of the intended parent')
        records = git('diff-tree', '--no-commit-id', '--no-renames', '--ignore-submodules=none',
                      '--raw', '--no-abbrev', '-r', '-t', '-z', parent, child, '--').split(b'\0')
    if records.pop() != b'' or len(records) % 2:
        raise ValueError('invalid CCRD Git tree diff')
    changed, directories = set(), set()
    for info, raw_path in zip(records[::2], records[1::2]):
        old_mode, new_mode, old_oid, new_oid, status = info.split()
        path = lifecycle.safe_path(raw_path.decode('utf-8'))
        if (status != b'M' or old_mode[1:] != new_mode or old_oid == new_oid
                or path in changed or path in directories):
            raise ValueError('CCRD Git tree diff is not limited to exact replacements')
        if new_mode == b'040000':
            directories.add(path)
        elif new_mode in {b'100644', b'100755'}:
            changed.add(path)
        else:
            raise ValueError('CCRD Git tree diff includes a non-regular file')
    ancestors = set()
    for path in changed:
        while '/' in path:
            path = path.rsplit('/', 1)[0]
            ancestors.add(path)
    if not directories <= ancestors:
        raise ValueError('CCRD Git tree diff includes unrelated directory changes')
    return changed


class RuntimePending(ValueError):
    """Exact candidate files verified, but its deployment is still starting."""


def _current_revision(api):
    current = getattr(api.space_info(space.SPACE, timeout=20), 'sha', None)
    if not isinstance(current, str) or not REVISION.fullmatch(current):
        raise ValueError('CCRD recovery cannot establish current Space revision')
    return current


def _resolve_expected(value, parent, current, child_of, exact_diff, raw_mode):
    status = 'parent' if current == parent else 'candidate'
    if raw_mode:
        parent_files, candidate_files = _parent_map(value), _candidate_map(value)
        expected_changes = expected_raw_changed_paths(parent_files, candidate_files)
        expected = parent_files if status == 'parent' else candidate_files
        if status == 'candidate':
            changed = exact_diff(parent, current)
            if type(changed) not in (set, frozenset) or changed != expected_changes:
                raise ValueError('CCRD raw Space tree diff differs from the exact changed-identity paths')
        return status, expected
    if status == 'parent':
        return 'parent', _parent_map(value)
    if child_of(parent, current) is not True:
        raise ValueError('CCRD current revision is not the exact direct child of the intended parent')
    return 'candidate', _candidate_map(value)


def _verify_members(current, expected, get):
    for path, identity in expected.items():
        limit = identity['bytes']
        if type(limit) is not int or not 0 < limit <= space.MAX_MEMBER:
            raise ValueError('CCRD recovery member length is invalid')
        _identity(get(space._url(current, path), limit), identity, path)


def _verify_runtime(api, current, parent, status, raw_mode):
    runtime = api.get_space_runtime(space.SPACE)
    if raw_mode and api.space_info(space.SPACE, timeout=20).sha != current:
        raise RuntimeError('CCRD Space changed during recovery inspection')
    stage, details = runtime.stage, runtime.raw
    sha = details.get('sha') if isinstance(details, dict) else None
    if stage != 'RUNNING' or sha != current:
        pending_revisions = (parent, current) if raw_mode else (None, parent, current)
        if (status == 'candidate' and stage in {'BUILDING', 'RUNNING_BUILDING', 'APP_STARTING', 'RUNNING_APP_STARTING'}
                and isinstance(details, dict) and sha in pending_revisions):
            raise RuntimePending('exact CCRD candidate deployment is still starting')
        raise ValueError('CCRD recovery runtime does not match the exact observed revision')


def observe(plan_value: dict, *, api, get=space._get, child_of=direct_child, exact_diff=exact_diff) -> dict:
    """Observe current files and revision without mutations or live closure approval.

    In raw mode an injected ``exact_diff(parent, child)`` must independently
    verify that the two vomebook/Search commits have exactly that parent edge
    and return the complete set of modified regular paths (as ``exact_diff``
    above does). ``child_of`` alone is only sufficient for legacy plans.
    """
    value = _plan(plan_value)
    raw_mode = space._raw_mode(value)
    current = _current_revision(api)
    parent = value['parent_revision']
    status, expected = _resolve_expected(value, parent, current, child_of, exact_diff, raw_mode)
    _verify_members(current, expected, get)
    if raw_mode:
        space._ocr_disabled(api, current, get=get, raw_mode=True)
    if api.space_info(space.SPACE, timeout=20).sha != current:
        raise RuntimeError('CCRD Space changed during recovery inspection')
    _verify_runtime(api, current, parent, status, raw_mode)
    return {'version': 2 if raw_mode else 1, 'kind': 'ccrd-space-recovery-observation', 'status': status,
            'revision': current, 'parent_revision': parent, 'plan_sha256': value['plan_sha256'],
            'files_verified': len(expected), 'remote_writes': 0,
            'external_writers_verified': False, 'consumer_content_verified': False}
