"""Atomic parent-checked Space commit for one verified CCRD CW:0 candidate.

The caller must persist a durable intent before apply. This module checks exact
parent paths and bytes, does one parent_commit-guarded HF commit, and never
retries an uncertain response. It cannot update the CCRD bucket pointer.
"""
from __future__ import annotations

import hashlib
import json
import re
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

try:
    from . import ccrd_activation_inspection as activation
    from . import ccrd_candidate_preflight as preflight
    from . import ccrd_lifecycle as lifecycle
    from . import ccrd_metadata_patch as metadata
    from . import ccrd_raw_binding as raw_binding
    from . import ccrd_raw_release as raw_release
    from . import ccrd_source_override as source
    from . import ccrd_stage_manifest as manifest_stage
    from . import ccrd_stage_objects as staging
    from . import ccrd_staging_plan as planning
except ImportError:
    import ccrd_activation_inspection as activation
    import ccrd_candidate_preflight as preflight
    import ccrd_lifecycle as lifecycle
    import ccrd_metadata_patch as metadata
    import ccrd_raw_binding as raw_binding
    import ccrd_raw_release as raw_release
    import ccrd_source_override as source
    import ccrd_stage_manifest as manifest_stage
    import ccrd_stage_objects as staging
    import ccrd_staging_plan as planning


SPACE = 'vomebook/Search'
ACTIVATION = 'data/index-release.json'
RAW_ACTIVATION = 'data/raw-release.json'
SHA = re.compile(r'[0-9a-f]{40}\Z')
MAX_ACTIVATION = 64 * 1024
MAX_MEMBER = metadata.MAX_COMPRESSED
_RAW_FIELDS = {raw_binding.FIELD, 'parent_raw_activation_hex', 'child_raw_activation_hex'}
_OCR_ACTIVATION = 'data/ocr-release.json'
_OCR_SELECTORS = {'CCRD_OCR_RELEASE_PATH', 'CCRD_OCR_RELEASE_SHA256'}


@dataclass(frozen=True)
class RawContext:
    """Independent approvals and a fresh observation callback for each verification.

    ``observe()`` supplies fresh independent inputs to ccrd_raw_binding.verify
    during planning, again on apply, and again just before dispatch. It must not
    replay cached plan or pin declarations. Approvals come from outside the plan;
    the description approval is over its exact canonical JSON. Neither this
    context nor its verification fences Space, bucket or GC writers.
    """

    binding: bytes
    approved_binding_sha256: str
    approved_description_sha256: str
    trusted_base_manifest_sha256: str
    base_cw0: dict
    observe: Callable[[], raw_binding.Observation]


def _get(url: str, limit: int) -> bytes:
    request = urllib.request.Request(url, headers={'User-Agent': 'pipeline-ccrd-space-activation/1.0',
                                                   'Cache-Control': 'no-cache', 'Accept-Encoding': 'identity'})
    with urllib.request.urlopen(request, timeout=90) as response:
        if response.status != 200:
            raise RuntimeError(f'CCRD Space source HTTP {response.status}')
        value = response.read(limit + 1)
    if len(value) > limit:
        raise ValueError('CCRD Space source exceeds limit')
    return value


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _revision(api, expected: str) -> None:
    if not isinstance(expected, str) or not SHA.fullmatch(expected):
        raise ValueError('invalid expected CCRD Space revision')
    info = api.space_info(SPACE, timeout=20)
    runtime = api.get_space_runtime(SPACE)
    if (info.sha != expected or runtime.stage != 'RUNNING' or not isinstance(runtime.raw, dict)
            or runtime.raw.get('sha') != expected):
        raise ValueError('CCRD Space main or runtime revision differs')


def _url(revision: str, relative: str) -> str:
    return f'https://huggingface.co/spaces/{SPACE}/resolve/{revision}/' + urllib.parse.quote(relative, safe='/')


def _identity(raw: bytes, expected: dict) -> None:
    if not isinstance(raw, bytes) or len(raw) != expected['bytes'] or _sha(raw) != expected['sha256']:
        raise ValueError('CCRD Space parent path differs from the exact parent generation')


def _parent_files(parent: dict, revision: str, *, get=_get) -> dict:
    prefix = f"generations/{parent['generation']}/"
    refs = {item['path'][len(prefix):]: item for item in parent['metadata']}
    selected = {}
    for path in metadata.PATHS:
        item = refs[path]
        raw = get(_url(revision, path), min(item['bytes'], MAX_MEMBER))
        _identity(raw, item)
        selected[path] = {'sha256': item['sha256'], 'bytes': item['bytes']}
    expected = {key: parent['source_overrides'][str(source.CORPUS_PATH)][key] for key in ('bytes', 'sha256')}
    text_path = str(source.CORPUS_PATH)
    old = get(_url(revision, text_path), preflight.MAX_TEXT)
    _identity(old, expected)
    selected[text_path] = expected
    return selected


def _activation(raw: bytes, parent: dict, parent_sha: str) -> dict:
    return activation.decode(raw, parent['generation'], parent_sha)


def _ocr_disabled(api, revision: str, *, get=_get, raw_mode=False) -> None:
    variables = api.get_space_variables(SPACE)
    if not isinstance(variables, dict):
        raise TypeError('CCRD Space variables are unavailable')
    if raw_mode:
        # HF returns secret names, not values. A configured selector of either
        # kind is out of scope, even when its value is empty or not readable.
        secrets = api.get_space_secrets(SPACE)
        if not isinstance(secrets, dict):
            raise TypeError('CCRD Space secret names are unavailable')
        if _OCR_SELECTORS.intersection(variables.keys() | secrets.keys()):
            raise ValueError('configured CCRD OCR selectors are outside raw Space activation scope')
        # A resolve 404 may also mean that a referenced blob is unavailable.
        # Require a positive index-file witness in the pinned path listing.
        entries = api.get_paths_info(SPACE, [ACTIVATION, _OCR_ACTIVATION], repo_type='space', revision=revision)
        if not isinstance(entries, list):
            raise TypeError('CCRD Space OCR path observation is unavailable')
        paths = [getattr(entry, 'path', None) for entry in entries]
        if _OCR_ACTIVATION in paths:
            raise ValueError('CCRD OCR activation file requires a separate compatible activation')
        if paths != [ACTIVATION] or not isinstance(getattr(entries[0], 'blob_id', None), str) \
                or not SHA.fullmatch(entries[0].blob_id):
            raise ValueError('CCRD OCR path observation lacks an exact index witness')
        return
    if any(getattr(variables.get(key), 'value', None) for key in _OCR_SELECTORS):
        raise ValueError('active CCRD OCR configuration requires a separate compatible activation')
    try:
        get(_url(revision, _OCR_ACTIVATION), MAX_ACTIVATION)
    except urllib.error.HTTPError as error:
        if error.code != 404:
            raise
    else:
        raise ValueError('CCRD OCR activation file requires a separate compatible activation')


def _raw_mode(value: dict) -> bool:
    # The legacy local-only materializer also accepts a provisional v1 plan
    # without a version. Raw fields may not be ignored or used in that mode.
    version = value.get('version', 1)
    fields = _RAW_FIELDS.intersection(value)
    if type(version) is not int or version not in (1, 2) or fields != (_RAW_FIELDS if version == 2 else set()):
        raise ValueError('CCRD Space activation plan version or raw fields differ')
    return version == 2


def _activation_bytes(encoded, limit: int) -> bytes:
    if type(encoded) is not str or not 0 < len(encoded) <= 2 * limit:
        raise ValueError('missing bounded CCRD activation bytes')
    raw = bytes.fromhex(encoded)
    if raw.hex() != encoded:
        raise ValueError('CCRD activation bytes are not exact lowercase hex')
    return raw


def _raw_activations(value: dict) -> tuple[bytes, bytes]:
    """Check the exact activation pair on both sides of a v2 plan, offline."""
    binding = raw_binding.validate(value.get(raw_binding.FIELD))
    if binding['parent_space_revision'] != value.get('parent_revision'):
        raise ValueError('CCRD raw binding names a different parent Space revision')
    parent_index = _activation_bytes(value.get('parent_activation_hex'), MAX_ACTIVATION)
    if _sha(parent_index) != value.get('parent_activation_sha256'):
        raise ValueError('CCRD Space parent index activation digest differs')
    child_index = lifecycle.canonical(value.get('activation'))
    result = []
    for side, index, generation, index_sha in (
        ('parent', parent_index, value.get('parent_generation'), value.get('parent_pointer_sha256')),
        ('child', child_index, value.get('candidate_generation'), value.get('candidate_manifest_sha256')),
    ):
        activation.decode(index, generation, index_sha)
        raw = _activation_bytes(value.get(f'{side}_raw_activation_hex'), raw_release.MAX_ACTIVATION)
        decoded = raw_release.decode_release(raw)
        if raw != lifecycle.canonical(decoded) or _sha(raw) != binding[f'{side}_raw_activation_sha256']:
            raise ValueError(f'CCRD {side} raw activation differs from the canonical bound bytes')
        if index != lifecycle.canonical(decoded['index_activation']):
            raise ValueError(f'CCRD {side} index/raw activation bytes do not pair exactly')
        result.append(raw)
    return result[0], result[1]


def _raw_fields(value: dict, *, raw_context: RawContext, parent_manifest: bytes,
                child_manifest: bytes, description: dict, get) -> dict:
    if not isinstance(raw_context, RawContext) or not callable(raw_context.observe):
        raise ValueError('CCRD raw Space activation requires an independent live context')
    observed = raw_context.observe()
    parent_index = bytes.fromhex(value['parent_activation_hex'])
    if not isinstance(observed, raw_binding.Observation) or observed.parent_space_revision != value['parent_revision']:
        raise ValueError('CCRD raw context does not observe the exact parent Space revision')
    if any(type(actual) is not bytes or actual != expected for actual, expected in (
        (observed.parent_index_activation, parent_index),
        (observed.child_index_activation, lifecycle.canonical(value['activation'])),
        (observed.parent_index_manifest, parent_manifest),
        (observed.child_index_manifest, child_manifest),
    )):
        raise ValueError('CCRD raw context does not observe the exact parent and candidate index bytes')
    raw_binding.verify(
        raw_context.binding, approved_binding_sha256=raw_context.approved_binding_sha256,
        approved_description=lifecycle.canonical(description),
        approved_description_sha256=raw_context.approved_description_sha256,
        trusted_base_manifest_sha256=raw_context.trusted_base_manifest_sha256,
        base_cw0=raw_context.base_cw0, observed=observed,
    )
    fields = {raw_binding.FIELD: raw_binding.decode(raw_context.binding),
              'parent_raw_activation_hex': observed.parent_raw_activation.hex(),
              'child_raw_activation_hex': observed.child_raw_activation.hex()}
    parent_raw, _ = _raw_activations({**value, **fields})
    # Independently pin both parent files to the same Space revision after the
    # closure verification. A valid snapshot in isolation is not a live parent.
    for path, expected, limit in ((ACTIVATION, parent_index, MAX_ACTIVATION),
                                  (RAW_ACTIVATION, parent_raw, raw_release.MAX_ACTIVATION)):
        actual = get(_url(value['parent_revision'], path), limit)
        if type(actual) is not bytes or actual != expected:
            raise ValueError(f'CCRD exact Space parent activation differs: {path}')
    return fields


def plan(parent_raw: bytes, candidate_plan: dict, description: dict, *, api, space_revision: str,
         store, capture, observe, get=_get, current_manifest: bytes, candidate_manifest: bytes,
         raw_context: RawContext | None = None) -> dict:
    """Plan an index-only activation, or a separately approved raw successor.

    Index-only callers are responsible for establishing legacy eligibility.
    In raw mode all seven files are planned even if some metadata bytes match
    the parent and will not appear in the Git tree diff.
    """
    raw_mode = raw_context is not None
    staging._validate(candidate_plan)
    if planning.make(parent_raw, description) != candidate_plan:
        raise ValueError('CCRD candidate differs from the exact parent and approved description')
    if store.parent_pointer() != parent_raw:
        raise ValueError('CCRD bucket parent changed before Space activation plan')
    checked = manifest_stage.stage_manifest(candidate_plan, approved_description=description, store=store,
                                             capture=capture, observe=observe, apply=False)
    if checked['manifest_present'] is not True or checked['manifest_sha256'] != candidate_plan['manifest_sha256']:
        raise ValueError('CCRD candidate is not fully staged and verified')
    parent = json.loads(parent_raw)
    parent_sha = _sha(parent_raw)
    if current_manifest != parent_raw:
        raise ValueError('CCRD parent immutable manifest differs from current pointer')
    target = lifecycle.canonical(candidate_plan['manifest'])
    if candidate_manifest != target or _sha(target) != candidate_plan['manifest_sha256']:
        raise ValueError('CCRD candidate manifest is not the exact staged immutable manifest')
    _revision(api, space_revision)
    _ocr_disabled(api, space_revision, get=get, raw_mode=raw_mode)
    parent_activation_raw = get(_url(space_revision, ACTIVATION), MAX_ACTIVATION)
    _activation(parent_activation_raw, parent, parent_sha)
    parent_files = _parent_files(parent, space_revision, get=get)
    candidate_activation = {'version': 1, 'kind': 'ccrd-index-activation', 'bucket': lifecycle.BUCKET,
                            'path': f"generations/{candidate_plan['generation']}/manifest.json",
                            'sha256': candidate_plan['manifest_sha256']}
    body = {'version': 1, 'kind': 'ccrd-space-activation-plan', 'space': SPACE,
            'parent_revision': space_revision, 'parent_pointer_sha256': parent_sha,
            'parent_generation': parent['generation'], 'parent_activation_sha256': _sha(parent_activation_raw),
            'parent_activation_hex': parent_activation_raw.hex(),
            'parent_files': parent_files, 'candidate_generation': candidate_plan['generation'],
            'candidate_manifest_sha256': candidate_plan['manifest_sha256'],
            'candidate_description_sha256': description['candidate_identity'], 'activation': candidate_activation,
            'new_text': description['new_text'],
            'candidate_metadata': {path: description['metadata'][path] for path in metadata.PATHS},
            'remote_writes': 0, 'publication_ready': False}
    if raw_mode:
        body['version'] = 2
        body.update(_raw_fields(body, raw_context=raw_context, parent_manifest=current_manifest,
                                child_manifest=candidate_manifest, description=description, get=get))
    _ocr_disabled(api, space_revision, get=get, raw_mode=raw_mode)
    _revision(api, space_revision)
    if store.parent_pointer() != parent_raw:
        raise ValueError('CCRD bucket parent changed during Space activation plan')
    body['plan_sha256'] = _sha(lifecycle.canonical(body))
    return body


def _local_changes(plan_value: dict, candidate_root: Path, new_text: bytes) -> dict[str, bytes]:
    raw_mode = _raw_mode(plan_value)
    if preflight._text(new_text) != plan_value['new_text']:
        raise ValueError('CCRD replacement text bytes differ from activation plan')
    files = {str(source.CORPUS_PATH): new_text, ACTIVATION: lifecycle.canonical(plan_value['activation'])}
    if raw_mode:
        _, files[RAW_ACTIVATION] = _raw_activations(plan_value)
    if set(plan_value['candidate_metadata']) != set(metadata.PATHS):
        raise ValueError('CCRD Space candidate files differ from the exact allowlist')
    for name, entry in plan_value['candidate_metadata'].items():
        path = metadata._input(candidate_root, name)
        if metadata.identity(path) != {key: entry[key] for key in ('bytes', 'sha256')}:
            raise ValueError('CCRD candidate metadata changed before Space commit')
        # HF may upload LFS members before the final commit; use the exact
        # bytes verified now rather than a mutable path opened later.
        raw = path.read_bytes()
        if len(raw) != entry['bytes'] or _sha(raw) != entry['sha256']:
            raise ValueError('CCRD candidate metadata changed while preparing commit')
        files[name] = raw
    return files


def apply(plan_value: dict, parent_raw: bytes, candidate_plan: dict, description: dict, *, api, store, capture, observe,
          candidate_root: Path, new_text: bytes, current_manifest: bytes, candidate_manifest: bytes,
          confirm_plan_sha256: str, get=_get, before_commit, raw_context: RawContext | None = None) -> dict:
    """Submit the full allowlisted payload once; ``files_written`` lists submitted paths.

    Byte-identical raw metadata remains in the payload but not in the Git diff.
    """
    if not isinstance(plan_value, dict) or plan_value.get('plan_sha256') != confirm_plan_sha256:
        raise ValueError('exact CCRD Space plan confirmation required')
    expected = {key: value for key, value in plan_value.items() if key != 'plan_sha256'}
    if _sha(lifecycle.canonical(expected)) != confirm_plan_sha256:
        raise ValueError('CCRD Space plan identity differs')
    raw_mode = _raw_mode(plan_value)
    if raw_mode != (raw_context is not None):
        raise ValueError('CCRD Space plan version and independent raw context must agree')
    parent_revision = plan_value['parent_revision']
    refreshed = plan(parent_raw, candidate_plan, description, api=api, space_revision=parent_revision,
                     store=store, capture=capture, observe=observe, get=get, current_manifest=current_manifest,
                     candidate_manifest=candidate_manifest, raw_context=raw_context)
    if lifecycle.canonical(refreshed) != lifecycle.canonical(plan_value):
        raise ValueError('CCRD Space parent or candidate changed before commit')
    changes = _local_changes(refreshed, candidate_root, new_text)
    if store.parent_pointer() != parent_raw:
        raise ValueError('CCRD bucket parent changed while preparing Space commit')
    manifest_stage._source_check(candidate_plan, capture())
    manifest_stage._consumer_check(json.loads(parent_raw), observe())
    if raw_mode:
        final = _raw_fields(refreshed, raw_context=raw_context, parent_manifest=current_manifest,
                            child_manifest=candidate_manifest, description=description, get=get)
        if final != {key: refreshed[key] for key in _RAW_FIELDS}:
            raise ValueError('CCRD raw activation changed while preparing Space commit')
        if store.parent_pointer() != parent_raw:
            raise ValueError('CCRD bucket parent changed during final raw verification')
    _ocr_disabled(api, parent_revision, get=get, raw_mode=raw_mode)
    _revision(api, parent_revision)
    from huggingface_hub import CommitOperationAdd
    operations = [CommitOperationAdd(path_in_repo=path, path_or_fileobj=value) for path, value in sorted(changes.items())]
    # Exactly one parent-guarded commit. The coordinator must recheck its
    # durable claim at this boundary; this callback is not an external fence.
    before_commit()
    commit = api.create_commit(repo_id=SPACE, repo_type='space', parent_commit=parent_revision,
                               commit_message='Update verified CCRD CW source and index activation', operations=operations)
    revision = getattr(commit, 'oid', None)
    if not isinstance(revision, str) or not SHA.fullmatch(revision) or (raw_mode and revision == parent_revision):
        raise RuntimeError('CCRD Space commit response lacks an exact revision; inspect before recovery')
    if api.space_info(SPACE, timeout=20).sha != revision:
        raise RuntimeError('CCRD Space commit readback differs; inspect before recovery')
    return {'version': refreshed['version'], 'kind': 'ccrd-space-activation-commit', 'revision': revision,
            'generation': refreshed['candidate_generation'], 'parent_revision': parent_revision,
            'files_written': sorted(changes), 'runtime_verified': False, 'consumer_verified': False,
            'pointer_written': False, 'external_writers_verified': False}
