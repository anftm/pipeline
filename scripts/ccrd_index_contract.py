"""Keep legacy two-source operations out of the coordinated CCRD release.

The scheduled .github/workflows/publish-ccrd-index.yml uses
check_ccrd_four_source, ccrd_auto_stage and ccrd_release_driver, not the
retired legacy publish, promote and TXT-update commands. A missing marker
only describes one revision. Keep legacy invocations disabled after cutover,
including rollback, and separately retire older code pins and manual writers.
"""
from __future__ import annotations

import json
import re


LEGACY_SOURCES = frozenset({'CCRD', 'CW'})
HUB = 'https://huggingface.co'
SPACE = 'vomebook/Search'
RAW_ACTIVATION = 'data/raw-release.json'
_LEGACY_METADATA = 'data/search_data.json.gz'
_SHA = re.compile(r'[0-9a-f]{40}')


def _unique_object(pairs):
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ValueError('duplicate JSON key')
    return value


def _non_json_number(_value):
    raise ValueError('invalid JSON number')


def decode_legacy_json(raw: bytes):
    return json.loads(raw.decode('utf-8'), object_pairs_hook=_unique_object, parse_constant=_non_json_number)


def read_exact_hub_json(client, token: str, method: str, path: str, **kwargs):
    # Require the response from the exact API URL, not a redirect or a partial
    # result. Do not use cached downloads or infer absence from an HTTP error.
    response = client.request(method, HUB + path, timeout=20, follow_redirects=False,
                              headers={'Authorization': f'Bearer {token}', 'Cache-Control': 'no-cache',
                                       'Accept': 'application/json'}, **kwargs)
    if response.status_code != 200 or 'Content-Range' in response.headers or 'Link' in response.headers:
        raise ValueError('unexpected Hub API response')
    return decode_legacy_json(response.content)


def _authenticated_space_head(client, token: str) -> str:
    if not isinstance(token, str) or not token.strip():
        raise RuntimeError('HF_TOKEN is required for the legacy CCRD check')
    try:
        # A public Space read can succeed anonymously. Authenticate separately;
        # the presence or text of a token is not authentication evidence.
        identity = read_exact_hub_json(client, token, 'GET', '/api/whoami-v2')
        name = identity.get('name')
        if not isinstance(name, str) or not name.strip():
            raise ValueError('missing authenticated identity')
        info = read_exact_hub_json(client, token, 'GET', f'/api/spaces/{SPACE}/revision/main', params={'expand': 'sha'})
        revision = info.get('sha')
        if info.get('id') != SPACE or not isinstance(revision, str) or not _SHA.fullmatch(revision):
            raise ValueError('unexpected Space or revision')
    except Exception:
        raise RuntimeError('cannot verify authenticated CCRD Space main; refusing legacy check') from None
    return revision


def require_legacy_space(client, token: str) -> str:
    """Pin main and positively establish that the raw activation path is absent."""
    revision = _authenticated_space_head(client, token)
    try:
        # Hub get_paths_info omits missing paths from a successful response.
        # Request both paths together, without expanding the result.
        entries = read_exact_hub_json(client, token, 'POST', f'/api/spaces/{SPACE}/paths-info/{revision}',
                                      data={'paths': [_LEGACY_METADATA, RAW_ACTIVATION], 'expand': False})
    except Exception:
        raise RuntimeError('cannot verify CCRD raw activation path; refusing legacy check') from None
    if isinstance(entries, list):
        if any(isinstance(item, dict) and item.get('path') == RAW_ACTIVATION for item in entries):
            # The path itself is enough to refuse, even if its contents are broken.
            raise RuntimeError(f'CCRD raw activation path exists at {SPACE}@{revision}; refusing legacy check')
        # The same query must return the known metadata file. An empty or
        # unexpected response is not evidence of a readable legacy revision.
        if len(entries) == 1 and isinstance(entries[0], dict):
            witness = entries[0]
            size, oid = witness.get('size'), witness.get('oid')
            if (witness.get('type') == 'file' and witness.get('path') == _LEGACY_METADATA
                    and type(size) is int and size > 0 and isinstance(oid, str) and _SHA.fullmatch(oid)):
                return revision
    raise RuntimeError('cannot verify CCRD raw activation path; refusing legacy check')


def require_legacy_space_unchanged(client, token: str, revision: str) -> None:
    """Recheck the authenticated head before emitting a legacy rebuild signal."""
    if _authenticated_space_head(client, token) != revision:
        raise RuntimeError('CCRD Space main changed during legacy check; refusing to report a result')


def require_legacy_manifest(manifest: dict | None) -> None:
    if manifest is None:
        return
    databases = manifest.get('databases')
    if (manifest.get('format') == 2
            or isinstance(databases, dict) and set(databases) - LEGACY_SOURCES):
        raise ValueError('legacy CCRD publisher cannot replace a four-source/additive generation; use coordinated publication')


def require_legacy_metadata(payload: dict) -> None:
    record_sources = {record.get('source') for record in payload.get('records', [])}
    public_sources = {source.get('slug') for source in payload.get('sources', [])}
    if (record_sources | public_sources) - LEGACY_SOURCES:
        raise ValueError('legacy CW migration cannot rewrite additive newspaper metadata; use coordinated publication')
