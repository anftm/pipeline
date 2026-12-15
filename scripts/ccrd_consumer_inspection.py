"""Read-only CCRD consumer evidence for the currently selected four-source index.

Ready/status and one text download are observations at a point in time. They do
not prove every indexed document or authorize publication. Use observe_raw for
raw Space activations; the legacy status and observe are index-only checks.
"""
from __future__ import annotations

import hashlib
import json
import re
import urllib.request
from collections.abc import Callable, Collection, Mapping
from typing import Literal, TypedDict

BASE = 'https://vomebook-search.hf.space'
SOURCES = frozenset({'CCRD', 'CW', 'RMRB', 'PLA'})
MAX_STATUS_BYTES = 128 * 1024
MAX_TEXT_BYTES = 32 * 1024 * 1024


def get_bytes(url, limit):
    request = urllib.request.Request(url, headers={'User-Agent': 'pipeline-ccrd-consumer-inspection/1.0',
                                                  'Cache-Control': 'no-cache', 'Accept-Encoding': 'identity'})
    with urllib.request.urlopen(request, timeout=60) as response:
        if response.status != 200:
            raise RuntimeError(f'CCRD consumer HTTP {response.status}')
        raw = response.read(limit + 1)
    if len(raw) > limit:
        raise ValueError('CCRD consumer response exceeds inspection limit')
    return raw


def _valid_loaded_sources(loaded):
    return (isinstance(loaded, list)
            and all(isinstance(item, str) for item in loaded)
            and set(loaded) == SOURCES and len(loaded) == len(SOURCES))


def _valid_status_bucket(bucket, expected_generation):
    return (isinstance(bucket, dict) and bucket.get('state') == 'ready'
            and bucket.get('generation') == expected_generation
            and bucket.get('pointer_error') is None)


def _valid_status_payload(value, loaded, bucket, expected_generation):
    return (value.get('ready') is True and value.get('state') == 'ready'
            and _valid_loaded_sources(loaded) and value.get('building_sources') == []
            and _valid_status_bucket(bucket, expected_generation))


def status(raw, expected_generation):
    try:
        value = json.loads(raw)
    except (TypeError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError('invalid CCRD consumer status JSON') from error
    if not isinstance(value, dict):
        raise TypeError('invalid CCRD consumer status')
    bucket = value.get('bucket')
    loaded = value.get('loaded_sources')
    if not _valid_status_payload(value, loaded, bucket, expected_generation):
        raise ValueError('CCRD consumer has not reported the expected ready four-source generation')
    return {'generation': bucket['generation'], 'loaded_sources': sorted(loaded),
            'base_metadata_sha256': bucket.get('base_metadata_sha256'), 'ready': True}


def observe(expected_generation, expected_text, *, get=get_bytes):
    if not isinstance(expected_text, dict) or type(expected_text.get('bytes')) is not int:
        raise ValueError('invalid expected CCRD text identity')
    before = status(get(BASE + '/api/index-status', MAX_STATUS_BYTES), expected_generation)
    raw = get(BASE + '/api/download/CW:0', MAX_TEXT_BYTES)
    identity = {'sha256': hashlib.sha256(raw).hexdigest(), 'bytes': len(raw)}
    if identity != {key: expected_text.get(key) for key in identity}:
        raise ValueError('CCRD consumer CW:0 bytes differ from current manifest')
    after = status(get(BASE + '/api/index-status', MAX_STATUS_BYTES), expected_generation)
    if before != after:
        raise RuntimeError('CCRD consumer status changed during inspection')
    return {'generation': before['generation'], 'loaded_sources': before['loaded_sources'],
            'base_metadata_sha256': before['base_metadata_sha256'], 'cw0': identity,
            'status_observed_twice': True, 'cw0_bytes_verified': True,
            'scope': 'status and CW:0 download only; other loaded bytes and future state not verified'}


_SHA256 = re.compile(r'[0-9a-f]{64}')
_GENERATION = re.compile(r'ccrd-four-[0-9a-f]{64}')
_OCR_ALIAS = re.compile(r'(?:OCR:)?[A-Za-z0-9][A-Za-z0-9_.-]*')


class TextIdentity(TypedDict):
    bytes: int
    sha256: str


class RawConsumerObservation(TypedDict):
    version: Literal[1]
    kind: Literal['ccrd-raw-consumer-observation']
    source: Literal['space-activation']
    generation: str
    raw_activation_sha256: str
    index_manifest_sha256: str
    base_metadata_sha256: str
    base_sources: list[str]
    loaded_sources: list[str]
    ocr_generation: str | None
    ocr_aliases: list[str]
    cw0: TextIdentity
    status_observed_twice: Literal[True]
    cw0_bytes_verified: Literal[True]
    scope: str


def _is_sha256(value: object) -> bool:
    return type(value) is str and _SHA256.fullmatch(value) is not None


def _raw_get(get: Callable[[str, int], bytes], path: str, limit: int) -> bytes:
    try:
        raw = get(BASE + path, limit)
    except ValueError:
        raise ValueError(f'CCRD consumer {path} response rejected') from None
    except Exception:
        # A transport exception may contain an unbounded server-supplied URL or reason.
        raise RuntimeError(f'CCRD consumer {path} read failed') from None
    if type(raw) is not bytes or not 0 < len(raw) <= limit:
        raise ValueError(f'invalid CCRD consumer {path} response bytes or size')
    return raw


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate JSON key')
        result[key] = value
    return result


def _reject_constant(_value: str) -> None:
    raise ValueError('invalid JSON constant')


def _raw_json(get: Callable[[str, int], bytes], path: str) -> object:
    raw = _raw_get(get, path, MAX_STATUS_BYTES)
    try:
        return json.loads(raw.decode('utf-8'), object_pairs_hook=_unique_object,
                          parse_constant=_reject_constant)
    except (ValueError, RecursionError):
        raise ValueError(f'invalid CCRD consumer {path} JSON') from None


def _matches_sources(value: object, expected: frozenset[str]) -> bool:
    return (type(value) is list and len(value) == len(expected)
            and all(type(name) is str for name in value) and set(value) == expected)


def _check_raw_status(value: object, bucket_identity: dict[str, str],
                      loaded: frozenset[str], ocr_generation: str | None) -> None:
    if type(value) is not dict:
        raise ValueError('invalid CCRD consumer raw status object')
    bucket = value.get('bucket')
    if (value.get('ready') is not True or value.get('state') != 'ready'
            or value.get('building_sources') != []
            or type(bucket) is not dict or bucket.get('state') != 'ready'
            or bucket.get('source') != 'space-activation'
            or 'pointer_error' not in bucket or bucket['pointer_error'] is not None
            or not _matches_sources(bucket.get('sources'), SOURCES)):
        raise ValueError('CCRD consumer has not reported a ready raw Space activation')
    for field, expected in bucket_identity.items():
        if bucket.get(field) != expected:
            raise ValueError(f'CCRD consumer raw status {field} differs from expected identity')
    if 'ocr_release' not in value or value['ocr_release'] != ocr_generation:
        raise ValueError('CCRD consumer OCR generation differs from approval')
    if not _matches_sources(value.get('loaded_sources'), loaded):
        raise ValueError('CCRD consumer loaded sources differ from approved scope')


def _raw_source_catalog(get: Callable[[str, int], bytes], loaded: frozenset[str]) -> dict[str, tuple[str, int]]:
    value = _raw_json(get, '/api/sources')
    if type(value) is not list or len(value) != len(loaded):
        raise ValueError('CCRD consumer source catalog differs from approved scope')
    catalog: dict[str, tuple[str, int]] = {}
    for row in value:
        if (type(row) is not dict or type(row.get('slug')) is not str
                or row['slug'] not in loaded or row['slug'] in catalog
                or type(row.get('name')) is not str or not row['name']
                or type(row.get('count')) is not int or row['count'] < 0
                or (row['slug'] not in SOURCES and row['count'] == 0)):
            raise ValueError('CCRD consumer source catalog differs from approved scope')
        catalog[row['slug']] = (row['name'], row['count'])
    return catalog


def _approved_ocr_aliases(generation: str | None, aliases: Collection[str]) -> frozenset[str]:
    if generation is not None and not _is_sha256(generation):
        raise ValueError('invalid expected CCRD OCR generation')
    if not isinstance(aliases, Collection) or isinstance(aliases, (str, bytes, bytearray, Mapping)):
        raise ValueError('invalid expected CCRD OCR aliases')
    aliases = tuple(aliases)
    if (any(type(alias) is not str or not _OCR_ALIAS.fullmatch(alias) for alias in aliases)
            or len(set(aliases)) != len(aliases) or SOURCES.intersection(aliases)
            or bool(aliases) != (generation is not None)):
        raise ValueError('expected CCRD OCR generation requires exact, separate approved aliases (none without OCR)')
    return frozenset(aliases)


def observe_raw(*, expected_generation: str, expected_raw_activation_sha256: str,
                expected_index_manifest_sha256: str, expected_base_metadata_sha256: str,
                expected_text: TextIdentity, expected_ocr_generation: str | None = None,
                expected_ocr_aliases: Collection[str] = (),
                get: Callable[[str, int], bytes] = get_bytes) -> RawConsumerObservation:
    """Bracket exact CW:0 bytes with the same independently approved raw status.

    Supply the generation, digests, and CW:0 {'bytes', 'sha256'} from trusted
    release evidence, not from the endpoint under test. None requires an
    explicit null OCR release. With OCR, supply the exact public aliases from
    independent approval (e.g. a receipt); /api/sources cannot approve them.
    """
    if type(expected_generation) is not str or not _GENERATION.fullmatch(expected_generation):
        raise ValueError('invalid expected CCRD index generation')
    digests = {'raw_activation_sha256': expected_raw_activation_sha256,
               'index_manifest_sha256': expected_index_manifest_sha256,
               'base_metadata_sha256': expected_base_metadata_sha256}
    if not all(_is_sha256(value) for value in digests.values()):
        raise ValueError('invalid expected CCRD raw/index/metadata SHA-256')
    expected_cw0 = dict(expected_text) if type(expected_text) is dict else {}
    if (set(expected_cw0) != {'bytes', 'sha256'} or type(expected_cw0['bytes']) is not int
            or not 0 < expected_cw0['bytes'] <= MAX_TEXT_BYTES or not _is_sha256(expected_cw0['sha256'])):
        raise ValueError('invalid expected CCRD CW:0 identity')
    ocr_aliases = _approved_ocr_aliases(expected_ocr_generation, expected_ocr_aliases)
    loaded = SOURCES | ocr_aliases
    identity = {'generation': expected_generation, **digests}

    # Both statuses must match the same pinned identity and exact source sets.
    _check_raw_status(_raw_json(get, '/api/index-status'), identity, loaded, expected_ocr_generation)
    catalog = _raw_source_catalog(get, loaded) if ocr_aliases else None
    raw = _raw_get(get, '/api/download/CW:0', MAX_TEXT_BYTES)
    cw0: TextIdentity = {'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}
    if cw0 != expected_cw0:
        raise ValueError('CCRD consumer CW:0 bytes differ from expected identity')
    if ocr_aliases and _raw_source_catalog(get, loaded) != catalog:
        raise ValueError('CCRD consumer source catalog changed during raw inspection')
    _check_raw_status(_raw_json(get, '/api/index-status'), identity, loaded, expected_ocr_generation)

    return {'version': 1, 'kind': 'ccrd-raw-consumer-observation', 'source': 'space-activation',
            'generation': expected_generation, 'raw_activation_sha256': expected_raw_activation_sha256,
            'index_manifest_sha256': expected_index_manifest_sha256,
            'base_metadata_sha256': expected_base_metadata_sha256,
            'base_sources': sorted(SOURCES), 'loaded_sources': sorted(loaded),
            'ocr_generation': expected_ocr_generation, 'ocr_aliases': sorted(ocr_aliases), 'cw0': cw0,
            'status_observed_twice': True, 'cw0_bytes_verified': True,
            'scope': 'raw activation status and CW:0 download only; other document bytes and future state not verified'}
