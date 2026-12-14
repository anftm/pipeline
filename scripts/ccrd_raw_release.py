"""Offline raw-release v0 maker/verifier; no publication, extraction or network.

All inputs are immutable byte snapshots. A caller must independently authenticate
both the index activation and the reviewed base-manifest SHA-256. The source
commit field alone is not provenance proof. This verifies content, not Git
provenance, consumer startup, transaction safety, or permission to publish.

The JSONL and narrow ZIP checks are adapted from the task's independently
hardened raw-corpus-proof/corpus_archive.py. Its local verifier is not a
Pipeline dependency. Limits and 47,557 rows deliberately pin this baseline.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import importlib
import io
import json
import re
import stat
import struct
import unicodedata
import zlib

try:
    from . import ccrd_lifecycle as lifecycle
except ImportError:
    import ccrd_lifecycle as lifecycle

BUCKET = 'vomebook/ccrd-index'
SOURCE_COMMIT = 'b8ba162639080a1609b6d98b9a083c9806440bd5'
BASE_METADATA = (60651611, 'a10242bab88c0981def9648282fa38885ef299fa10077f12b8ca175bd7907a0d')
CW0 = "CW/Some of Chairman Mao's Instructions 毛主席1975-1976年部分指示补遗.txt"
BASE_COUNT = 47_557
MAX_FILES = 50_000
MAX_TOTAL = 512 * 1024 * 1024
MAX_FILE = 8 * 1024 * 1024
MAX_ARCHIVE = 512 * 1024 * 1024
MAX_MANIFEST = 32 * 1024 * 1024
MAX_INDEX = 2 * 1024 * 1024
MAX_DESCRIPTION = 2 * 1024 * 1024
MAX_ACTIVATION = 64 * 1024
MAX_OVERLAY = 32 * 1024 * 1024
MAX_PATH = 4096
MAX_CENTRAL = 16 * 1024 * 1024
CHUNK = 256 * 1024
HEX40 = re.compile(r'[0-9a-f]{40}\Z')
HEX64 = re.compile(r'[0-9a-f]{64}\Z')
INDEX_PATH = re.compile(r'generations/(ccrd-four-[0-9a-f]{64})/manifest\.json\Z')
EOCD = struct.Struct('<4s4H2IH')
CENTRAL = struct.Struct('<4s6H3I5H2I')
LOCAL = struct.Struct('<4s5H3I2H')


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def _bytes(value, limit, name):
    _require(type(value) is bytes and 0 < len(value) <= limit, f'invalid {name} byte snapshot')
    return value


def _sha(value):
    _require(type(value) is str and HEX64.fullmatch(value) is not None, 'invalid SHA-256')
    return value


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        _require(key not in result, 'duplicate JSON key')
        result[key] = value
    return result


def _constant(_value):
    raise ValueError('non-finite JSON number')


def _json(raw, name):
    try:
        value = json.loads(raw.decode('utf-8', 'strict'), object_pairs_hook=_pairs, parse_constant=_constant)
    except (UnicodeError, json.JSONDecodeError, RecursionError) as error:
        raise ValueError(f'invalid {name} JSON') from error
    _require(type(value) is dict, f'{name} must be a JSON object')
    return value


def canonical(value):
    """Canonical serialization for the raw activation, including a final LF."""
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'),
                       allow_nan=False) + '\n').encode('utf-8')


def _index_activation(value):
    _require(type(value) is dict and set(value) == {'version', 'kind', 'bucket', 'path', 'sha256'},
             'invalid index activation fields')
    _require(type(value['version']) is int and value['version'] == 1
             and value['kind'] == 'ccrd-index-activation' and value['bucket'] == BUCKET,
             'invalid index activation')
    _require(type(value['path']) is str and INDEX_PATH.fullmatch(value['path']) is not None,
             'invalid index activation path')
    _sha(value['sha256'])
    return value


def _ref(value, directory, suffix, limit):
    _require(type(value) is dict and set(value) == {'path', 'bytes', 'sha256'}, 'invalid raw object fields')
    _require(type(value['bytes']) is int and 0 < value['bytes'] <= limit, 'invalid raw object size')
    digest = _sha(value['sha256'])
    _require(type(value['path']) is str and value['path'] == f'raw-corpus/v1/{directory}/{digest}.{suffix}',
             'invalid raw object path')
    return value


def decode_release(raw):
    """Parse only the activation schema; this does NOT authenticate its objects."""
    value = _json(_bytes(raw, MAX_ACTIVATION, 'raw activation'), 'raw activation')
    _require(set(value) == {'version', 'kind', 'bucket', 'index_activation', 'source_commit',
                            'archive', 'manifest', 'base_metadata', 'overlay'}, 'invalid raw activation fields')
    _require(type(value['version']) is int and value['version'] == 1
             and value['kind'] == 'ccrd-raw-activation' and value['bucket'] == BUCKET,
             'invalid raw activation')
    _require(type(value['source_commit']) is str and value['source_commit'] == SOURCE_COMMIT,
             'invalid base source commit')
    _index_activation(value['index_activation'])
    _ref(value['archive'], 'archives', 'zip', MAX_ARCHIVE)
    _ref(value['manifest'], 'manifests', 'jsonl', MAX_MANIFEST)
    _ref(value['base_metadata'], 'metadata', 'json.gz', MAX_ARCHIVE)
    _require((value['base_metadata']['bytes'], value['base_metadata']['sha256']) == BASE_METADATA,
             'unapproved baseline metadata identity')
    if value['overlay'] is not None:
        _ref(value['overlay'], 'objects', 'txt', MAX_OVERLAY)
    return value


def _identity(raw):
    return {'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}


def _check_ref(raw, ref, limit, name):
    _bytes(raw, limit, name)
    _require(_identity(raw) == {'bytes': ref['bytes'], 'sha256': ref['sha256']},
             f'{name} size or SHA-256 mismatch')


def _index(raw_activation, raw_manifest):
    activation = _index_activation(_json(_bytes(raw_activation, MAX_ACTIVATION, 'index activation'),
                                         'index activation'))
    _bytes(raw_manifest, MAX_INDEX, 'index manifest')
    _require(hashlib.sha256(raw_manifest).hexdigest() == activation['sha256'], 'index manifest SHA-256 mismatch')
    value = _json(raw_manifest, 'index manifest')
    generation = INDEX_PATH.fullmatch(activation['path']).group(1)
    _require(type(value.get('format')) is int and value['format'] == 2
             and value.get('generation') == generation, 'wrong index generation')
    # Existing four-source schema owns its fields, including URL/provenance fields.
    # Do not impose the new raw schema on that pre-existing manifest.
    try:
        lifecycle.references(value, activation['path'])
    except (KeyError, TypeError, AttributeError) as error:
        raise ValueError('invalid four-source index manifest') from error
    for name, database in value['databases'].items():
        _require(type(database.get('fts_rows')) is int, 'invalid index FTS row count type')
        if name in {'RMRB', 'PLA'}:
            _require(type(database.get('text_rows')) is int, 'invalid index text row count type')
    overrides = value.get('source_overrides')
    _require(type(overrides) is dict and set(overrides) == {CW0}, 'unsupported index source overrides')
    override = overrides[CW0]
    _require(type(override) is dict and set(override) in ({'bytes', 'sha256'}, {'bytes', 'sha256', 'url'}),
             'invalid CW:0 index override fields')
    _require(type(override['bytes']) is int and 0 < override['bytes'] <= MAX_OVERLAY,
             'invalid CW:0 index override size')
    _sha(override['sha256'])
    if 'url' in override:
        _require(type(override['url']) is str and bool(override['url']), 'invalid CW:0 source URL')
    return activation, value, {'bytes': override['bytes'], 'sha256': override['sha256']}


def _valid_path(path):
    _require(type(path) is str, 'manifest path is not a string')
    try:
        encoded = path.encode('utf-8', 'strict')
    except UnicodeError as error:
        raise ValueError('invalid UTF-8 path') from error
    parts = path.split('/')
    _require(0 < len(encoded) <= MAX_PATH and '\\' not in path and ':' not in path
             and not any(ord(c) < 32 or ord(c) == 127 for c in path)
             and 2 <= len(parts) <= 32 and parts[0] in {'CW', 'CCRD'}
             and all(p not in {'', '.', '..'} and len(p.encode('utf-8')) <= 255 for p in parts),
             'unsafe manifest path')
    return path


def _check_paths(records):
    spellings, kinds = {}, {}
    for record in records:
        parts = record['path'].split('/')
        for i in range(1, len(parts) + 1):
            prefix = '/'.join(parts[:i])
            key = unicodedata.normalize('NFC', prefix).casefold()
            kind = 'file' if i == len(parts) else 'dir'
            _require(key not in spellings or spellings[key] == prefix, 'ambiguous Unicode/case path')
            _require(key not in kinds or (kind == kinds[key] == 'dir'), 'duplicate or file/directory collision')
            spellings[key], kinds[key] = prefix, kind


def _manifest(raw):
    _bytes(raw, MAX_MANIFEST, 'base manifest')
    f = io.BytesIO(raw)

    def line():
        part = f.readline(32 * 1024 + 1)
        _require(part and len(part) <= 32 * 1024 and part.endswith(b'\n'), 'invalid manifest line')
        return _json(part, 'manifest line')

    head = line()
    _require(set(head) == {'format', 'source', 'count', 'total_size'}
             and head['format'] == 'cw-ccrd-raw-v1'
             and head['source'] == {'kind': 'git-commit', 'commit': SOURCE_COMMIT, 'object_format': 'sha1'},
             'invalid base manifest header or source commit')
    _require(type(head['count']) is int and head['count'] == BASE_COUNT and head['count'] <= MAX_FILES,
             'invalid base manifest file count')
    _require(type(head['total_size']) is int and 0 <= head['total_size'] <= MAX_TOTAL,
             'invalid base manifest total size')
    records, total, previous = [], 0, None
    for _ in range(head['count']):
        record = line()
        _require(set(record) == {'path', 'git_blob', 'sha256', 'size'}, 'invalid manifest record fields')
        path = _valid_path(record['path']).encode('utf-8')
        _require(previous is None or previous < path, 'manifest paths not sorted or duplicated')
        previous = path
        _require(type(record['size']) is int and 0 <= record['size'] <= MAX_FILE, 'invalid manifest file size')
        _require(type(record['git_blob']) is str and HEX40.fullmatch(record['git_blob']) is not None,
                 'invalid manifest Git blob')
        _sha(record['sha256'])
        total += record['size']
        _require(total <= MAX_TOTAL, 'manifest total size limit')
        records.append(record)
    _require(not f.read(1) and total == head['total_size'], 'manifest extra data or total size mismatch')
    _check_paths(records)
    _require({r['path'].split('/')[0] for r in records} == {'CW', 'CCRD'}, 'missing raw corpus root')
    matches = [r for r in records if r['path'] == CW0]
    _require(len(matches) == 1, 'missing CW:0 base record')
    return records, {'bytes': matches[0]['size'], 'sha256': matches[0]['sha256']}


def _read_exact(f, count):
    data = f.read(count)
    _require(len(data) == count, 'truncated ZIP')
    return data


def _archive(raw, records):
    """Verify narrow, contiguous ZIP headers and every decompressed byte/hash."""
    f = io.BytesIO(raw)
    length = len(raw)
    _require(EOCD.size <= length <= MAX_ARCHIVE, 'ZIP size limit')
    f.seek(length - EOCD.size)
    sig, disk, cd_disk, disk_count, count, cd_size, cd_start, comment = EOCD.unpack(_read_exact(f, EOCD.size))
    _require(sig == b'PK\x05\x06' and disk == cd_disk == 0 and disk_count == count and comment == 0,
             'invalid ZIP end record')
    _require(count <= MAX_FILES and count == len(records) and cd_size <= MAX_CENTRAL
             and cd_start + cd_size == length - EOCD.size, 'invalid ZIP central bounds/count')
    f.seek(cd_start)
    entries = []
    for record in records:
        _require(f.tell() + CENTRAL.size <= cd_start + cd_size, 'ZIP central header bounds')
        (magic, made, needed, flags, method, mtime, mdate, crc, csize, usize,
         nlen, xlen, clen, start_disk, internal, external, offset) = CENTRAL.unpack(_read_exact(f, CENTRAL.size))
        _require(magic == b'PK\x01\x02' and made >> 8 == 3 and needed <= 20
                 and flags in (0, 0x800) and method == 8 and xlen == clen == start_disk == 0
                 and stat.S_ISREG(external >> 16), 'unsupported ZIP member')
        _require(0 < nlen <= MAX_PATH and f.tell() + nlen <= cd_start + cd_size, 'ZIP path bounds')
        name = _read_exact(f, nlen)
        _require(name == record['path'].encode('utf-8') and (flags == 0x800 or name.isascii())
                 and usize == record['size'] and usize <= MAX_FILE and csize <= MAX_ARCHIVE,
                 'ZIP member path or size mismatch')
        entries.append((offset, flags, method, mtime, mdate, crc, csize, usize, name, record))
    _require(f.tell() == cd_start + cd_size, 'ZIP central size mismatch')
    next_offset = 0
    for offset, flags, method, mtime, mdate, crc, csize, usize, name, record in entries:
        _require(offset == next_offset and next_offset + LOCAL.size <= cd_start, 'invalid ZIP local offset')
        f.seek(next_offset)
        (magic, needed, lf, lm, lt, ld, lc, lcs, lus, nlen, xlen) = LOCAL.unpack(_read_exact(f, LOCAL.size))
        _require(magic == b'PK\x03\x04' and needed <= 20 and xlen == 0
                 and (lf, lm, lt, ld, lc, lcs, lus, nlen) ==
                     (flags, method, mtime, mdate, crc, csize, usize, len(name))
                 and f.tell() + nlen <= cd_start and _read_exact(f, nlen) == name,
                 'ZIP local header mismatch')
        next_offset = f.tell() + csize
        _require(next_offset <= cd_start, 'ZIP member overlaps central directory')
        dec = zlib.decompressobj(-15)
        sha = hashlib.sha256()
        git = hashlib.sha1(b'blob ' + str(usize).encode('ascii') + b'\0')
        remaining, compressed, actual_crc = usize, csize, 0
        while compressed:
            data = _read_exact(f, min(CHUNK, compressed))
            compressed -= len(data)
            while data:
                before = len(data)
                try:
                    out = dec.decompress(data, min(CHUNK, remaining + 1))
                except zlib.error as error:
                    raise ValueError('invalid ZIP DEFLATE') from error
                data = dec.unconsumed_tail
                _require(not dec.unused_data and len(out) <= remaining, 'invalid ZIP expanded size')
                remaining -= len(out)
                sha.update(out); git.update(out)
                actual_crc = zlib.crc32(out, actual_crc)
                _require(out or len(data) < before, 'ZIP DEFLATE made no progress')
                _require(not dec.eof or (not data and compressed == 0), 'trailing ZIP compressed data')
        _require(dec.eof and not dec.unused_data and not dec.unconsumed_tail and remaining == 0
                 and actual_crc == crc and sha.hexdigest() == record['sha256']
                 and git.hexdigest() == record['git_blob'], 'ZIP member CRC, size or hash mismatch')
    _require(next_offset == cd_start, 'hidden bytes before ZIP central directory')


@dataclass(frozen=True)
class VerifiedRelease:
    """Immutable offline verification summary; not a publication authorization."""
    release_sha256: str
    index_generation: str
    index_manifest_sha256: str
    base_manifest_sha256: str
    archive_sha256: str
    base_metadata_sha256: str
    cw0_sha256: str
    cw0_bytes: int
    overlay_present: bool
    count: int


def verify_release(raw, *, index_activation, index_manifest, archive, manifest, base_metadata,
                   trusted_manifest_sha256, overlay=None):
    """Verify one exact snapshot; reviewed trust anchor and index are independent inputs.

    No file handles are opened. Callers must make immutable, stable byte snapshots
    of local inputs first; mutable buffers are rejected instead of being retained.
    """
    release = decode_release(raw)
    _sha(trusted_manifest_sha256)
    activation, index, override = _index(index_activation, index_manifest)
    _require(release['index_activation'] == activation, 'raw release index activation differs')
    _require(release['manifest']['sha256'] == trusted_manifest_sha256, 'untrusted base manifest digest')
    _check_ref(manifest, release['manifest'], MAX_MANIFEST, 'base manifest')
    _check_ref(archive, release['archive'], MAX_ARCHIVE, 'base archive')
    _check_ref(base_metadata, release['base_metadata'], MAX_ARCHIVE, 'base metadata')
    records, base_cw0 = _manifest(manifest)
    _archive(archive, records)
    if release['overlay'] is None:
        _require(overlay is None, 'unexpected overlay bytes for null overlay')
        _require(base_cw0 == override, 'null overlay differs from index CW:0')
    else:
        _check_ref(overlay, release['overlay'], MAX_OVERLAY, 'overlay')
        _require(_identity(overlay) == override, 'overlay differs from index CW:0')
    return VerifiedRelease(hashlib.sha256(raw).hexdigest(), index['generation'], activation['sha256'],
                           trusted_manifest_sha256, release['archive']['sha256'],
                           release['base_metadata']['sha256'], override['sha256'],
                           override['bytes'], release['overlay'] is not None, len(records))


def verify_successor(*, parent_release, parent_index_activation, parent_index_manifest,
                     child_release, child_index_activation, child_index_manifest,
                     archive, manifest, base_metadata, trusted_manifest_sha256, approved_description,
                     approved_description_sha256, approved_child_release_sha256,
                     parent_overlay=None, child_overlay=None):
    """Verify both raw snapshots and reproduce the approved CW:0 staging plan.

    ``approved_description`` is an immutable UTF-8 JSON byte snapshot. Its
    exact SHA-256 and the exact child raw activation SHA-256 must be separately
    approved beforehand, not inferred from untrusted inputs at this boundary.
    The caller must likewise authenticate the parent/index activations and
    reviewed base manifest. Plan reproduction does not verify the described
    candidate object bytes, writer isolation, publication, recovery, or
    runtime availability.
    """
    _bytes(child_release, MAX_ACTIVATION, 'child raw activation')
    _sha(approved_child_release_sha256)
    _require(hashlib.sha256(child_release).hexdigest() == approved_child_release_sha256,
             'approved child raw activation SHA-256 mismatch')
    _bytes(approved_description, MAX_DESCRIPTION, 'approved description')
    _sha(approved_description_sha256)
    _require(hashlib.sha256(approved_description).hexdigest() == approved_description_sha256,
             'approved description SHA-256 mismatch')
    description = _json(approved_description, 'approved description')
    parent = verify_release(parent_release, index_activation=parent_index_activation,
                            index_manifest=parent_index_manifest, archive=archive, manifest=manifest,
                            base_metadata=base_metadata, trusted_manifest_sha256=trusted_manifest_sha256,
                            overlay=parent_overlay)
    child = verify_release(child_release, index_activation=child_index_activation,
                           index_manifest=child_index_manifest, archive=archive, manifest=manifest,
                           base_metadata=base_metadata, trusted_manifest_sha256=trusted_manifest_sha256,
                           overlay=child_overlay)
    candidate = _json(child_index_manifest, 'index manifest')
    _require(candidate.get('previous_index_manifest_sha256') == parent.index_manifest_sha256,
             'candidate index has wrong exact parent')
    _require(parent.index_generation != child.index_generation, 'candidate index generation is unchanged')
    old, new = decode_release(parent_release), decode_release(child_release)
    _require(old['source_commit'] == new['source_commit'] and old['archive'] == new['archive']
             and old['manifest'] == new['manifest'] and old['base_metadata'] == new['base_metadata'],
             'raw base changed across index transition')

    # Import lazily so standalone raw snapshot checks need no planner extras.
    # A missing planner/dependency is fatal: never fall back to the parent-only check.
    try:
        planning = (importlib.import_module('.ccrd_staging_plan', package=__package__) if __package__
                    else importlib.import_module('ccrd_staging_plan'))
    except ImportError as error:
        raise RuntimeError('CCRD staging planner or its dependencies are unavailable') from error
    plan = planning.make(parent_index_manifest, description)
    planned_manifest = lifecycle.canonical(plan['manifest'])
    _require(child_index_manifest == planned_manifest
             and child.index_manifest_sha256 == plan['manifest_sha256']
             and hashlib.sha256(planned_manifest).hexdigest() == plan['manifest_sha256']
             and child.index_generation == plan['generation']
             and _json(child_index_activation, 'index activation')['path'] ==
                 f"generations/{plan['generation']}/manifest.json",
             'child index differs from the approved staging plan')
    return parent, child


def make_release(*, index_activation, index_manifest, archive, manifest, base_metadata,
                 trusted_manifest_sha256, overlay=None):
    """Make canonical inert activation bytes, after performing the complete verification."""
    activation = _index_activation(_json(_bytes(index_activation, MAX_ACTIVATION, 'index activation'),
                                         'index activation'))
    _bytes(archive, MAX_ARCHIVE, 'base archive')
    _bytes(manifest, MAX_MANIFEST, 'base manifest')
    _bytes(base_metadata, MAX_ARCHIVE, 'base metadata')
    if overlay is not None:
        _bytes(overlay, MAX_OVERLAY, 'overlay')

    def ref(raw, directory, suffix):
        identity = _identity(raw)
        return {'path': f"raw-corpus/v1/{directory}/{identity['sha256']}.{suffix}", **identity}

    value = {'version': 1, 'kind': 'ccrd-raw-activation', 'bucket': BUCKET,
             'index_activation': activation, 'source_commit': SOURCE_COMMIT,
             'archive': ref(archive, 'archives', 'zip'), 'manifest': ref(manifest, 'manifests', 'jsonl'),
             'base_metadata': ref(base_metadata, 'metadata', 'json.gz'),
             'overlay': None if overlay is None else ref(overlay, 'objects', 'txt')}
    raw = canonical(value)
    verify_release(raw, index_activation=index_activation, index_manifest=index_manifest, archive=archive,
                   manifest=manifest, base_metadata=base_metadata,
                   trusted_manifest_sha256=trusted_manifest_sha256, overlay=overlay)
    return raw
