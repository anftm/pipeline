"""Offline, content-addressed raw/index staging pins; no storage or deletion I/O.

``make`` reproduces the v1 CW:0 update plan, retaining both raw snapshots,
both immutable index manifests and their direct references. ``decode`` and
``references`` revalidate the whole v1 pin and require the same independently
approved child activation SHA-256. The v1 maker must authenticate the parent
activation, parent pointer, child activation and approved description.

``make_bootstrap`` pins the first raw activation against the *unchanged* incumbent
index activation and full manifest. ``decode_bootstrap`` and ``bootstrap_references``
require the same independent approvals as the maker. The v2 pin retains the raw
objects, the immutable index manifest, and its declared databases, metadata and
yearly archives. There is no parent raw or candidate index. Space activations and
legacy provenance URLs are not treated as bucket references.

The caller must authenticate the approvals and independently verify that ``base_cw0``
is the CW:0 identity in the reviewed base manifest. This module does not verify
member bytes or their nested references, provenance, absence of an existing raw
activation, live incumbent identity, writer isolation or durable pin readback.
Existing protection roots remain necessary. Collector apply still blocks on
observed pins; read-only verification reports are not deletion authority.
A pin is not a shared writer fence. No publication, retirement or deletion is offered.
"""
from __future__ import annotations

import hashlib
import importlib
import json
import re

try:
    from . import ccrd_candidate_preflight as preflight
    from . import ccrd_lifecycle as lifecycle
    from . import ccrd_newspaper_transport as transport
    from . import ccrd_raw_release as raw_release
except ImportError:
    import ccrd_candidate_preflight as preflight
    import ccrd_lifecycle as lifecycle
    import ccrd_newspaper_transport as transport
    import ccrd_raw_release as raw_release

BUCKET = 'vomebook/ccrd-index'
SOURCE_COMMIT = 'b8ba162639080a1609b6d98b9a083c9806440bd5'
CW0 = "CW/Some of Chairman Mao's Instructions 毛主席1975-1976年部分指示补遗.txt"
PIN_PREFIX = 'control/raw-staging-pins/'
MAX_POINTER = 2 * 1024 * 1024
MAX_DESCRIPTION = 2 * 1024 * 1024
MAX_ACTIVATION = 64 * 1024
MAX_PIN = 10 * 1024 * 1024
MAX_ARCHIVE = 512 * 1024 * 1024
MAX_MANIFEST = 32 * 1024 * 1024
MAX_OVERLAY = 32 * 1024 * 1024
SHA = re.compile(r'[0-9a-f]{64}\Z')
REV = re.compile(r'[0-9a-f]{40}\Z')
GENERATION = re.compile(r'ccrd-four-[0-9a-f]{64}\Z')
PIN_PATH = re.compile(r'control/raw-staging-pins/([0-9a-f]{64})\.json\Z')
FIELDS = {'version', 'kind', 'status', 'bucket', 'parent_pointer_sha256', 'parent_pointer_hex',
          'parent_activation_sha256', 'parent_raw_activation', 'description_sha256', 'description_hex',
          'candidate_identity', 'candidate_raw_activation', 'candidate_activation_sha256',
          'trusted_base_manifest_sha256', 'base_cw0'}
BOOTSTRAP_KIND = 'ccrd-raw-bootstrap-pin'
BOOTSTRAP_FIELDS = {'version', 'kind', 'status', 'bucket', 'incumbent_index_activation',
                    'incumbent_index_manifest', 'bootstrap_raw_activation', 'base_cw0'}
MAX_INDEX_MANIFEST = raw_release.MAX_INDEX
# Match the existing staged-member and preserved newspaper database read ceilings.
MAX_INDEX_MEMBER = 4 * 1024**3
MAX_NEWSPAPER_DATABASE = 12 * 1024**3

# Four-source producer fields, including legacy provenance copied by
# prepare_ccrd_newspaper_generation.prepare. No unknown field is assumed inert.
INDEX_REQUIRED = {'format', 'kind', 'generation', 'tokenizer_version', 'base_metadata_sha256',
                  'databases', 'metadata', 'archives', 'source_overrides'}
INDEX_OPTIONAL = {'previous_base_metadata_sha256', 'previous_index_manifest_sha256',
                  'builder', 'source_archive', 'corpus_migration'}
DESCRIPTION_REQUIRED = {'version', 'kind', 'parent_generation', 'parent_pointer_sha256', 'old_text', 'new_text',
                        'source_observation', 'cw_database', 'preserved_databases', 'metadata', 'archives',
                        'metadata_target_files', 'non_target_database_audit', 'publication_ready',
                        'remote_writes', 'candidate_identity'}
DESCRIPTION_OPTIONAL = {'remaining'}


def _require(ok, message):
    if not ok:
        raise ValueError(message)


def _sha(value):
    _require(type(value) is str and SHA.fullmatch(value) is not None, 'invalid SHA-256')
    return value


def _digest(raw):
    return hashlib.sha256(raw).hexdigest()


def _bounded(raw, limit, label):
    _require(type(raw) is bytes and 0 < len(raw) <= limit, 'invalid ' + label + ' bytes')
    return raw


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        _require(key not in result, 'duplicate JSON key')
        result[key] = value
    return result


def _constant(_):
    raise ValueError('non-finite JSON number')


def _json(raw, limit, label, *, canonical=False):
    _bounded(raw, limit, label)
    try:
        value = json.loads(raw.decode('utf-8', 'strict'), object_pairs_hook=_pairs, parse_constant=_constant)
        _require(type(value) is dict, label + ' must be an object')
        # This also rejects unpaired Unicode surrogates anywhere in a snapshot.
        encoded = lifecycle.canonical(value)
        if canonical:
            _require(encoded == raw, label + ' is not canonical JSON')
    except (UnicodeError, json.JSONDecodeError, RecursionError, OverflowError) as error:
        raise ValueError('invalid ' + label + ' JSON') from error
    return value


def _exact(value, fields, label):
    _require(type(value) is dict and set(value) == fields, 'invalid ' + label + ' fields')


def _fields(value, required, optional, label):
    _require(type(value) is dict and required <= set(value) <= required | optional,
             'invalid or unknown ' + label + ' fields')


def _identity(value, label, limit):
    _exact(value, {'bytes', 'sha256'}, label)
    _require(type(value['bytes']) is int and 0 < value['bytes'] <= limit, 'invalid ' + label + ' size')
    _sha(value['sha256'])
    return value


def _raw_ref(value, directory, extension, limit):
    _exact(value, {'path', 'bytes', 'sha256'}, 'raw reference')
    _identity({'bytes': value['bytes'], 'sha256': value['sha256']}, 'raw reference', limit)
    _require(type(value['path']) is str and value['path'] ==
             f"raw-corpus/v1/{directory}/{value['sha256']}.{extension}", 'invalid raw reference path')


def _index_activation(value):
    _exact(value, {'version', 'kind', 'bucket', 'path', 'sha256'}, 'index activation')
    _require(type(value['version']) is int and value['version'] == 1
             and value['kind'] == 'ccrd-index-activation' and value['bucket'] == BUCKET,
             'invalid index activation')
    _sha(value['sha256'])
    _require(type(value['path']) is str and re.fullmatch(
        r'generations/ccrd-four-[0-9a-f]{64}/manifest\.json', value['path']) is not None,
        'invalid index activation path')


def _raw_activation(value):
    _exact(value, {'version', 'kind', 'bucket', 'source_commit', 'index_activation',
                   'archive', 'manifest', 'base_metadata', 'overlay'}, 'raw activation')
    _require(type(value['version']) is int and value['version'] == 1
             and value['kind'] == 'ccrd-raw-activation' and value['bucket'] == BUCKET
             and value['source_commit'] == SOURCE_COMMIT, 'invalid raw activation')
    _index_activation(value['index_activation'])
    _raw_ref(value['archive'], 'archives', 'zip', MAX_ARCHIVE)
    _raw_ref(value['manifest'], 'manifests', 'jsonl', MAX_MANIFEST)
    _raw_ref(value['base_metadata'], 'metadata', 'json.gz', MAX_ARCHIVE)
    _require((value['base_metadata']['bytes'], value['base_metadata']['sha256']) == raw_release.BASE_METADATA,
             'unapproved baseline metadata identity')
    if value['overlay'] is not None:
        _raw_ref(value['overlay'], 'objects', 'txt', MAX_OVERLAY)


def _override(manifest):
    overrides = manifest.get('source_overrides')
    _require(type(overrides) is dict and set(overrides) == {CW0}, 'unsupported index source overrides')
    item = overrides[CW0]
    _require(type(item) is dict and set(item) in ({'bytes', 'sha256'}, {'bytes', 'sha256', 'url'}),
             'invalid index CW:0 override fields')
    if 'url' in item:
        _require(type(item['url']) is str and bool(item['url']), 'invalid index CW:0 override URL')
    return _identity({'bytes': item['bytes'], 'sha256': item['sha256']}, 'index CW:0', MAX_OVERLAY)


def _index(manifest, path, *, bootstrap=False):
    _fields(manifest, INDEX_REQUIRED, INDEX_OPTIONAL, 'four-source index')
    _require(type(manifest['format']) is int and manifest['format'] == 2, 'invalid four-source index format')
    generation = manifest.get('generation')
    _require(type(generation) is str and GENERATION.fullmatch(generation) is not None
             and path == f'generations/{generation}/manifest.json', 'index generation/path mismatch')
    for name in ('previous_base_metadata_sha256', 'previous_index_manifest_sha256'):
        if name in manifest:
            _sha(manifest[name])
    if 'builder' in manifest and manifest['builder'] is not None:
        builder = manifest['builder']
        _exact(builder, {'url', 'sha256'}, 'builder provenance')
        _require(type(builder['url']) is str and bool(builder['url']), 'invalid builder URL')
        _sha(builder['sha256'])
    if 'source_archive' in manifest and manifest['source_archive'] is not None:
        source = manifest['source_archive']
        _exact(source, {'url', 'sha256', 'bytes'}, 'source archive provenance')
        _require(type(source['url']) is str and bool(source['url'])
                 and type(source['bytes']) is int and source['bytes'] > 0, 'invalid source archive provenance')
        _sha(source['sha256'])
    if 'corpus_migration' in manifest and manifest['corpus_migration'] is not None:
        _require(type(manifest['corpus_migration']) is str and bool(manifest['corpus_migration']),
                 'invalid corpus migration')
    databases = manifest['databases']
    _require(type(databases) is dict and set(databases) == {'CCRD', 'CW', 'RMRB', 'PLA'},
             'invalid four-source databases')
    for name, database in databases.items():
        required = {'path', 'bytes', 'sha256', 'documents', 'fts_rows'}
        optional = {'postings', 'snippet_anchors'}
        if name in {'RMRB', 'PLA'}:
            required |= {'source', 'index_profile', 'text_rows'}
        _fields(database, required, optional, 'index database')
        for count in ('documents', 'fts_rows', 'text_rows', 'postings', 'snippet_anchors'):
            if count in database:
                _require(type(database[count]) is int and database[count] >= 0, 'invalid index database count')
        if bootstrap:
            db_path = database['path']
            digest = _sha(database['sha256'])
            newspaper = name in {'RMRB', 'PLA'} and db_path == f'indexes/newspapers/{name}/{digest}.sqlite3'
            _require(type(db_path) is str and (newspaper or
                re.fullmatch(rf'generations/ccrd-[A-Za-z0-9._-]{{1,250}}/{name}\.sqlite3', db_path) is not None),
                'invalid bootstrap index database path')
            _identity({'bytes': database['bytes'], 'sha256': digest}, 'bootstrap index database',
                      MAX_NEWSPAPER_DATABASE if newspaper else MAX_INDEX_MEMBER)
    for name, extra in (('metadata', set()), ('archives', {'source', 'year', 'documents'})):
        items = manifest[name]
        _require(type(items) is list, 'invalid index ' + name)
        for item in items:
            _exact(item, {'bucket', 'path', 'bytes', 'sha256', 'role'} | extra, 'index ' + name + ' reference')
            if bootstrap:
                _identity({k: item[k] for k in ('bytes', 'sha256')}, 'bootstrap index ' + name, MAX_INDEX_MEMBER)
                _require(type(item['path']) is str and type(item['role']) is str
                         and (name != 'archives' or type(item['source']) is str),
                         'invalid bootstrap index reference fields')
    if bootstrap:
        prefix = f'generations/{generation}/'
        _require({ref['path'] for ref in manifest['metadata']} == {prefix + name for name in transport.METADATA_FILES},
                 'bootstrap index lacks the exact four-source metadata inventory')
    # Let unexpected internal exceptions propagate; they are not bad input.
    refs = lifecycle.references(manifest, path)
    _override(manifest)
    return refs


def _description(value):
    _fields(value, DESCRIPTION_REQUIRED, DESCRIPTION_OPTIONAL, 'candidate description')
    _require(type(value['version']) is int and value['version'] == 1
             and value['kind'] == 'ccrd-cw0-local-four-source-candidate'
             and type(value['remote_writes']) is int and value['remote_writes'] == 0
             and value['publication_ready'] is False, 'invalid inert candidate description')
    _require(type(value['parent_generation']) is str
             and GENERATION.fullmatch(value['parent_generation']) is not None, 'invalid candidate parent generation')
    _sha(value['parent_pointer_sha256']); _sha(value['candidate_identity'])
    for name in ('old_text', 'new_text'):
        _identity(value[name], 'candidate ' + name, MAX_OVERLAY)
    cw = value['cw_database']
    _exact(cw, {'parent_path', 'sha256', 'bytes'}, 'candidate CW database')
    lifecycle.safe_path(cw['parent_path']); _sha(cw['sha256'])
    _require(type(cw['bytes']) is int and cw['bytes'] > 0, 'invalid candidate CW database size')
    metadata = value['metadata']
    _require(type(metadata) is dict and bool(metadata), 'invalid candidate metadata')
    for path, item in metadata.items():
        lifecycle.safe_path(path)
        _exact(item, {'source', 'parent_path', 'sha256', 'bytes'}, 'candidate metadata member')
        lifecycle.safe_path(item['parent_path']); _sha(item['sha256'])
        _require(type(item['source']) is str and item['source'] in {'parent', 'candidate'}
                 and type(item['bytes']) is int and item['bytes'] > 0, 'invalid candidate metadata identity')
    targets = value['metadata_target_files']
    _require(type(targets) is list and all(type(path) is str for path in targets),
             'invalid candidate metadata target inventory')
    observation = value['source_observation']
    _fields(observation, {'revision', 'url', 'sha256', 'bytes', 'source_stable'}, {'remote_writes'},
            'source observation')
    revision, url = observation['revision'], observation['url']
    _require(type(revision) is str and REV.fullmatch(revision) is not None, 'invalid source revision')
    # These are exactly the constants and quoting rule used by preflight.plan.
    # This is static syntax validation: no fetch or provenance assertion.
    allowed = {f'{preflight.source.UPSTREAM_REPO}/{revision}/{preflight.quote(path, safe="/")}'
               for path in preflight.source.UPSTREAM_PATHS}
    _require(type(url) is str and url in allowed, 'source URL differs from pinned preflight allowlist')
    _require(type(observation['bytes']) is int and observation['bytes'] == value['new_text']['bytes']
             and observation['sha256'] == value['new_text']['sha256']
             and observation['source_stable'] is True, 'candidate source observation identity differs')
    if 'remote_writes' in observation:
        _require(type(observation['remote_writes']) is int and observation['remote_writes'] == 0,
                 'invalid source observation remote_writes')
    # This exact structure is returned by ccrd_cw_candidate.audit_unchanged,
    # which assemble() actually places in production candidate descriptions.
    # A stub or an incomplete claim is not a complete audit receipt.
    audit = value['non_target_database_audit']
    _exact(audit, {'non_target_rows', 'old_posting_rows', 'new_posting_rows',
                   'changed_posting_keys_checked', 'sqlite_integrity', 'seconds'}, 'non-target audit')
    _exact(audit['non_target_rows'], {'documents', 'fts', 'anchors', 'metadata'}, 'non-target row counts')
    for count in audit['non_target_rows'].values():
        _require(type(count) is int and count >= 0, 'invalid non-target row count')
    for name in ('old_posting_rows', 'new_posting_rows', 'changed_posting_keys_checked'):
        _require(type(audit[name]) is int and audit[name] >= 0, 'invalid posting count')
    _require(audit['sqlite_integrity'] == 'ok', 'invalid SQLite integrity result')
    _require(audit['changed_posting_keys_checked'] >= abs(audit['old_posting_rows'] - audit['new_posting_rows'])
             and audit['changed_posting_keys_checked'] <= audit['old_posting_rows'] + audit['new_posting_rows'],
             'inconsistent posting audit counts')
    _require(type(audit['seconds']) in (int, float) and audit['seconds'] >= 0, 'invalid audit duration')
    if 'remaining' in value:
        _require(type(value['remaining']) is list and all(type(x) is str for x in value['remaining']),
                 'invalid remaining gates')


def _unhex(value, limit, label):
    _require(type(value) is str and 0 < len(value) <= 2 * limit
             and re.fullmatch(r'(?:[0-9a-f]{2})+', value) is not None, 'invalid ' + label + ' hex')
    return bytes.fromhex(value)


def _union(refs):
    """Deduplicate qualified keys only when all recorded identities agree."""
    unique = {}
    for ref in refs:
        _require(type(ref) is dict and ref.get('bucket') == BUCKET, 'reference is outside the CCRD bucket')
        _require({'bucket', 'path', 'bytes', 'sha256', 'role'} <= set(ref), 'incomplete qualified reference')
        item = {key: ref[key] for key in ('bucket', 'path', 'bytes', 'sha256', 'role')}
        lifecycle.resource(item)
        key = (item['bucket'], item['path'])
        old = unique.get(key)
        _require(old is None or old == item, 'conflicting identities for the same bucket key')
        unique[key] = item
    return [unique[key] for key in sorted(unique)]


def _validate(value):
    _exact(value, FIELDS, 'pin')
    _require(type(value['version']) is int and value['version'] == 1
             and value['kind'] == 'ccrd-raw-staging-pin' and value['status'] == 'staging'
             and value['bucket'] == BUCKET, 'invalid staging pin envelope')
    for name in ('parent_pointer_sha256', 'parent_activation_sha256', 'candidate_activation_sha256',
                 'description_sha256', 'candidate_identity', 'trusted_base_manifest_sha256'):
        _sha(value[name])
    _identity(value['base_cw0'], 'trusted base CW:0', MAX_OVERLAY)
    parent = value['parent_raw_activation']
    child = value['candidate_raw_activation']
    _raw_activation(parent); _raw_activation(child)
    _require(_digest(lifecycle.canonical(parent)) == value['parent_activation_sha256'],
             'parent raw activation digest mismatch')
    _require(_digest(lifecycle.canonical(child)) == value['candidate_activation_sha256'],
             'candidate raw activation digest mismatch')
    _require(parent['source_commit'] == child['source_commit'] and parent['archive'] == child['archive']
             and parent['manifest'] == child['manifest'] and parent['base_metadata'] == child['base_metadata']
             and parent['manifest']['sha256'] == value['trusted_base_manifest_sha256'],
             'raw base or trusted manifest mismatch')

    pointer = _unhex(value['parent_pointer_hex'], MAX_POINTER, 'parent pointer')
    _require(_digest(pointer) == value['parent_pointer_sha256'], 'parent pointer digest mismatch')
    parent_index = _json(pointer, MAX_POINTER, 'parent index pointer')
    parent_activation = parent['index_activation']
    _require(parent_activation['sha256'] == value['parent_pointer_sha256'], 'parent index activation SHA mismatch')
    parent_refs = _index(parent_index, parent_activation['path'])
    old_cw = _override(parent_index)
    parent_cw = value['base_cw0'] if parent['overlay'] is None else {
        key: parent['overlay'][key] for key in ('bytes', 'sha256')}
    _require(parent_cw == old_cw, 'parent raw CW:0 differs from its index')

    description_raw = _unhex(value['description_hex'], MAX_DESCRIPTION, 'approved description')
    _require(_digest(description_raw) == value['description_sha256'], 'approved description digest mismatch')
    description = _json(description_raw, MAX_DESCRIPTION, 'approved description', canonical=True)
    _description(description)
    _require(description['candidate_identity'] == value['candidate_identity'], 'candidate identity mismatch')
    # Python considers True == 1 and 1.0 == 1; the planner's ordinary dict/list
    # equality cannot distinguish these. Compare JSON representations instead,
    # against the already strictly checked parent. This also closes unknown
    # nested archive/database fields without guessing a second legacy schema.
    expected_databases = {name: parent_index['databases'][name] for name in ('CCRD', 'RMRB', 'PLA')}
    _require(lifecycle.canonical(description['preserved_databases']) == lifecycle.canonical(expected_databases),
             'candidate preserved databases differ in value or type from parent')
    _require(lifecycle.canonical(description['archives']) == lifecycle.canonical(parent_index['archives']),
             'candidate archives differ in value or type from parent')
    try:
        planner = (importlib.import_module('.ccrd_staging_plan', package=__package__) if __package__
                   else importlib.import_module('ccrd_staging_plan'))
    except ImportError as error:
        raise RuntimeError('CCRD staging planner or its dependencies are unavailable') from error
    # Do not relabel internal planner failures as bad caller input.
    plan = planner.make(pointer, description)
    candidate_index = plan['manifest']
    candidate_raw = lifecycle.canonical(candidate_index)
    _bounded(candidate_raw, MAX_POINTER, 'candidate index manifest')
    candidate_activation = child['index_activation']
    _require(candidate_index.get('previous_index_manifest_sha256') == value['parent_pointer_sha256']
             and candidate_index.get('generation') == plan['generation']
             and candidate_activation['path'] == f"generations/{plan['generation']}/manifest.json"
             and candidate_activation['sha256'] == plan['manifest_sha256'] == _digest(candidate_raw),
             'candidate raw/index activation differs from the reproduced staging plan')
    _require(plan['generation'] != parent_index['generation'], 'candidate index generation is unchanged')
    candidate_refs = _index(candidate_index, candidate_activation['path'])
    new_cw = _override(candidate_index)
    child_cw = value['base_cw0'] if child['overlay'] is None else {
        key: child['overlay'][key] for key in ('bytes', 'sha256')}
    _require(child_cw == new_cw == description['new_text'], 'candidate raw CW:0 differs from index plan')

    refs = [*parent_refs, *candidate_refs]
    for activation, index_bytes in ((parent_activation, pointer), (candidate_activation, candidate_raw)):
        refs.append({'bucket': BUCKET, 'path': activation['path'], 'bytes': len(index_bytes),
                     'sha256': activation['sha256'], 'role': 'runtime'})
    for raw in (parent, child):
        for name in ('archive', 'manifest', 'base_metadata', 'overlay'):
            if raw[name] is not None:
                refs.append({'bucket': BUCKET, **raw[name], 'role': 'runtime'})
    return _union(refs)


def make(*, parent_raw_activation, parent_index_pointer, candidate_raw_activation,
         approved_description, parent_activation_sha256, parent_pointer_sha256,
         approved_child_activation_sha256, approved_description_sha256, trusted_base_manifest_sha256, base_cw0):
    """Return (content-addressed key, bytes); all approval digests are caller-supplied.

    The parent index pointer is preserved byte-for-byte and need not itself be
    canonical; raw activations, approved description and the pin must be. The
    supplied base CW:0 identity is trusted evidence, not verified manifest data.
    """
    parent = _json(parent_raw_activation, MAX_ACTIVATION, 'parent raw activation', canonical=True)
    child = _json(candidate_raw_activation, MAX_ACTIVATION, 'candidate raw activation', canonical=True)
    _bounded(parent_index_pointer, MAX_POINTER, 'parent pointer')
    description = _json(approved_description, MAX_DESCRIPTION, 'approved description', canonical=True)
    for digest in (parent_activation_sha256, parent_pointer_sha256, approved_child_activation_sha256,
                   approved_description_sha256, trusted_base_manifest_sha256):
        _sha(digest)
    _require(_digest(parent_raw_activation) == parent_activation_sha256, 'parent activation approval mismatch')
    _require(_digest(candidate_raw_activation) == approved_child_activation_sha256, 'child activation approval mismatch')
    _require(_digest(parent_index_pointer) == parent_pointer_sha256, 'parent pointer approval mismatch')
    _require(_digest(approved_description) == approved_description_sha256, 'description approval mismatch')
    value = {'version': 1, 'kind': 'ccrd-raw-staging-pin', 'status': 'staging', 'bucket': BUCKET,
             'parent_pointer_sha256': parent_pointer_sha256, 'parent_pointer_hex': parent_index_pointer.hex(),
             'parent_activation_sha256': parent_activation_sha256, 'parent_raw_activation': parent,
             'description_sha256': approved_description_sha256, 'description_hex': approved_description.hex(),
             'candidate_identity': description.get('candidate_identity'), 'candidate_raw_activation': child,
             'candidate_activation_sha256': approved_child_activation_sha256,
             'trusted_base_manifest_sha256': trusted_base_manifest_sha256, 'base_cw0': base_cw0}
    _validate(value)
    raw = lifecycle.canonical(value)
    _bounded(raw, MAX_PIN, 'pin')
    return PIN_PREFIX + _digest(raw) + '.json', raw


def _decode(raw, path, approved_child_activation_sha256):
    _sha(approved_child_activation_sha256)
    _require(type(path) is str and PIN_PATH.fullmatch(path) is not None, 'invalid staging pin path')
    value = _json(raw, MAX_PIN, 'pin', canonical=True)
    _require(PIN_PATH.fullmatch(path).group(1) == _digest(raw), 'staging pin key/content conflict')
    refs = _validate(value)
    _require(value['candidate_activation_sha256'] == approved_child_activation_sha256,
             'child activation approval mismatch')
    return value, refs


def decode(raw, *, path, approved_child_activation_sha256):
    """Validate the pin against an independently supplied child activation digest."""
    return _decode(raw, path, approved_child_activation_sha256)[0]


def references(raw, *, path, approved_child_activation_sha256):
    """Return sorted unique {bucket,path,bytes,sha256,role} after full validation."""
    return _decode(raw, path, approved_child_activation_sha256)[1]


def _validate_bootstrap(value):
    _exact(value, BOOTSTRAP_FIELDS, 'bootstrap pin')
    _require(type(value['version']) is int and value['version'] == 2
             and value['kind'] == BOOTSTRAP_KIND and value['status'] == 'staging'
             and value['bucket'] == BUCKET, 'invalid bootstrap pin envelope')
    base_cw0 = _identity(value['base_cw0'], 'trusted base CW:0', raw_release.MAX_FILE)
    index = value['incumbent_index_activation']
    _index_activation(index)
    _bounded(lifecycle.canonical(index), MAX_ACTIVATION, 'incumbent index activation')
    raw = value['bootstrap_raw_activation']
    _raw_activation(raw)
    _bounded(lifecycle.canonical(raw), MAX_ACTIVATION, 'bootstrap raw activation')
    _require(raw['index_activation'] == index, 'bootstrap raw activation differs from the incumbent index activation')
    manifest = value['incumbent_index_manifest']
    manifest_raw = _bounded(lifecycle.canonical(manifest), MAX_INDEX_MANIFEST, 'incumbent index manifest')
    _require(_digest(manifest_raw) == index['sha256'], 'incumbent index manifest SHA-256 mismatch')
    refs = _index(manifest, index['path'], bootstrap=True)
    raw_cw0 = base_cw0 if raw['overlay'] is None else {k: raw['overlay'][k] for k in ('bytes', 'sha256')}
    _require(raw_cw0 == _override(manifest), 'bootstrap raw CW:0 differs from the incumbent index')

    refs.append({'bucket': BUCKET, 'path': index['path'], 'bytes': len(manifest_raw),
                 'sha256': index['sha256'], 'role': 'runtime'})
    refs.extend({'bucket': BUCKET, **raw[name], 'role': 'runtime'}
                for name in ('archive', 'manifest', 'base_metadata', 'overlay') if raw[name] is not None)
    return _union(refs)


def _bootstrap_approvals(value, trusted_index_activation_sha256, trusted_index_manifest_sha256,
                         approved_bootstrap_activation_sha256, trusted_base_manifest_sha256, base_cw0):
    index = value['incumbent_index_activation']
    raw = value['bootstrap_raw_activation']
    for actual, trusted, label in (
        (_digest(lifecycle.canonical(index)), trusted_index_activation_sha256, 'incumbent index activation'),
        (index['sha256'], trusted_index_manifest_sha256, 'incumbent index manifest'),
        (_digest(lifecycle.canonical(raw)), approved_bootstrap_activation_sha256, 'bootstrap raw activation'),
        (raw['manifest']['sha256'], trusted_base_manifest_sha256, 'base manifest'),
    ):
        _require(actual == _sha(trusted), label + ' approval mismatch')
    _require(_identity(base_cw0, 'trusted base CW:0', raw_release.MAX_FILE) == value['base_cw0'],
             'trusted base CW:0 identity mismatch')


def make_bootstrap(*, incumbent_index_activation, incumbent_index_manifest, bootstrap_raw_activation,
                   trusted_index_activation_sha256, trusted_index_manifest_sha256,
                   approved_bootstrap_activation_sha256, trusted_base_manifest_sha256, base_cw0):
    """Return (key, canonical bytes) for an index-preserving first raw migration.

    All three snapshots must already be canonical and the digests must come
    from independent incumbent/approval evidence, not from this pin. ``base_cw0``
    must be independently extracted from the reviewed raw base manifest (not
    inferred from the incumbent override). Verify the actual raw objects
    separately with ``raw_release.verify_release``.
    """
    index = _json(incumbent_index_activation, MAX_ACTIVATION, 'incumbent index activation', canonical=True)
    manifest = _json(incumbent_index_manifest, MAX_INDEX_MANIFEST, 'incumbent index manifest', canonical=True)
    release = _json(bootstrap_raw_activation, MAX_ACTIVATION, 'bootstrap raw activation', canonical=True)
    base_cw0 = dict(_identity(base_cw0, 'trusted base CW:0', raw_release.MAX_FILE))
    value = {'version': 2, 'kind': BOOTSTRAP_KIND, 'status': 'staging', 'bucket': BUCKET,
             'incumbent_index_activation': index, 'incumbent_index_manifest': manifest,
             'bootstrap_raw_activation': release, 'base_cw0': base_cw0}
    _validate_bootstrap(value)
    _bootstrap_approvals(value, trusted_index_activation_sha256, trusted_index_manifest_sha256,
                         approved_bootstrap_activation_sha256, trusted_base_manifest_sha256, base_cw0)
    raw = _bounded(lifecycle.canonical(value), MAX_PIN, 'bootstrap pin')
    return PIN_PREFIX + _digest(raw) + '.json', raw


def _decode_bootstrap(raw, path, *approvals):
    _require(type(path) is str and PIN_PATH.fullmatch(path) is not None, 'invalid bootstrap pin path')
    value = _json(raw, MAX_PIN, 'bootstrap pin', canonical=True)
    _require(PIN_PATH.fullmatch(path).group(1) == _digest(raw), 'bootstrap pin key/content conflict')
    refs = _validate_bootstrap(value)
    _bootstrap_approvals(value, *approvals)
    return value, refs


def decode_bootstrap(raw, *, path, trusted_index_activation_sha256, trusted_index_manifest_sha256,
                     approved_bootstrap_activation_sha256, trusted_base_manifest_sha256, base_cw0):
    """Validate the exact key and v2 snapshot against independent approvals."""
    return _decode_bootstrap(raw, path, trusted_index_activation_sha256, trusted_index_manifest_sha256,
                             approved_bootstrap_activation_sha256, trusted_base_manifest_sha256, base_cw0)[0]


def bootstrap_references(raw, *, path, trusted_index_activation_sha256, trusted_index_manifest_sha256,
                         approved_bootstrap_activation_sha256, trusted_base_manifest_sha256, base_cw0):
    """Return sorted, unique qualified direct references after full v2 validation."""
    return _decode_bootstrap(raw, path, trusted_index_activation_sha256, trusted_index_manifest_sha256,
                             approved_bootstrap_activation_sha256, trusted_base_manifest_sha256, base_cw0)[1]


def retention_references(value, *, path):
    """Conservatively retain a content-addressed pin's full closure for GC.

    A pin can only add protection, not prove an independent approval. The
    writer must separately authenticate all approvals before creating the root.
    The lifecycle caller must separately require exact canonical on-disk bytes.
    """
    raw = lifecycle.canonical(value)
    _bounded(raw, MAX_PIN, 'pin')
    _require(type(path) is str and PIN_PATH.fullmatch(path) is not None
             and PIN_PATH.fullmatch(path).group(1) == _digest(raw), 'staging pin key/content conflict')
    if type(value) is dict and value.get('kind') == BOOTSTRAP_KIND:
        return _validate_bootstrap(value)
    return _validate(value)
