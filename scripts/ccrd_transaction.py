"""Content-addressed CCRD activation transaction with one conditional head.

This journal tracks intent and recovery observations; it does not itself deploy
Space, mutate the CCRD pointer, or fence independent writers. A single-object
CAS is not a cross-object lock and cannot prevent an external ABA change.
"""
from __future__ import annotations

import hashlib
import json
import re
import uuid
from dataclasses import dataclass
from typing import Protocol

try:
    from . import ccrd_activation_inspection as activation
    from . import ccrd_lifecycle as lifecycle
    from .reader_page_cas import strong_etag
except ImportError:
    import ccrd_activation_inspection as activation
    import ccrd_lifecycle as lifecycle
    from reader_page_cas import strong_etag


HEAD = 'control/cw0-publication-head.json'
ROOT = 'control/cw0-publications/'
ID = re.compile(r'[0-9a-f]{32}\Z')
SHA = re.compile(r'[0-9a-f]{64}\Z')
REV = re.compile(r'[0-9a-f]{40}\Z')
GEN = re.compile(r'ccrd-four-[0-9a-f]{64}\Z')
MAX_BYTES = 256 * 1024
STATES = {'prepared', 'space-intent', 'space-claimed', 'space-verified', 'pointer-intent', 'pointer-claimed',
          'pointer-verified', 'complete', 'rollback-intent', 'rollback-claimed', 'rolled-back'}
STATE_SEQUENCE = {'prepared': {0}, 'space-intent': {1}, 'space-verified': {2},
                  'pointer-intent': {3}, 'pointer-verified': {4}, 'complete': {5},
                  'rollback-intent': {2, 3, 4, 5}, 'rolled-back': {3, 4, 5, 6}}
MAX_HISTORY_RECORDS = 10_000
MAX_TRANSACTION_RECORDS = 10


class Store(Protocol):
    def read_head(self) -> tuple[bytes | None, str | None]: ...
    def put_head(self, raw: bytes, expected_etag: str | None) -> None: ...
    def read_record(self, key: str) -> bytes | None: ...
    def put_record(self, key: str, raw: bytes) -> None: ...
    def read_evidence(self, key: str) -> bytes | None: ...
    def put_evidence(self, key: str, raw: bytes) -> None: ...
    def read_intent(self, key: str) -> bytes | None: ...
    def put_intent(self, key: str, raw: bytes) -> None: ...


def _exact(raw: bytes, fields: set[str]) -> dict:
    if not isinstance(raw, bytes) or not 0 < len(raw) <= MAX_BYTES:
        raise ValueError('invalid CCRD transaction object size')
    try:
        value = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError('invalid CCRD transaction JSON') from error
    if not isinstance(value, dict) or set(value) != fields or lifecycle.canonical(value) != raw:
        raise ValueError('invalid or noncanonical CCRD transaction schema')
    return value


def _match(value: object, pattern: re.Pattern, label: str) -> str:
    if not isinstance(value, str) or not pattern.fullmatch(value):
        raise ValueError('invalid CCRD ' + label)
    return value


def _head(raw: bytes) -> dict:
    value = _exact(raw, {'version', 'kind', 'transaction', 'sequence', 'record'})
    if (type(value['version']) is not int or value['version'] != 1 or value['kind'] != 'ccrd-cw0-transaction-head'
            or type(value['sequence']) is not int or not 0 <= value['sequence'] <= 1_000_000):
        raise ValueError('invalid CCRD transaction head')
    _match(value['transaction'], ID, 'transaction ID'); _match(value['record'], SHA, 'record digest')
    return value


def _record_schema(raw):
    keys = {'version', 'kind', 'transaction', 'sequence', 'prior', 'state', 'parent_sha256', 'candidate_generation',
            'candidate_manifest_sha256', 'activation_plan_sha256', 'durable_intent_sha256', 'parent_space_revision', 'space_revision',
            'evidence_sha256', 'rollback_revision', 'rollback_evidence_sha256'}
    if not isinstance(raw, bytes) or not 0 < len(raw) <= MAX_BYTES:
        raise ValueError('invalid CCRD transaction object size')
    try:
        preview = json.loads(raw)
    except (TypeError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError('invalid CCRD transaction record') from error
    version = preview.get('version') if isinstance(preview, dict) else None
    if type(version) is int and version in (2, 3):
        keys.add('previous_transaction')
    if version == 3:
        keys.add('write_claim')
        if preview.get('state') in ('pointer-verified', 'complete') and 'pointer_etag' in preview:
            keys.add('pointer_etag')
            strong_etag(preview['pointer_etag'])
    return _exact(raw, keys)


def _record_identity(value):
    if (type(value['version']) is not int or value['version'] not in {1, 2, 3}
            or value['kind'] != 'ccrd-cw0-transaction-record'
            or type(value['sequence']) is not int or not 0 <= value['sequence'] <= 1_000_000
            or not isinstance(value['state'], str) or value['state'] not in STATES):
        raise ValueError('invalid CCRD transaction record')
    _match(value['transaction'], ID, 'transaction ID')


def _record_previous_reference(value):
    if value['version'] in {2, 3} and value['previous_transaction'] is not None:
        previous = value['previous_transaction']
        if not isinstance(previous, dict) or set(previous) != {'transaction', 'record', 'sequence'}:
            raise ValueError('invalid CCRD previous transaction reference')
        _match(previous['transaction'], ID, 'previous transaction ID')
        _match(previous['record'], SHA, 'previous transaction record')
        if (previous['transaction'] == value['transaction'] or type(previous['sequence']) is not int
                or not 0 <= previous['sequence'] < MAX_TRANSACTION_RECORDS):
            raise ValueError('invalid CCRD previous transaction identity')


def _record_digests(value):
    for key in ('parent_sha256', 'candidate_manifest_sha256', 'activation_plan_sha256', 'durable_intent_sha256'):
        _match(value[key], SHA, key)
    _match(value['candidate_generation'], GEN, 'candidate generation')
    _match(value['parent_space_revision'], REV, 'parent Space revision')
    if value['space_revision'] is not None:
        _match(value['space_revision'], REV, 'Space revision')
    if value['evidence_sha256'] is not None:
        _match(value['evidence_sha256'], SHA, 'evidence digest')
    if value['rollback_revision'] is not None:
        _match(value['rollback_revision'], REV, 'rollback revision')
    if value['rollback_evidence_sha256'] is not None:
        _match(value['rollback_evidence_sha256'], SHA, 'rollback evidence digest')
    if value['prior'] is not None:
        _match(value['prior'], SHA, 'prior record')


def _record_sequence(value):
    if value['version'] in {1, 2}:
        valid_sequence = value['sequence'] in STATE_SEQUENCE.get(value['state'], set())
    else:
        valid_sequence = value['sequence'] < MAX_TRANSACTION_RECORDS
        claim = value['write_claim']
        claimed_states = {'space-claimed': 'space', 'pointer-claimed': 'pointer', 'rollback-claimed': 'rollback'}
        if value['state'] in claimed_states:
            if (not isinstance(claim, dict) or set(claim) != {'operation', 'id'}
                    or claim['operation'] != claimed_states[value['state']]):
                raise ValueError('CCRD write claim does not match state')
            _match(claim['id'], ID, 'write claim ID')
        elif claim is not None:
            raise ValueError('CCRD write claim appears outside a claimed state')
    if (not valid_sequence or (value['sequence'] == 0) != (value['prior'] is None)
            or (value['sequence'] == 0) != (value['state'] == 'prepared')):
        raise ValueError('CCRD transaction predecessor or state sequence differs')


def _record_activation_state(value):
    if value['state'] in {'prepared', 'space-intent', 'space-claimed'}:
        if value['space_revision'] is not None or value['evidence_sha256'] is not None:
            raise ValueError('CCRD transaction reports Space evidence before activation')
    elif value['state'] not in {'rollback-intent', 'rollback-claimed', 'rolled-back'} and (
            value['space_revision'] is None or value['evidence_sha256'] is None):
        raise ValueError('CCRD transaction lacks Space activation evidence')
    if (value['space_revision'] is None) != (value['evidence_sha256'] is None):
        raise ValueError('CCRD activation revision and evidence must occur together')


def _record_rollback_state(value):
    if value['state'] == 'rolled-back':
        if value['rollback_revision'] is None or value['rollback_evidence_sha256'] is None:
            raise ValueError('CCRD rollback evidence is missing')
    elif value['rollback_revision'] is not None or value['rollback_evidence_sha256'] is not None:
        raise ValueError('CCRD rollback evidence appears before rollback completion')


def _record_evidence_state(value):
    _record_activation_state(value)
    _record_rollback_state(value)


def _record(raw: bytes) -> dict:
    value = _record_schema(raw)
    _record_identity(value)
    _record_previous_reference(value)
    _record_digests(value)
    _record_sequence(value)
    _record_evidence_state(value)
    return value


def _advance_identity(previous, current, previous_digest):
    immutable = {'version', 'kind', 'transaction', 'parent_sha256', 'candidate_generation',
                 'candidate_manifest_sha256', 'activation_plan_sha256', 'durable_intent_sha256', 'parent_space_revision'}
    if previous.get('previous_transaction') != current.get('previous_transaction'):
        raise ValueError('CCRD previous transaction reference changed')
    if (any(previous[key] != current[key] for key in immutable)
            or current['sequence'] != previous['sequence'] + 1 or current['prior'] != previous_digest):
        raise ValueError('CCRD transaction immutable identity or predecessor changed')


def _allowed_transition(version):
    legacy = {('prepared', 'space-intent'), ('space-intent', 'space-verified'),
              ('space-verified', 'pointer-intent'), ('pointer-intent', 'pointer-verified'),
              ('pointer-verified', 'complete'), ('space-intent', 'rollback-intent'),
              ('space-verified', 'rollback-intent'), ('pointer-intent', 'rollback-intent'),
              ('pointer-verified', 'rollback-intent'), ('rollback-intent', 'rolled-back')}
    current = {('prepared', 'space-intent'), ('space-intent', 'space-claimed'),
               ('space-intent', 'space-verified'), ('space-claimed', 'space-verified'),
               ('space-verified', 'pointer-intent'), ('pointer-intent', 'pointer-claimed'),
               ('pointer-intent', 'pointer-verified'), ('pointer-claimed', 'pointer-verified'),
               ('pointer-verified', 'complete'), ('space-intent', 'rollback-intent'),
               ('space-claimed', 'rollback-intent'), ('space-verified', 'rollback-intent'),
               ('pointer-intent', 'rollback-intent'), ('pointer-claimed', 'rollback-intent'),
               ('pointer-verified', 'rollback-intent'), ('rollback-intent', 'rollback-claimed'),
               ('rollback-intent', 'rolled-back'), ('rollback-claimed', 'rolled-back')}
    return legacy if version in {1, 2} else current


def _advance_claim(previous, current):
    if previous['version'] == 3:
        before, after = previous['write_claim'], current['write_claim']
        if current['state'] in {'space-claimed', 'pointer-claimed', 'rollback-claimed'}:
            if before is not None or after is None:
                raise ValueError('invalid CCRD write claim transition')
        elif before is not None and after is not None:
            raise ValueError('invalid CCRD write claim removal')


def _advance_evidence(previous, current, pair):
    activation_write = pair in {('space-intent', 'space-verified'), ('space-claimed', 'space-verified')}
    if not activation_write and (previous['space_revision'] != current['space_revision']
                                 or previous['evidence_sha256'] != current['evidence_sha256']):
        raise ValueError('CCRD transaction activation evidence changed')
    if pair != ('pointer-claimed', 'pointer-verified') and previous.get('pointer_etag') != current.get('pointer_etag'):
        raise ValueError('CCRD verified pointer ETag changed in the journal')
    rollback_write = pair in {('rollback-intent', 'rolled-back'), ('rollback-claimed', 'rolled-back')}
    if not rollback_write and (previous['rollback_revision'] != current['rollback_revision']
                               or previous['rollback_evidence_sha256'] != current['rollback_evidence_sha256']):
        raise ValueError('CCRD transaction rollback evidence changed')


def _advance(previous: dict, current: dict, previous_digest: str) -> None:
    _advance_identity(previous, current, previous_digest)
    pair = (previous['state'], current['state'])
    if pair not in _allowed_transition(previous['version']):
        raise ValueError('invalid CCRD transaction state transition')
    _advance_claim(previous, current)
    _advance_evidence(previous, current, pair)


def _successor(previous: dict, current: dict, previous_digest: str) -> None:
    """Bind a new root to the exact terminal predecessor and restored parent."""
    reference = current.get('previous_transaction')
    expected = {'transaction': previous['transaction'], 'record': previous_digest, 'sequence': previous['sequence']}
    parent = previous['candidate_manifest_sha256'] if previous['state'] == 'complete' else previous['parent_sha256']
    if (current['version'] not in {2, 3} or current['sequence'] != 0 or current['state'] != 'prepared'
            or current['prior'] is not None or reference != expected or current['transaction'] == previous['transaction']
            or previous['state'] not in {'complete', 'rolled-back'} or current['parent_sha256'] != parent):
        raise ValueError('invalid CCRD successor transaction or terminal parent')


@dataclass(frozen=True)
class Current:
    head: dict
    head_raw: bytes
    etag: str
    record: dict
    record_raw: bytes


def _record_key(transaction: str, digest: str) -> str:
    return f'{ROOT}{transaction}/records/{digest}.json'


def _evidence_key(transaction: str, digest: str) -> str:
    return f'{ROOT}{transaction}/evidence/{digest}.json'


def _intent_key(transaction: str, digest: str) -> str:
    return f'{ROOT}{transaction}/intents/{digest}.json'


def _decode_intent(raw, record, *, version=1, extra_fields=()):
    keys = {'version', 'kind', 'parent_pointer_hex', 'candidate_manifest_hex', 'activation_plan'}
    if not isinstance(raw, bytes) or not 0 < len(raw) <= MAX_BYTES:
        raise ValueError('bounded CCRD durable intent is required')
    try:
        value = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as error:
        raise ValueError('invalid CCRD durable intent JSON') from error
    if (not isinstance(value, dict) or set(value) != keys.union(extra_fields)
            or type(value['version']) is not int or value['version'] != version
            or value['kind'] != 'ccrd-cw0-durable-intent' or lifecycle.canonical(value) != raw):
        raise ValueError('invalid CCRD durable intent schema')
    parent, candidate = _intent_snapshots(value)
    parent_value = _intent_manifests(parent, candidate, record, version)
    plan = value['activation_plan']
    _validate_intent_plan(plan, parent_value, record)
    _validate_parent_activation(plan, parent_value, record)
    return value


def _intent_snapshots(value):
    if (not isinstance(value['parent_pointer_hex'], str) or not isinstance(value['candidate_manifest_hex'], str)
            or not re.fullmatch(r'(?:[0-9a-f]{2})+', value['parent_pointer_hex'])
            or not re.fullmatch(r'(?:[0-9a-f]{2})+', value['candidate_manifest_hex'])):
        raise ValueError('invalid CCRD durable intent snapshots')
    try:
        return bytes.fromhex(value['parent_pointer_hex']), bytes.fromhex(value['candidate_manifest_hex'])
    except (ValueError, TypeError) as error:
        raise ValueError('invalid CCRD durable intent snapshots') from error


def _intent_manifests(parent, candidate, record, version=1):
    if hashlib.sha256(parent).hexdigest() != record['parent_sha256']:
        raise ValueError('CCRD durable intent parent bytes differ')
    if hashlib.sha256(candidate).hexdigest() != record['candidate_manifest_sha256']:
        raise ValueError('CCRD durable intent candidate manifest bytes differ')
    try:
        parent_value, candidate_value = json.loads(parent), json.loads(candidate)
        lifecycle.references(parent_value, 'current.json')
        lifecycle.references(candidate_value, 'current.json')
    except (ValueError, TypeError, KeyError) as error:
        raise ValueError('invalid CCRD durable intent manifest') from error
    if version == 2 and (any(type(manifest.get('format')) is not int or manifest['format'] != 2
                             for manifest in (parent_value, candidate_value))
                         or parent_value['generation'] == candidate_value.get('generation')):
        raise ValueError('CCRD raw intent requires distinct four-source manifests')
    if (candidate_value.get('generation') != record['candidate_generation']
            or lifecycle.canonical(candidate_value) != candidate
            or candidate_value.get('previous_index_manifest_sha256') != record['parent_sha256']):
        raise ValueError('CCRD durable intent candidate does not name the parent')
    return parent_value


def _intent_plan_identity(plan, parent_value, record):
    if (not isinstance(plan, dict) or plan.get('kind') != 'ccrd-space-activation-plan'
            or plan.get('space') != 'vomebook/Search'
            or plan.get('parent_revision') != record['parent_space_revision']
            or plan.get('parent_generation') != parent_value.get('generation')
            or plan.get('parent_pointer_sha256') != record['parent_sha256']):
        raise ValueError('CCRD durable activation plan identity differs')


def _intent_candidate_identity(plan, record):
    if (plan.get('candidate_generation') != record['candidate_generation']
            or plan.get('candidate_manifest_sha256') != record['candidate_manifest_sha256']
            or plan.get('plan_sha256') != record['activation_plan_sha256']):
        raise ValueError('CCRD durable activation plan identity differs')


def _validate_intent_plan(plan, parent_value, record):
    _intent_plan_identity(plan, parent_value, record)
    _intent_candidate_identity(plan, record)
    expected = hashlib.sha256(lifecycle.canonical(
        {k: v for k, v in plan.items() if k != 'plan_sha256'})).hexdigest()
    if expected != plan['plan_sha256']:
        raise ValueError('CCRD durable activation plan hash differs')


def _validate_parent_activation(plan, parent_value, record):
    old_activation = plan.get('parent_activation_hex')
    if (not isinstance(old_activation, str) or len(old_activation) > 2 * activation.MAX_ACTIVATION
            or not re.fullmatch(r'(?:[0-9a-f]{2})+', old_activation)):
        raise ValueError('CCRD durable intent lacks the parent activation')
    try:
        activation_bytes = bytes.fromhex(old_activation)
    except ValueError as error:
        raise ValueError('invalid CCRD parent activation bytes') from error
    activation.decode(activation_bytes, parent_value['generation'], record['parent_sha256'])
    if hashlib.sha256(activation_bytes).hexdigest() != plan.get('parent_activation_sha256'):
        raise ValueError('CCRD durable parent activation bytes differ')


def _intent(raw: bytes, record: dict) -> dict:
    # Index-only journal operations must not silently resume a raw intent.
    value = _decode_intent(raw, record, version=1)
    plan = value['activation_plan']
    if ('pointer_etag' in record or plan.get('version', 1) != 1
            or {'raw_binding', 'parent_raw_activation_hex', 'child_raw_activation_hex'} & plan.keys()):
        raise ValueError('CCRD index-only intent cannot contain raw activation fields')
    return value


def _validated_raw_binding(raw, value, record, binding):
    raw_binding = binding.validate(value[binding.FIELD])
    if (raw_binding['parent_space_revision'] != record['parent_space_revision']
            or lifecycle.digest(raw) != record.get('durable_intent_sha256')):
        raise ValueError('CCRD raw intent differs from the exact journal identity')
    return raw_binding


def _raw_intent_metadata(value, record):
    strong_etag(value['parent_pointer_etag'])
    lifecycle.sha(value['description_sha256'])
    if value['bootstrap_receipt_sha256'] is not None:
        lifecycle.sha(value['bootstrap_receipt_sha256'])
    if record.get('state') in ('pointer-verified', 'complete'):
        if strong_etag(record.get('pointer_etag')) == value['parent_pointer_etag']:
            raise ValueError('CCRD changed pointer did not yield a distinct ETag')


def _raw_plan_maps(plan, raw_binding, binding, recovery):
    if not recovery.space._raw_mode(plan) or plan[binding.FIELD] != raw_binding:
        raise ValueError('CCRD raw intent and Space activation plan binding differ')
    try:
        parent_files, child_files = recovery._parent_map(plan), recovery._candidate_map(plan)
    except (KeyError, TypeError) as error:
        raise ValueError('CCRD raw Space plan file identity is missing') from error
    recovery.expected_raw_changed_paths(parent_files, child_files)
    return parent_files, child_files


def _raw_manifest_files(value, field, files, recovery):
    manifest = json.loads(bytes.fromhex(value[field]))
    path = str(recovery.space.source.CORPUS_PATH)
    old = manifest.get('source_overrides', {}).get(path, {})
    prefix = f"generations/{manifest['generation']}/"
    expected = {item['path'][len(prefix):]: item for item in manifest['metadata'] if item['path'].startswith(prefix)}
    for name, member in [(path, old), *((name, expected.get(name, {})) for name in recovery.metadata.PATHS)]:
        if files[name] != {key: member.get(key) for key in ('bytes', 'sha256')}:
            raise ValueError(f'CCRD raw plan file differs from its index manifest: {name}')


def decode_raw_intent(raw: bytes, record: dict) -> dict:
    """Check v2 intent identity and both activation pairs, not approval or presence."""
    if __package__:
        from . import ccrd_activation_recovery as recovery
        from . import ccrd_raw_binding as binding
    else:
        import ccrd_activation_recovery as recovery
        import ccrd_raw_binding as binding
    value = _decode_intent(raw, record, version=2, extra_fields={binding.FIELD, 'parent_pointer_etag',
                            'description_sha256', 'bootstrap_receipt_sha256'})
    raw_binding = _validated_raw_binding(raw, value, record, binding)
    _raw_intent_metadata(value, record)
    plan = value['activation_plan']
    parent_files, child_files = _raw_plan_maps(plan, raw_binding, binding, recovery)
    for field, files in (('parent_pointer_hex', parent_files), ('candidate_manifest_hex', child_files)):
        _raw_manifest_files(value, field, files, recovery)
    return value


def validate_raw_checkpoint(current: Current, intent: bytes) -> dict:
    """Validate one raw head/record/intent snapshot, not its freshness or evidence."""
    strong_etag(current.etag)
    head, record = _head(current.head_raw), _record(current.record_raw)
    if (head != current.head or record != current.record or lifecycle.digest(current.record_raw) != head['record']
            or head['transaction'] != record['transaction'] or head['sequence'] != record['sequence']):
        raise ValueError('CCRD raw checkpoint head and exact record differ')
    if record['version'] != 3:
        raise ValueError('CCRD raw checkpoint requires a claim-aware record')
    return decode_raw_intent(intent, record)


def validate_raw_successor(checkpoint: Current, prior_intent: bytes, next_record: bytes, next_intent: bytes) -> dict:
    """Check exact checkpoint linkage without writing or authenticating history.

    The caller must authenticate the current head, its history and evidence.
    An index-only terminal is not a raw checkpoint; a separately authenticated
    bootstrap receipt/cutover protocol is required for the first raw link.
    """
    prior = validate_raw_checkpoint(checkpoint, prior_intent)
    terminal = checkpoint.record
    record = _record(next_record)
    if record['version'] != 3:
        raise ValueError('CCRD raw successor requires a claim-aware record')
    _successor(terminal, record, checkpoint.head['record'])
    successor = decode_raw_intent(next_intent, record)
    _raw_successor(terminal, prior, successor)
    return successor


def _raw_successor(terminal: dict, prior: dict, successor: dict) -> None:
    complete = terminal['state'] == 'complete'
    side = 'child' if complete else 'parent'
    revision = terminal['space_revision' if complete else 'rollback_revision']
    snapshot = 'candidate_manifest_hex' if complete else 'parent_pointer_hex'
    etag = terminal['pointer_etag'] if complete else prior['parent_pointer_etag']
    old, new = prior['raw_binding'], successor['raw_binding']
    if (successor['bootstrap_receipt_sha256'] is not None or new['parent_pin'] != old[f'{side}_pin']
            or new['parent_space_revision'] != revision
            or new['parent_raw_activation_sha256'] != old[f'{side}_raw_activation_sha256']
            or successor['parent_pointer_hex'] != prior[snapshot]
            or successor['parent_pointer_etag'] != etag):
        raise ValueError('CCRD raw successor differs from the exact terminal parent')


def raw_side(intent: dict, side: str) -> dict:
    """Expected live evidence for one side of a decoded v2 intent."""
    if __package__:
        from .ccrd_raw_release import CW0
    else:
        from ccrd_raw_release import CW0
    if side not in {'parent', 'child'}:
        raise ValueError('unknown CCRD raw intent side')
    plan = intent['activation_plan']
    raw = bytes.fromhex(plan[f'{side}_raw_activation_hex'])
    index = (bytes.fromhex(plan['parent_activation_hex']) if side == 'parent'
             else lifecycle.canonical(plan['activation']))
    return {'generation': plan['parent_generation' if side == 'parent' else 'candidate_generation'],
            'raw_activation_sha256': intent['raw_binding'][f'{side}_raw_activation_sha256'],
            'base_metadata_sha256': json.loads(raw)['base_metadata']['sha256'],
            'index_manifest_sha256': json.loads(index)['sha256'], 'index_activation_sha256': lifecycle.digest(index),
            'cw0': plan['parent_files'][CW0] if side == 'parent' else plan['new_text']}


def _invalid_raw_activation(activated, expected, revision):
    return (not isinstance(activated, dict) or activated.get('kind') != 'ccrd-space-activation-observation'
            or activated.get('revision') != revision or activated.get('runtime_observed_twice') is not True
            or activated.get('manifest_sha256') != expected['index_manifest_sha256']
            or activated.get('activation_sha256') != expected['index_activation_sha256']
            or activated.get('generation') != expected['generation'])


def _invalid_raw_consumer_header(consumed):
    return (not isinstance(consumed, dict) or consumed.get('kind') != 'ccrd-raw-consumer-observation'
            or consumed.get('source') != 'space-activation' or consumed.get('status_observed_twice') is not True
            or consumed.get('cw0_bytes_verified') is not True)


def _invalid_raw_consumer_sources(consumed):
    return (consumed.get('ocr_aliases') != [] or 'ocr_generation' not in consumed
            or consumed['ocr_generation'] is not None
            or consumed.get('loaded_sources') != ['CCRD', 'CW', 'PLA', 'RMRB']
            or consumed.get('base_sources') != consumed['loaded_sources'])


def _invalid_raw_consumer_identity(consumed, expected):
    return (not isinstance(consumed.get('cw0'), dict) or type(consumed['cw0'].get('bytes')) is not int
            or any(consumed.get(key) != item for key, item in expected.items()
                   if key != 'index_activation_sha256'))


def verify_raw_evidence(intent: dict, side: str, revision: str, activated: dict, consumed: dict) -> None:
    expected = raw_side(intent, side)
    if _invalid_raw_activation(activated, expected, revision):
        raise ValueError('CCRD raw Space activation evidence differs')
    if _invalid_raw_consumer_header(consumed):
        raise ValueError('CCRD raw consumer evidence differs')
    if (_invalid_raw_consumer_sources(consumed)
            or _invalid_raw_consumer_identity(consumed, expected)):
        raise ValueError('CCRD raw consumer evidence differs')


def _validate_raw_recovery(value, revision, intent, evidence, observed, *, rollback):
    if rollback:
        case = 'restored-child' if value['space_revision'] is not None else 'parent'
        if (not isinstance(observed, dict) or observed.get('kind') != 'ccrd-raw-restore-observation'
                or observed.get('status') != case or observed.get('candidate_revision', False) != value['space_revision']
                or evidence.get('pointer_etag') != intent['parent_pointer_etag']):
            raise ValueError('CCRD raw restore evidence differs from the recorded case')
    elif (not isinstance(observed, dict) or observed.get('version') != 2
          or observed.get('kind') != 'ccrd-space-recovery-observation' or observed.get('status') != 'candidate'):
        raise ValueError('CCRD raw activation lacks exact-child recovery evidence')
    if (observed.get('files_verified') != 7 or observed.get('revision') != revision
            or observed.get('parent_revision') != value['parent_space_revision']
            or observed.get('plan_sha256') != value['activation_plan_sha256']):
        raise ValueError('CCRD raw recovery evidence differs from the exact plan or revision')


def _validate_evidence(raw, value, revision, *, rollback, intent):
    evidence = (_rollback_evidence if rollback else _activation_evidence)(raw, value, revision)
    if intent['version'] != 2:
        return
    verify_raw_evidence(intent, 'parent' if rollback else 'child', revision,
                        evidence.get('activation'), evidence.get('consumer'))
    _validate_raw_recovery(value, revision, intent, evidence, evidence.get('recovery'), rollback=rollback)


def _read_intent(store, value, *, raw=False, mixed=False):
    intent = store.read_intent(_intent_key(value['transaction'], value['durable_intent_sha256']))
    if intent is None or lifecycle.digest(intent) != value['durable_intent_sha256']:
        raise ValueError('CCRD durable transaction intent is missing or altered')
    preview = json.loads(intent) if mixed else None
    if raw or isinstance(preview, dict) and preview.get('version') == 2:
        if value['version'] != 3:
            raise ValueError('CCRD raw journal requires a claim-aware record')
        return decode_raw_intent(intent, value)
    return _intent(intent, value)


def _activation_evidence(raw: bytes, record: dict, revision: str | None) -> dict:
    if not isinstance(raw, bytes) or not 0 < len(raw) <= MAX_BYTES:
        raise ValueError('bounded CCRD activation evidence is required')
    try:
        parsed = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError('invalid CCRD activation evidence JSON') from error
    if (not isinstance(parsed, dict) or lifecycle.canonical(parsed) != raw
            or parsed.get('kind') != 'ccrd-activation-evidence' or parsed.get('revision') != revision):
        raise ValueError('CCRD activation evidence identity differs')
    _activation_identity(parsed, record)
    _activation_proof(parsed)
    return parsed


def _activation_identity(parsed, record):
    if (parsed.get('generation') != record['candidate_generation']
            or parsed.get('manifest_sha256') != record['candidate_manifest_sha256']
            or parsed.get('space_plan_sha256') != record['activation_plan_sha256']):
        raise ValueError('CCRD activation evidence identity differs')


def _activation_proof(parsed):
    if parsed.get('consumer_verified') is not True or parsed.get('activation_verified') is not True:
        raise ValueError('CCRD activation evidence identity differs')


def _rollback_evidence(raw: bytes, record: dict, revision: str | None) -> dict:
    if not isinstance(raw, bytes) or not 0 < len(raw) <= MAX_BYTES:
        raise ValueError('bounded CCRD rollback evidence is required')
    try:
        value = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError('invalid CCRD rollback evidence JSON') from error
    if (not isinstance(value, dict) or lifecycle.canonical(value) != raw
            or value.get('kind') != 'ccrd-rollback-evidence' or value.get('revision') != revision):
        raise ValueError('CCRD rollback evidence identity differs')
    _validate_rollback_identity(value, record)
    _validate_rollback_proof(value)
    return value


def _validate_rollback_identity(value, record):
    if (value.get('parent_sha256') != record['parent_sha256']
            or value.get('candidate_generation') != record['candidate_generation']
            or value.get('space_plan_sha256') != record['activation_plan_sha256']):
        raise ValueError('CCRD rollback evidence identity differs')


def _validate_rollback_proof(value):
    if (value.get('consumer_parent_verified') is not True
            or value.get('activation_parent_verified') is not True
            or value.get('pointer_parent_verified') is not True):
        raise ValueError('CCRD rollback evidence identity differs')


def _read_current_record(store, head):
    raw = store.read_record(_record_key(head['transaction'], head['record']))
    if raw is None or hashlib.sha256(raw).hexdigest() != head['record']:
        raise ValueError('CCRD transaction head record is missing or altered')
    value = _record(raw)
    if value['transaction'] != head['transaction'] or value['sequence'] != head['sequence']:
        raise ValueError('CCRD transaction head and record differ')
    return value, raw


def _read_current_intent(store, value, *, raw_mode=False):
    return _read_intent(store, value, raw=raw_mode)


def _read_activation_evidence(store, value, *, intent, history=False):
    digest = value['evidence_sha256']
    if digest is None:
        return
    raw = store.read_evidence(_evidence_key(value['transaction'], digest))
    label = 'history' if history else 'transaction'
    if raw is None or lifecycle.digest(raw) != digest:
        raise ValueError(f'CCRD {label} evidence is missing or altered')
    _validate_evidence(raw, value, value['space_revision'], rollback=False, intent=intent)


def _read_rollback_evidence(store, value, *, intent):
    digest = value['rollback_evidence_sha256']
    if digest is None:
        return
    raw = store.read_evidence(_evidence_key(value['transaction'], digest))
    if raw is None or lifecycle.digest(raw) != digest:
        raise ValueError('CCRD rollback evidence is missing or altered')
    _validate_evidence(raw, value, value['rollback_revision'], rollback=True, intent=intent)


def _read_predecessor(store, head, value, *, raw_mode, intent):
    if value['prior'] is not None:
        prior_raw = store.read_record(_record_key(head['transaction'], value['prior']))
        if prior_raw is None or hashlib.sha256(prior_raw).hexdigest() != value['prior']:
            raise ValueError('CCRD prior transaction record is missing or altered')
        prior = _record(prior_raw)
        _advance(prior, value, value['prior'])
        if raw_mode:
            _raw_advance(prior, value)
    elif value.get('previous_transaction') is not None:
        previous = value['previous_transaction']
        prior_raw = store.read_record(_record_key(previous['transaction'], previous['record']))
        if prior_raw is None or hashlib.sha256(prior_raw).hexdigest() != previous['record']:
            raise ValueError('CCRD previous transaction record is missing or altered')
        prior = _record(prior_raw)
        _successor(prior, value, previous['record'])
        if raw_mode:
            _raw_link(prior, _read_intent(store, prior, mixed=True), intent)
    elif raw_mode:
        _raw_link(None, None, intent)


def _raw_link(previous, prior, current):
    if prior is not None and prior['version'] == 2:
        _raw_successor(previous, prior, current)
    elif current['bootstrap_receipt_sha256'] is None:
        raise ValueError('CCRD first raw journal link lacks an approved bootstrap receipt digest')


def _raw_advance(previous, value):
    before, after = previous['state'], value['state']
    if ((after == 'space-verified' and before != 'space-claimed')
            or (after == 'pointer-verified' and before != 'pointer-claimed')
            or (after == 'rollback-intent' and before not in {'space-intent', 'space-verified', 'pointer-intent'})
            or (after == 'rollback-claimed' and not previous['space_revision'])
            or (after == 'rolled-back' and (before == 'rollback-claimed') != bool(previous['space_revision']))):
        raise ValueError('CCRD raw transition requires an exact claim or an unattempted pointer/Space write')
    if after == 'space-verified' and value['space_revision'] == previous['parent_space_revision']:
        raise ValueError('CCRD raw Space revision did not advance')
    if after == 'rolled-back':
        revision = value['rollback_revision']
        parent, child = previous['parent_space_revision'], previous['space_revision']
        if (child is None and revision != parent) or (child is not None and revision in {parent, child}):
            raise ValueError('CCRD raw rollback revision differs from the exact restore case')


def _load(store, *, raw_mode):
    raw, etag = store.read_head()
    if raw is None:
        if etag is not None: raise ValueError('missing CCRD head has an ETag')
        return None
    strong_etag(etag)
    head = _head(raw)
    value, record_raw = _read_current_record(store, head)
    intent = _read_current_intent(store, value, raw_mode=raw_mode)
    _audit_payloads(store, value, intent)
    _read_predecessor(store, head, value, raw_mode=raw_mode, intent=intent)
    return Current(head, raw, etag, value, record_raw)


def load(store: Store) -> Current | None:
    """Read the index-only journal; never resume a raw transaction here."""
    return _load(store, raw_mode=False)


def load_raw(store: Store) -> Current | None:
    """Read a v2 raw transaction. Fully audit its history before relying on it."""
    return _load(store, raw_mode=True)


def _audit_payloads(store, value, intent, *, history=False):
    _read_activation_evidence(store, value, intent=intent, history=history)
    _read_rollback_evidence(store, value, intent=intent)


def _history_reference(value):
    return value.get('previous_transaction') if value['prior'] is None else None


def _is_history_root(value, reference):
    if value['prior'] is not None or reference is not None:
        return False
    if value['sequence'] != 0 or value['state'] != 'prepared':
        raise ValueError('CCRD transaction does not have an exact prepared root')
    return True


def _history_predecessor(store, value, reference, visited):
    owner = reference['transaction'] if reference else value['transaction']
    digest = reference['record'] if reference else value['prior']
    key = _record_key(owner, digest)
    if key in visited:
        raise ValueError('CCRD transaction history has a cycle')
    visited.add(key)
    prior_raw = store.read_record(key)
    if prior_raw is None or hashlib.sha256(prior_raw).hexdigest() != digest:
        raise ValueError('CCRD transaction history is missing or altered')
    prior = _record(prior_raw)
    if reference:
        _successor(prior, value, digest)
    else:
        _advance(prior, value, digest)
    return prior, owner


def _history_handover(store, prior, value, reference, owner, transactions, intent):
    if reference:
        if owner in transactions:
            raise ValueError('CCRD transaction ID is reused in journal history')
        transactions.add(owner)
        prior_intent = _read_intent(store, prior, mixed=intent['version'] == 2)
        if intent['version'] == 2:
            _raw_link(prior, prior_intent, intent)
        return prior_intent
    if intent['version'] == 2:
        _raw_advance(prior, value)
    return intent


def audit(store: Store, current: Current, *, max_records: int = MAX_HISTORY_RECORDS) -> int:
    """Verify every linked index-only record, intent and evidence within a hard bound."""
    return _audit(store, current, raw_mode=False, max_records=max_records)


def audit_raw(store: Store, current: Current, *, max_records: int = MAX_HISTORY_RECORDS) -> int:
    """Audit raw history, including its exact handover from any legacy journal."""
    return _audit(store, current, raw_mode=True, max_records=max_records)


def _audit(store, current, *, raw_mode, max_records):
    if type(max_records) is not int or not 1 <= max_records <= MAX_HISTORY_RECORDS:
        raise ValueError('invalid CCRD transaction history limit')
    value, count, visited = current.record, 0, set()
    transactions = {value['transaction']}
    intent = _read_intent(store, value, raw=raw_mode)
    while True:
        count += 1
        if count > max_records:
            raise ValueError('CCRD transaction history exceeds audit limit')
        _audit_payloads(store, value, intent, history=True)
        reference = _history_reference(value)
        if _is_history_root(value, reference):
            if intent['version'] == 2:
                _raw_link(None, None, intent)
            return count
        prior, owner = _history_predecessor(store, value, reference, visited)
        intent = _history_handover(store, prior, value, reference, owner, transactions, intent)
        value = prior


def _commit(store: Store, value: dict, previous: Current | None, *, raw_mode=False, before_write=None) -> Current:
    raw = lifecycle.canonical(value); _record(raw)
    if previous is None:
        if value['sequence'] != 0 or value['state'] != 'prepared':
            raise ValueError('first CCRD transaction record must be prepared')
    elif value['transaction'] != previous.record['transaction']:
        _successor(previous.record, value, previous.head['record'])
    else:
        _advance(previous.record, value, previous.head['record'])
        if raw_mode:
            _raw_advance(previous.record, value)
    digest = lifecycle.digest(raw); key = _record_key(value['transaction'], digest)
    _put_immutable(store.read_record, store.put_record, key, raw, before_write=before_write)
    head = lifecycle.canonical({'version': 1, 'kind': 'ccrd-cw0-transaction-head',
                                'transaction': value['transaction'], 'sequence': value['sequence'], 'record': digest})
    expected_etag = previous.etag if previous else None
    if before_write is not None:
        before_write()
    if raw_mode:
        _raw_put(store.put_head, store.read_head, head, expected_etag)
        actual = load_raw(store)
    else:
        try:
            store.put_head(head, expected_etag)
        except Exception:
            actual = load(store)
            if actual is not None and actual.head_raw == head:
                return actual
            raise
        actual = load(store)
    if actual is None or actual.head_raw != head:
        raise RuntimeError('CCRD transaction head readback differs')
    if raw_mode and actual.etag == expected_etag:
        raise RuntimeError('CCRD raw transaction head ETag did not change after PUT')
    return actual


def begin(store: Store, *, parent_sha256: str, candidate_generation: str, candidate_manifest_sha256: str,
          activation_plan_sha256: str, parent_space_revision: str, durable_intent: bytes,
          transaction: str | None = None) -> Current:
    """Start only the first transaction; later transactions require a live parent read."""
    if load(store) is not None:
        raise ValueError('a CCRD transaction head already exists; inspect it before starting')
    return _begin(store, parent_sha256=parent_sha256, candidate_generation=candidate_generation,
                  candidate_manifest_sha256=candidate_manifest_sha256, activation_plan_sha256=activation_plan_sha256,
                  parent_space_revision=parent_space_revision, durable_intent=durable_intent,
                  transaction=transaction, previous=None)


def begin_next(store: Store, current: Current, *, pointer_store, parent_sha256: str, candidate_generation: str,
               candidate_manifest_sha256: str, activation_plan_sha256: str, parent_space_revision: str,
               durable_intent: bytes, transaction: str | None = None) -> Current:
    """Start a successor from a fully audited terminal journal and exact live parent.

    Pointer reads and the journal CAS are separate objects, not a global lock;
    actual external writers must still be coordinated independently.
    """
    _match(candidate_manifest_sha256, SHA, 'candidate manifest digest')
    if parent_sha256 == candidate_manifest_sha256:
        raise ValueError('CCRD successor candidate must differ from parent')
    active = load(store)
    if active is None or active.head_raw != current.head_raw or active.etag != current.etag:
        raise ValueError('CCRD transaction head changed before successor')
    if current.record['state'] not in {'complete', 'rolled-back'}:
        raise ValueError('CCRD transaction is not terminal')
    audit(store, current)
    prior_intent = _intent(store.read_intent(_intent_key(current.record['transaction'],
                                                         current.record['durable_intent_sha256'])), current.record)
    expected = bytes.fromhex(prior_intent['candidate_manifest_hex'] if current.record['state'] == 'complete'
                             else prior_intent['parent_pointer_hex'])
    actual, etag = pointer_store.read_for_update()
    strong_etag(etag)
    if actual != expected or hashlib.sha256(actual).hexdigest() != parent_sha256:
        raise ValueError('CCRD live pointer is not the exact preceding terminal parent')
    result = _begin(store, parent_sha256=parent_sha256, candidate_generation=candidate_generation,
                    candidate_manifest_sha256=candidate_manifest_sha256, activation_plan_sha256=activation_plan_sha256,
                    parent_space_revision=parent_space_revision, durable_intent=durable_intent,
                    transaction=transaction, previous=current)
    later, later_etag = pointer_store.read_for_update()
    if later != actual or strong_etag(later_etag) != etag:
        raise ValueError('CCRD pointer changed while starting successor; halt and inspect')
    return result


def _history_transactions(store: Store, current: Current) -> set[str]:
    """Collect transaction identities only after the entire history was audited."""
    result, value, count = set(), current.record, 0
    while True:
        count += 1
        if count > MAX_HISTORY_RECORDS:
            raise ValueError('CCRD transaction history exceeds audit limit')
        result.add(value['transaction'])
        link = value.get('previous_transaction') if value['prior'] is None else None
        if value['prior'] is None and link is None:
            return result
        owner = link['transaction'] if link else value['transaction']
        digest = link['record'] if link else value['prior']
        raw = store.read_record(_record_key(owner, digest))
        if raw is None or hashlib.sha256(raw).hexdigest() != digest:
            raise ValueError('CCRD transaction history is missing or altered')
        prior = _record(raw)
        if link:
            _successor(prior, value, digest)
        else:
            _advance(prior, value, digest)
        value = prior


def _prepared(durable_intent: bytes, *, transaction, previous, **identity) -> dict:
    value = {'version': 3, 'kind': 'ccrd-cw0-transaction-record', 'transaction': transaction, 'write_claim': None,
             'previous_transaction': ({'transaction': previous.record['transaction'], 'record': previous.head['record'],
                                       'sequence': previous.record['sequence']} if previous else None),
             'sequence': 0, 'prior': None, 'state': 'prepared', **identity,
             'durable_intent_sha256': lifecycle.digest(durable_intent), 'space_revision': None, 'evidence_sha256': None,
             'rollback_revision': None, 'rollback_evidence_sha256': None}
    _record(lifecycle.canonical(value))
    if previous is not None:
        _successor(previous.record, value, previous.head['record'])
    return value


def _raw_put(put, inspect_exact, /, *args):
    try:
        if put(*args) is not None:
            raise RuntimeError('CCRD raw journal PUT acknowledgement is unconfirmed')
    except Exception:
        # One exact-key or head observation, never a history walk, replay or
        # continuation. Preserve the dispatch error even if the read fails.
        try:
            inspect_exact()
        except Exception:
            pass
        raise


def _put_immutable(read, put, key, raw, *, before_write=None):
    old = read(key)
    if old is None:
        if before_write is not None:
            before_write()
            _raw_put(put, lambda: read(key), key, raw)
            old = read(key)
        else:
            try:
                put(key, raw)
            except Exception:
                observed = read(key)
                if observed != raw:
                    raise
                old = observed
            else:
                old = read(key)
    if old != raw:
        raise ValueError('CCRD immutable journal bytes conflict')


def _begin(store: Store, *, parent_sha256: str, candidate_generation: str, candidate_manifest_sha256: str,
           activation_plan_sha256: str, parent_space_revision: str, durable_intent: bytes,
           transaction: str | None, previous: Current | None) -> Current:
    transaction = transaction or uuid.uuid4().hex
    _match(transaction, ID, 'transaction ID')
    if previous is not None and transaction in _history_transactions(store, previous):
        raise ValueError('CCRD successor transaction ID must differ from all prior IDs')
    value = _prepared(durable_intent, transaction=transaction, previous=previous, parent_sha256=parent_sha256,
                      candidate_generation=candidate_generation, candidate_manifest_sha256=candidate_manifest_sha256,
                      activation_plan_sha256=activation_plan_sha256, parent_space_revision=parent_space_revision)
    _intent(durable_intent, value)
    key = _intent_key(transaction, value['durable_intent_sha256'])
    _put_immutable(store.read_intent, store.put_intent, key, durable_intent)
    return _commit(store, value, previous)


def raw_draft(intent: bytes, *, transaction: str, previous: Current | None) -> bytes:
    """Materialize the exact proposed prepared record for independent review."""
    if type(intent) is not bytes or not 0 < len(intent) <= MAX_BYTES:
        raise ValueError('bounded CCRD raw intent is required')
    plan = json.loads(intent)['activation_plan']
    value = _prepared(intent, transaction=transaction, previous=previous,
                      parent_sha256=plan['parent_pointer_sha256'], candidate_generation=plan['candidate_generation'],
                      candidate_manifest_sha256=plan['candidate_manifest_sha256'],
                      activation_plan_sha256=plan['plan_sha256'], parent_space_revision=plan['parent_revision'])
    decode_raw_intent(intent, value)
    return lifecycle.canonical(value)


def begin_raw(store: Store, *, previous: Current | None, proposed_record: bytes, intent: bytes, before_write) -> Current:
    """Internal raw journal primitive; the fresh guard must prove lineage and coordination.

    The orchestrator authenticates the actual terminal/absence, approvals and
    live parent/closure. A lost journal-write response is reconciled read-only;
    do not continue mutating from that call, even on exact readback.
    """
    proposed = _record(proposed_record)
    if raw_draft(intent, transaction=proposed['transaction'], previous=previous) != proposed_record:
        raise ValueError('CCRD raw draft is not the exact prepared record')
    intent_value = decode_raw_intent(intent, proposed)
    first = intent_value['bootstrap_receipt_sha256'] is not None
    load_parent, audit_parent = (load, audit) if first else (load_raw, audit_raw)
    if load_parent(store) != previous:
        raise ValueError('CCRD exact previous journal changed before raw begin')
    if previous is not None:
        audit_parent(store, previous)
        if proposed['transaction'] in _history_transactions(store, previous):
            raise ValueError('CCRD raw transaction ID already appears in journal history')
    if not first:
        if previous is None:
            raise ValueError('CCRD raw successor requires an exact terminal journal')
        _raw_successor(previous.record, _read_intent(store, previous.record, raw=True), intent_value)
    before = _write_guard(store, previous, before_write)
    key = _intent_key(proposed['transaction'], proposed['durable_intent_sha256'])
    _put_immutable(store.read_intent, store.put_intent, key, intent, before_write=before)
    return _commit(store, proposed, previous, raw_mode=True, before_write=before)


def _store_evidence(store: Store, transaction: str, evidence: bytes, *, before_write=None) -> str:
    digest = lifecycle.digest(evidence); key = _evidence_key(transaction, digest)
    _put_immutable(store.read_evidence, store.put_evidence, key, evidence, before_write=before_write)
    return digest


def _write_guard(store, current, guard):
    if not callable(guard):
        raise ValueError('CCRD raw journal write requires a fresh coordination and live-state guard')
    expected = (current.head_raw, current.etag) if current is not None else (None, None)

    def check():
        if guard() is False:
            raise ValueError('CCRD fresh coordination or live-state guard refused journal write')
        if store.read_head() != expected:
            raise ValueError('CCRD exact journal head/ETag changed before raw write')
    return check


def claim_write(store: Store, current: Current, *, operation: str) -> Current:
    """Consume one exact mutation opportunity with a unique journal CAS.

    A successful claim does not prove any remote request was sent. If the
    process dies or its response is uncertain, independently reconcile instead
    of claiming again. Unknown external writers and in-flight requests are not
    fenced by this single-object CAS.
    """
    return _claim_write(store, current, operation=operation, raw_mode=False, before_write=None)


def claim_raw_write(store: Store, current: Current, *, operation: str, before_write) -> Current:
    """Consume a raw mutation opportunity; restart from a claimed state is observation-only."""
    return _claim_write(store, current, operation=operation, raw_mode=True,
                        before_write=_write_guard(store, current, before_write))


def _active(store, current, *, raw_mode):
    active = (load_raw if raw_mode else load)(store)
    if active is None or active != current:
        raise ValueError('CCRD transaction head changed (exact record or ETag differs)')
    (audit_raw if raw_mode else audit)(store, active)
    return active


def _claim_write(store, current, *, operation, raw_mode, before_write):
    states = {'space': ('space-intent', 'space-claimed'), 'pointer': ('pointer-intent', 'pointer-claimed'),
              'rollback': ('rollback-intent', 'rollback-claimed')}
    if operation not in states or current.record['version'] != 3:
        raise ValueError('CCRD write claim is unavailable for this operation or legacy journal')
    before, after = states[operation]
    if current.record['state'] != before:
        raise ValueError('CCRD write opportunity is unavailable or already claimed')
    _active(store, current, raw_mode=raw_mode)
    value = {**current.record, 'sequence': current.record['sequence'] + 1,
             'prior': current.head['record'], 'state': after,
             'write_claim': {'operation': operation, 'id': uuid.uuid4().hex}}
    return _commit(store, value, current, raw_mode=raw_mode, before_write=before_write)


def check_write_claim(store: Store, current: Current, *, operation: str) -> None:
    """Recheck the caller's exact legacy claim immediately before a remote mutation."""
    _check_write_claim(store, current, operation, raw_mode=False)


def check_raw_write_claim(store: Store, current: Current, *, operation: str) -> None:
    """For the original claim call only. Not permission to dispatch after restart."""
    _check_write_claim(store, current, operation, raw_mode=True)


def _check_write_claim(store, current, operation, *, raw_mode):
    claim = current.record.get('write_claim')
    if not isinstance(claim, dict) or claim.get('operation') != operation:
        raise ValueError('CCRD mutation is not claimed by this operation')
    _active(store, current, raw_mode=raw_mode)


def advance(store: Store, current: Current, state: str, *, space_revision: str | None = None,
            evidence: bytes | None = None) -> Current:
    """Internal state primitive; callers must independently verify observations.

    This function is not a public activation/rollback command. The orchestration
    layer is responsible for fresh remote evidence before invoking it.
    """
    return _advance_with_evidence(store, current, state, space_revision, evidence, raw_mode=False, before_write=None)


def advance_raw(store: Store, current: Current, state: str, *, before_write, space_revision: str | None = None,
                evidence: bytes | None = None, pointer_etag: str | None = None) -> Current:
    """Internal raw state primitive; caller must verify live evidence before each write."""
    return _advance_with_evidence(store, current, state, space_revision, evidence, raw_mode=True,
                                  before_write=_write_guard(store, current, before_write), pointer_etag=pointer_etag)


def _advance_with_evidence(store, current, state, revision, evidence, *, raw_mode, before_write, pointer_etag=None):
    active = _active(store, current, raw_mode=raw_mode)
    if state in {'space-claimed', 'pointer-claimed', 'rollback-claimed'}:
        raise ValueError('CCRD claimed states require claim_write')
    value = {**active.record, 'sequence': active.record['sequence'] + 1,
             'prior': active.head['record'], 'state': state}
    if active.record['version'] == 3:
        value['write_claim'] = None
    if raw_mode and state == 'pointer-verified':
        value['pointer_etag'] = strong_etag(pointer_etag)
        _read_intent(store, value, raw=True)  # Reject an unchanged ETag before writing.
    elif pointer_etag is not None:
        raise ValueError('CCRD pointer ETag appears outside pointer verification')
    if state in {'space-verified', 'rolled-back'}:
        rollback = state == 'rolled-back'
        intent = _read_intent(store, active.record, raw=raw_mode)
        _validate_evidence(evidence, active.record, revision, rollback=rollback, intent=intent)
        value.update({('rollback_revision' if rollback else 'space_revision'): revision,
                      ('rollback_evidence_sha256' if rollback else 'evidence_sha256'): lifecycle.digest(evidence)})
        _record(lifecycle.canonical(value))
        _advance(active.record, value, active.head['record'])
        if raw_mode:
            _raw_advance(active.record, value)
        _store_evidence(store, value['transaction'], evidence, before_write=before_write)
    elif revision is not None or evidence is not None:
        raise ValueError('CCRD evidence can only be recorded after its corresponding intent')
    return _commit(store, value, active, raw_mode=raw_mode, before_write=before_write)
