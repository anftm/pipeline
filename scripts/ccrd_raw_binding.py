"""Offline binding for a raw-backed CW:0 successor, not for initial bootstrap.

The bundle is a claim, not an approval or a source of live bytes. The caller
must independently authenticate the exact binding and description digests,
the reviewed raw base (including its CW:0 identity), and the observed Space
revision and object reads. Nothing here establishes freshness, writer/GC
isolation, or authorizes an activation, rollback, or journal write.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import re

try:
    from . import ccrd_lifecycle as lifecycle
    from . import ccrd_raw_release as release
    from . import ccrd_raw_staging_pin as pin
except ImportError:
    import ccrd_lifecycle as lifecycle
    import ccrd_raw_release as release
    import ccrd_raw_staging_pin as pin


FIELD = 'raw_binding'
KIND = 'ccrd-raw-publication-binding'
MAX_BINDING = 2048
_SPACE_REVISION = re.compile(r'[0-9a-f]{40}\Z')
_FIELDS = {'version', 'kind', 'parent_space_revision', 'parent_pin', 'child_pin',
           'parent_raw_activation_sha256', 'child_raw_activation_sha256'}


def _pin_ref(ref):
    if type(ref) is not dict or set(ref) != {'path', 'bytes', 'sha256'}:
        raise ValueError('invalid CCRD immutable pin reference fields')
    sha = pin._sha(ref['sha256'])
    if (type(ref['bytes']) is not int or not 0 < ref['bytes'] <= pin.MAX_PIN
            or type(ref['path']) is not str or ref['path'] != f'{pin.PIN_PREFIX}{sha}.json'):
        raise ValueError('invalid CCRD immutable pin reference size or path')


def validate(value: dict) -> dict:
    """Check only the schema of a binding embedded in an already parsed object."""
    if (type(value) is not dict or set(value) != _FIELDS or type(value['version']) is not int
            or value['version'] != 1 or value['kind'] != KIND):
        raise ValueError('invalid CCRD raw binding schema')
    rev = value['parent_space_revision']
    if type(rev) is not str or not _SPACE_REVISION.fullmatch(rev):
        raise ValueError('invalid CCRD parent Space revision')
    _pin_ref(value['parent_pin'])
    _pin_ref(value['child_pin'])
    parent = pin._sha(value['parent_raw_activation_sha256'])
    child = pin._sha(value['child_raw_activation_sha256'])
    if parent == child or value['parent_pin']['path'] == value['child_pin']['path']:
        raise ValueError('CCRD raw binding requires a distinct successor')
    return value


def decode(raw: bytes) -> dict:
    """Decode exact canonical bundle bytes. This does not verify any approval."""
    return validate(pin._json(raw, MAX_BINDING, 'raw binding', canonical=True))


@dataclass(frozen=True)
class Observation:
    """Independent snapshots, never populated from the bundle or the pin JSON.

    The parent activations are from the pinned Space revision. The child
    activations are the exact bytes to publish (or to verify after publication).
    Both index manifests and pins are exact readbacks at their bound immutable
    keys. The caller separately checks the phase-appropriate mutable pointer.
    ``index_members`` maps every direct parent/child index member key
    (databases, metadata, yearly archives) to {bytes, sha256} measured by
    reading the object. Large members need not be materialized in memory.
    """

    parent_space_revision: str
    parent_pin: bytes
    child_pin: bytes
    parent_raw_activation: bytes
    child_raw_activation: bytes
    parent_index_activation: bytes
    child_index_activation: bytes
    parent_index_manifest: bytes
    child_index_manifest: bytes
    base_archive: bytes
    base_manifest: bytes
    base_metadata: bytes
    index_members: dict[str, dict]
    parent_overlay: bytes | None = None
    child_overlay: bytes | None = None


def _check_bytes(raw, size, sha, label):
    if type(raw) is not bytes or not 0 < len(raw) <= size or lifecycle.digest(raw) != sha:
        raise ValueError(f'CCRD {label} bytes differ from the approved identity')


def _check_index_members(observed):
    refs = pin._union([
        *lifecycle.references(json.loads(observed.parent_index_manifest), 'current.json'),
        *lifecycle.references(json.loads(observed.child_index_manifest), 'current.json'),
    ])
    members = observed.index_members
    if type(members) is not dict or members.keys() != {ref['path'] for ref in refs}:
        raise ValueError('CCRD live index member inventory differs from the exact manifests')
    for ref in refs:
        item = members[ref['path']]
        if (type(item) is not dict or set(item) != {'bytes', 'sha256'} or type(item['bytes']) is not int
                or type(item['sha256']) is not str or item['bytes'] != ref['bytes'] or item['sha256'] != ref['sha256']):
            raise ValueError('CCRD live index member differs: ' + ref['path'])


def verify(raw: bytes, *, approved_binding_sha256: str, approved_description: bytes,
           approved_description_sha256: str, trusted_base_manifest_sha256: str,
           base_cw0: dict, observed: Observation) -> tuple[release.VerifiedRelease, release.VerifiedRelease]:
    """Reproduce the approved successor from independent inputs, without I/O.

    The binding approval covers *both exact pin refs*, both raw activations,
    and the exact parent Space SHA. Obtain the parent ref from an authenticated
    bootstrap receipt or the exact active journal checkpoint, never by finding
    a pin for the generation. ``base_cw0`` comes from the reviewed base manifest.
    """
    _check_bytes(raw, MAX_BINDING, pin._sha(approved_binding_sha256), 'raw binding')
    value = decode(raw)
    if type(observed.parent_space_revision) is not str or observed.parent_space_revision != value['parent_space_revision']:
        raise ValueError('CCRD live parent Space revision differs from the approved binding')
    for side, pin_raw, activation_raw in (('parent', observed.parent_pin, observed.parent_raw_activation),
                                         ('child', observed.child_pin, observed.child_raw_activation)):
        ref = value[f'{side}_pin']
        _check_bytes(pin_raw, ref['bytes'], ref['sha256'], side + ' pin')
        if len(pin_raw) != ref['bytes']:
            raise ValueError(f'CCRD {side} pin byte count differs')
        _check_bytes(activation_raw, release.MAX_ACTIVATION, value[f'{side}_raw_activation_sha256'],
                     side + ' raw activation')
    _check_bytes(approved_description, release.MAX_DESCRIPTION, pin._sha(approved_description_sha256),
                 'candidate description')
    pin._identity(base_cw0, 'trusted base CW:0', release.MAX_FILE)
    pin._sha(trusted_base_manifest_sha256)

    parent_raw_sha = value['parent_raw_activation_sha256']
    child_raw_sha = value['child_raw_activation_sha256']
    parent_key, child_key = value['parent_pin']['path'], value['child_pin']['path']
    parent_index = release.decode_release(observed.parent_raw_activation)['index_activation']
    # Both pins contain canonical index activation objects. Authenticate this
    # bootstrap approval from the already independently approved parent raw bytes.
    parent_index_bytes = lifecycle.canonical(parent_index)
    if observed.parent_index_activation != parent_index_bytes:
        raise ValueError('CCRD exact parent index activation bytes differ')
    envelope = pin._json(observed.parent_pin, pin.MAX_PIN, 'parent pin', canonical=True)
    if envelope.get('kind') == pin.BOOTSTRAP_KIND:
        parent = pin.decode_bootstrap(
            observed.parent_pin, path=parent_key, trusted_index_activation_sha256=lifecycle.digest(parent_index_bytes),
            trusted_index_manifest_sha256=parent_index['sha256'], approved_bootstrap_activation_sha256=parent_raw_sha,
            trusted_base_manifest_sha256=trusted_base_manifest_sha256, base_cw0=base_cw0)
        parent_activation = parent['bootstrap_raw_activation']
        if lifecycle.canonical(parent['incumbent_index_manifest']) != observed.parent_index_manifest:
            raise ValueError('CCRD bootstrap pin differs from the exact parent manifest')
    else:
        parent = pin.decode(observed.parent_pin, path=parent_key, approved_child_activation_sha256=parent_raw_sha)
        parent_activation = parent['candidate_raw_activation']
    child = pin.decode(observed.child_pin, path=child_key, approved_child_activation_sha256=child_raw_sha)

    if (lifecycle.canonical(parent_activation) != observed.parent_raw_activation
            or lifecycle.canonical(child['parent_raw_activation']) != observed.parent_raw_activation
            or lifecycle.canonical(child['candidate_raw_activation']) != observed.child_raw_activation
            or bytes.fromhex(child['parent_pointer_hex']) != observed.parent_index_manifest):
        raise ValueError('CCRD pins do not link the exact live parent and approved child')
    if child['description_hex'] != approved_description.hex():
        raise ValueError('CCRD child pin lacks the exact approved description bytes')
    if any(entry['base_cw0'] != base_cw0 or raw_activation['manifest']['sha256'] != trusted_base_manifest_sha256
           for entry, raw_activation in ((parent, parent_activation), (child, child['candidate_raw_activation']))):
        raise ValueError('CCRD pin does not bind the reviewed raw base')
    if observed.child_index_activation != lifecycle.canonical(child['candidate_raw_activation']['index_activation']):
        raise ValueError('CCRD exact child index activation bytes differ')

    result = release.verify_successor(
        parent_release=observed.parent_raw_activation, child_release=observed.child_raw_activation,
        parent_index_activation=observed.parent_index_activation, child_index_activation=observed.child_index_activation,
        parent_index_manifest=observed.parent_index_manifest, child_index_manifest=observed.child_index_manifest,
        archive=observed.base_archive, manifest=observed.base_manifest, base_metadata=observed.base_metadata,
        parent_overlay=observed.parent_overlay, child_overlay=observed.child_overlay,
        trusted_manifest_sha256=trusted_base_manifest_sha256, approved_description=approved_description,
        approved_description_sha256=approved_description_sha256, approved_child_release_sha256=child_raw_sha)
    # verify_successor validates the base archive, but if both releases carry
    # overlays it does not expose or compare the underlying base CW:0 identity.
    if (observed.parent_overlay is not None and observed.child_overlay is not None
            and release._manifest(observed.base_manifest)[1] != base_cw0):
        raise ValueError('CCRD approved base CW:0 differs from the verified manifest')
    _check_index_members(observed)
    return result
