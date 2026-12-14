"""Read-only parent proof for a raw CW:0 stage, not a staging or write permit.

The trusted integrator supplies approvals and authoritative read callbacks
separately from the candidate. Digests computed from the candidate, a journal
object supplied with it, or a matching index generation are not approvals.
Repeated reads are not a cross-object snapshot, an ABA fence, or a consumer
readiness check. The integrator must separately coordinate writers and GC and
reconcile in-flight or unknown dispatches; a terminal record cannot do that.
"""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
import json

try:
    from . import ccrd_activation_inspection as activation
    from . import ccrd_lifecycle as lifecycle
    from . import ccrd_raw_binding as binding
    from . import ccrd_raw_bootstrap as bootstrap
    from . import ccrd_raw_release as release
    from . import ccrd_raw_staging_pin as pin
    from . import ccrd_transaction as journal
    from .reader_page_cas import strong_etag
except ImportError:
    import ccrd_activation_inspection as activation
    import ccrd_lifecycle as lifecycle
    import ccrd_raw_binding as binding
    import ccrd_raw_bootstrap as bootstrap
    import ccrd_raw_release as release
    import ccrd_raw_staging_pin as pin
    import ccrd_transaction as journal
    from reader_page_cas import strong_etag


@dataclass(frozen=True)
class Stage:
    """Exact binding inputs, including independent approvals and base identity.

    ``observed`` is populated from independently measured reads (and exact
    candidate artifacts where the binding verifier permits), not from its
    declared hashes. This module re-reads the parent's activations, manifest
    and pin; it does not supply the other object reads in the Observation.
    That includes child readbacks, so this is not an incumbent-only pre-PUT
    guard for staging the child.
    """

    binding_raw: bytes
    approved_binding_sha256: str
    approved_description: bytes
    approved_description_sha256: str
    trusted_base_manifest_sha256: str
    base_cw0: dict
    observed: binding.Observation


@dataclass(frozen=True)
class Reads:
    """Authoritative bounded reads of vomebook/Search main and vomebook/ccrd-index.

    ``space_state()`` returns (main SHA, runtime stage, runtime SHA).
    ``space_file(revision, path, limit)`` reads an exact file at that SHA.
    ``pointer()`` returns full current.json bytes and the exact strong ETag
    from the same response. ``immutable(path, limit)`` reads a full object at
    the exact key. Use fresh origin reads, not a CDN or bytes from the bundle.
    Missing/unreadable objects do not match; do not turn transport errors into
    absence. No network implementation or defaults are provided here.
    """

    space_state: Callable[[], tuple[str, str, str | None]]
    space_file: Callable[[str, str, int], bytes]
    pointer: Callable[[], tuple[bytes, str]]
    immutable: Callable[[str, int], bytes | None]


@dataclass(frozen=True)
class ParentProof:
    """Verified pair and exact readback identities; not durable authorization."""

    binding_sha256: str
    space_revision: str
    pin_path: str
    pointer_etag: str
    journal_head_raw: bytes | None
    journal_etag: str | None
    parent: release.VerifiedRelease
    child: release.VerifiedRelease


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def _observation(stage: Stage) -> binding.Observation:
    _require(type(stage.observed) is binding.Observation, 'CCRD lineage requires a typed raw Observation')
    return stage.observed


def _current(expected: journal.Current | None, read: Callable[[], journal.Current | None]) -> journal.Current | None:
    actual = read()
    if expected is None and actual is None:
        return None
    _require(type(expected) is journal.Current and type(actual) is journal.Current
             and type(actual.head_raw) is bytes and type(actual.record_raw) is bytes and actual == expected,
             'CCRD journal head, exact record or ETag differs from the independently trusted checkpoint')
    strong_etag(actual.etag)
    return actual


def _exact(actual, expected: bytes, label):
    _require(type(actual) is bytes and bool(actual) and actual == expected,
             f'CCRD live {label} differs from the exact parent')


def _space(reads: Reads, revision: str):
    _require(reads.space_state() == (revision, 'RUNNING', revision),
             'CCRD live Space HEAD or runtime differs from the exact parent revision')


def _pointer(reads: Reads, expected: bytes, etag: str | None) -> str:
    raw, tag = reads.pointer()
    _exact(raw, expected, 'current.json pointer')
    tag = strong_etag(tag)
    _require(etag is None or etag == tag, 'CCRD live current.json pointer ETag differs or drifted')
    return tag


def _prove(stage: Stage, bound: dict, reads: Reads, current: journal.Current | None,
           read_current: Callable[[], journal.Current | None], *, expected_pointer_etag: str | None = None) -> ParentProof:
    observed = _observation(stage)
    revision, parent_pin = bound['parent_space_revision'], bound['parent_pin']
    _require(observed.parent_space_revision == revision, 'CCRD observed Space revision differs from the lineage anchor')
    index = release.decode_release(observed.parent_raw_activation)['index_activation']
    _require(lifecycle.digest(observed.parent_raw_activation) == bound['parent_raw_activation_sha256'],
             'CCRD observed raw activation differs from the lineage anchor')
    # Read keys come from the independent parent pin reference and the
    # authenticated raw activation above, never a generation/pin search.
    def read_parent():
        _exact(reads.space_file(revision, activation.ACTIVATION, activation.MAX_ACTIVATION),
               observed.parent_index_activation, 'Space index activation')
        _exact(reads.space_file(revision, bootstrap.RAW_PATH, release.MAX_ACTIVATION),
               observed.parent_raw_activation, 'Space raw activation')
        _exact(reads.immutable(index['path'], release.MAX_INDEX), observed.parent_index_manifest, 'immutable manifest')
        _exact(reads.immutable(parent_pin['path'], parent_pin['bytes']), observed.parent_pin, 'retained pin')

    _space(reads, revision)
    etag = _pointer(reads, observed.parent_index_manifest, expected_pointer_etag)
    read_parent()
    parent, child = binding.verify(
        stage.binding_raw, approved_binding_sha256=stage.approved_binding_sha256,
        approved_description=stage.approved_description, approved_description_sha256=stage.approved_description_sha256,
        trusted_base_manifest_sha256=stage.trusted_base_manifest_sha256, base_cw0=stage.base_cw0, observed=observed)
    read_parent()
    _current(current, read_current)
    _pointer(reads, observed.parent_index_manifest, etag)
    _space(reads, revision)
    return ParentProof(stage.approved_binding_sha256, revision, parent_pin['path'], etag,
                       current.head_raw if current is not None else None,
                       current.etag if current is not None else None, parent, child)


def verify_first(stage: Stage, *, reads: Reads, prepared: bootstrap.Prepared,
                 plan_raw: bytes, approved_plan_sha256: str, receipt_raw: bytes, approved_receipt_sha256: str,
                 journal_store, legacy_terminal: journal.Current | None = None) -> ParentProof:
    """Prove the first raw parent from independently approved bootstrap receipt/plan bytes.

    ``journal_store`` supplies read_head/read_record/read_intent/read_evidence,
    with authoritative head bytes and ETag and exact immutable payloads. With
    ``legacy_terminal=None``, only true absence (None, None) is accepted. Otherwise
    supply an independently trusted exact terminal ``Current`` for a v1 intent
    (the journal record version is separate). It gates journal quiescence only;
    its old Space revision is not the bootstrap revision and it does not supply
    the raw parent. External in-flight work is not visible here. Only the
    ordinary bootstrap receipt schema is supported, not a repair receipt.
    """
    receipt = bootstrap.read_receipt(receipt_raw, approved_receipt_sha256=approved_receipt_sha256,
                                     prepared=prepared, plan_raw=plan_raw, approved_plan_sha256=approved_plan_sha256)
    bound = binding.decode(stage.binding_raw)
    _require((bound['parent_space_revision'], bound['parent_pin'], bound['parent_raw_activation_sha256']) ==
             (receipt['revision'], receipt['pin'], receipt['raw_activation_sha256']),
             'CCRD first raw parent differs from the approved bootstrap receipt (revision, pin or raw activation)')

    def read_current():
        return journal.load(journal_store)  # v1 durable intents only, deliberately not a raw checkpoint reader

    current = _current(legacy_terminal, read_current)
    if current is not None:
        _require(current.record['state'] in {'complete', 'rolled-back'} and current.record.get('write_claim') is None,
                 'CCRD legacy journal is not terminal or still has a write claim')
        journal.audit(journal_store, current)

    proof = _prove(stage, bound, reads, current, read_current, expected_pointer_etag=receipt['pointer_etag'])
    # The binding verifier checked the strict pin schema, but also admits v1
    # successor pins. Only the exact approved v2 pin can root a first stage.
    observed = stage.observed
    _require(json.loads(observed.parent_pin)['kind'] == pin.BOOTSTRAP_KIND, 'CCRD first raw parent requires a v2 bootstrap pin')
    parent = proof.parent
    _require((lifecycle.digest(observed.parent_index_activation), parent.index_manifest_sha256,
              parent.index_generation, parent.base_metadata_sha256, parent.cw0_bytes, parent.cw0_sha256) ==
             (receipt['index_activation_sha256'], receipt['index_manifest_sha256'], receipt['generation'],
              receipt['base_metadata_sha256'], receipt['cw0']['bytes'], receipt['cw0']['sha256']),
             'CCRD exact live bootstrap index or raw identities differ from the approved receipt')
    return proof


def verify_next(stage: Stage, *, reads: Reads, checkpoint: journal.Current, prior_intent: bytes,
                next_record: bytes, next_intent: bytes, read_current: Callable[[], journal.Current | None]) -> ParentProof:
    """Prove a planned successor to an independently authenticated raw terminal.

    The trusted caller supplies the accepted ``checkpoint`` and a fresh,
    authoritative ``read_current`` for that same journal, including exact
    record/head bytes and the head's strong ETag. Supply stable snapshots
    independent of the proposal. The caller must authenticate the exact stored
    ``prior_intent``, history and terminal evidence (including Space rollback
    evidence); public legacy load/audit do not support v2 raw intents. A
    structurally valid Current and a matching strong ETag are not approval.
    ``next_record`` and ``next_intent`` are proposed bytes, never persisted here.
    Both the current pointer bytes and ETag come from the exact terminal
    side. This detects a different ETag even with identical pointer bytes;
    it cannot detect an ABA that restores the same bytes and ETag.
    """
    _require(type(checkpoint) is journal.Current, 'CCRD subsequent stage requires an authenticated raw Current')
    current = _current(checkpoint, read_current)
    # Includes validate_raw_checkpoint, prepared-root linkage and selection of
    # the child (complete) or restored parent (journal state rolled-back).
    successor = journal.validate_raw_successor(current, prior_intent, next_record, next_intent)
    bound = binding.decode(stage.binding_raw)
    observed = _observation(stage)
    _require(bound == successor[binding.FIELD], 'CCRD staged binding differs from the exact raw successor intent')
    _require(observed.parent_index_manifest == bytes.fromhex(successor['parent_pointer_hex'])
             and observed.child_index_manifest == bytes.fromhex(successor['candidate_manifest_hex'])
             and observed.parent_index_activation == bytes.fromhex(successor['activation_plan']['parent_activation_hex']),
             'CCRD raw successor intent differs from the exact index snapshots')
    _require(successor['description_sha256'] == stage.approved_description_sha256,
             'CCRD raw successor intent differs from the exact approved description')
    return _prove(stage, bound, reads, current, read_current,
                  expected_pointer_etag=successor['parent_pointer_etag'])
