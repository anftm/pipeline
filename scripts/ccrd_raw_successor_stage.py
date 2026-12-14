"""Pin-first staging of one approved raw-backed CW:0 successor.

No journal, pointer, Space, or GC writes. Pre-PUT admission cannot use the
post-staging lineage verifier: it needs the child pin and live index members
(and, for a subsequent release, a proposed intent). The caller must prove the
incumbent independently and keep the real writer/GC exclusion in effect.
"""
from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import stat

if __package__:
    from . import ccrd_lifecycle as lifecycle
    from . import ccrd_raw_binding as binding
    from . import ccrd_raw_release as release
    from . import ccrd_raw_stage_store as transport
    from . import ccrd_raw_staging_pin as pin
    from .reader_page_cas import strong_etag
else:
    import ccrd_lifecycle as lifecycle
    import ccrd_raw_binding as binding
    import ccrd_raw_release as release
    import ccrd_raw_stage_store as transport
    import ccrd_raw_staging_pin as pin
    from reader_page_cas import strong_etag


@dataclass(frozen=True)
class JournalAnchor:
    """Exact terminal head/ETag, linked record and durable intent bytes.

    Structural checks here do not authenticate the stored history or evidence;
    the caller must independently authenticate this exact anchor.
    """
    head: bytes
    record: bytes
    etag: str
    intent: bytes


@dataclass(frozen=True)
class Parent:
    """Trusted receipt/checkpoint + exact parent reads, not taken from the bundle.

    ``pointer`` must also be the bytes of the incumbent immutable manifest.
    ``journal=None`` is only for the first raw release with authenticated
    journal absence, not an unavailable/unexamined journal or a raw rollback.
    A restored bootstrap pin does not turn a raw terminal into bootstrap.
    """
    space_revision: str
    pin_path: str
    pin_bytes: bytes
    pointer: bytes
    pointer_etag: str
    journal: JournalAnchor | None
    index_activation: bytes
    raw_activation: bytes


@dataclass(frozen=True)
class Approvals:
    """External approvals over exact binding, description, plan and optional copy scope.

    archive_copy_sha256 independently approves the canonical list of exact
    yearly archive-copy entries (in plan order). Without it the stage may
    only verify those targets, never create them.
    """
    binding_sha256: str
    description_sha256: str
    plan_sha256: str
    base_manifest_sha256: str
    base_cw0_bytes: int
    base_cw0_sha256: str
    archive_copy_sha256: str | None = None


@dataclass(frozen=True)
class Barrier:
    """Return from a trusted *fresh* proof callback, not a self-issued receipt.

    The caller must authenticate the chosen exact anchor independently: the
    reviewed bootstrap receipt for the first raw stage (with proven journal
    absence or an audited index-only terminal), or the current audited raw
    terminal with its history, intent and evidence. After a raw rollback use
    that terminal even if the active pin is the original bootstrap pin.
    Read Space HEAD and RUNNING runtime at the exact revision, both activation
    files, the pointer bytes and strong ETag from one response, the retained
    pin, the journal, and current approvals. Confirm actual Space, bucket,
    journal and GC writers are excluded throughout the operation and reconcile
    in-flight or unknown dispatches (including shared keys from other bindings).
    A status flag, empty queue or CAS cannot prove exclusion. Raise on unknown
    state. The orchestrator compares these observations to independent
    expectations and also reads the bucket directly.
    """
    parent: Parent
    approvals: Approvals
    writers_and_gc_coordinated: bool


@dataclass(frozen=True)
class Candidate:
    binding: bytes
    description: bytes
    plan: bytes
    raw_activation: bytes
    index_activation: bytes
    index_manifest: bytes
    base_archive: bytes
    base_manifest: bytes
    base_metadata: bytes
    parent_overlay: bytes | None
    child_overlay: bytes | None


@dataclass(frozen=True)
class Staged:
    raw_binding_file: Path
    raw_binding_sha256: str
    observation: binding.Observation


def _require(ok, message):
    if not ok:
        raise ValueError(message)


def _identity(raw):
    return {'bytes': len(raw), 'sha256': lifecycle.digest(raw)}


def _check_journal(parent, *, bootstrap_pin):
    # Pin kind alone is not lineage: a raw rollback can restore a v2 bootstrap pin.
    anchor = parent.journal
    if anchor is None:
        _require(bootstrap_pin, 'CCRD successor parent requires an exact terminal journal checkpoint')
        return
    if __package__:
        from . import ccrd_transaction as journal
    else:
        import ccrd_transaction as journal
    _require(type(anchor) is JournalAnchor and type(anchor.head) is bytes and type(anchor.record) is bytes,
             'CCRD exact journal anchor is required')
    head, record = journal._head(anchor.head), journal._record(anchor.record)
    strong_etag(anchor.etag)
    _require(head['record'] == lifecycle.digest(anchor.record) and head['transaction'] == record['transaction']
             and head['sequence'] == record['sequence'] and record['state'] in {'complete', 'rolled-back'}
             and record.get('write_claim') is None, 'CCRD journal checkpoint is not exact and idle')
    intent = pin._json(anchor.intent, journal.MAX_BYTES, 'terminal journal intent', canonical=True)
    _require(lifecycle.digest(anchor.intent) == record['durable_intent_sha256'], 'CCRD terminal journal intent changed')
    if type(intent.get('version')) is int and intent['version'] == 1:
        _require(bootstrap_pin, 'CCRD index-only journal cannot establish a raw successor parent')
        journal._intent(anchor.intent, record)  # Quiescence only; lineage comes from the bootstrap receipt.
        return
    _require(record['version'] == 3, 'CCRD raw terminal journal must be claim-aware')
    intent = journal.decode_raw_intent(anchor.intent, record)
    complete = record['state'] == 'complete'
    side = 'child' if complete else 'parent'
    bound = intent[binding.FIELD]
    _require(record['space_revision' if complete else 'rollback_revision'] == parent.space_revision
             and bytes.fromhex(intent['candidate_manifest_hex' if complete else 'parent_pointer_hex']) == parent.pointer
             and parent.pointer_etag == (record['pointer_etag'] if complete else intent['parent_pointer_etag'])
             and bound[f'{side}_pin'] == {'path': parent.pin_path, **_identity(parent.pin_bytes)}
             and bound[f'{side}_raw_activation_sha256'] == lifecycle.digest(parent.raw_activation),
             'CCRD exact terminal journal does not name the active raw parent')


def _prepare(candidate, parent, approved, planning, objects):
    _require(type(candidate) is Candidate and type(parent) is Parent and type(approved) is Approvals,
             'CCRD exact candidate, independent parent and approvals are required')
    binding._check_bytes(candidate.binding, binding.MAX_BINDING, pin._sha(approved.binding_sha256), 'raw binding')
    bound = binding.decode(candidate.binding)
    binding._check_bytes(candidate.description, pin.MAX_DESCRIPTION, pin._sha(approved.description_sha256),
                         'candidate description')
    binding._check_bytes(candidate.plan, planning.MAX_DESCRIPTOR, pin._sha(approved.plan_sha256), 'staging plan')
    description = pin._json(candidate.description, pin.MAX_DESCRIPTION, 'candidate description', canonical=True)
    pin._bounded(parent.pointer, pin.MAX_POINTER, 'parent pointer')
    plan = planning.make(parent.pointer, description)
    _require(lifecycle.canonical(plan) == candidate.plan, 'CCRD exact approved staging plan is not reproducible')
    objects._validate(plan)

    for raw, name, limit in ((parent.pin_bytes, 'parent pin', pin.MAX_PIN),
                             (parent.raw_activation, 'parent raw activation', pin.MAX_ACTIVATION),
                             (parent.index_activation, 'parent index activation', pin.MAX_ACTIVATION)):
        pin._bounded(raw, limit, name)
    _require(bound['parent_space_revision'] == parent.space_revision
             and bound['parent_pin'] == {'path': parent.pin_path, **_identity(parent.pin_bytes)}
             and bound['parent_raw_activation_sha256'] == lifecycle.digest(parent.raw_activation),
             'CCRD binding differs from the independently anchored parent revision, pin or raw activation')
    strong_etag(parent.pointer_etag)
    parent_raw = release.decode_release(parent.raw_activation)
    _require(parent.index_activation == lifecycle.canonical(parent_raw['index_activation']),
             'CCRD parent index activation bytes differ')
    child_raw = release.decode_release(candidate.raw_activation)
    _require(type(candidate.index_activation) is bytes
             and candidate.index_activation == lifecycle.canonical(child_raw['index_activation']),
             'CCRD child index activation bytes differ')

    base_cw0 = {'bytes': approved.base_cw0_bytes, 'sha256': approved.base_cw0_sha256}
    base = dict(trusted_base_manifest_sha256=approved.base_manifest_sha256, base_cw0=base_cw0)
    parent_value = pin._json(parent.pin_bytes, pin.MAX_PIN, 'parent pin', canonical=True)
    bootstrap_pin = parent_value.get('kind') == pin.BOOTSTRAP_KIND
    _check_journal(parent, bootstrap_pin=bootstrap_pin)
    if bootstrap_pin:
        parent_refs = pin.bootstrap_references(
            parent.pin_bytes, path=parent.pin_path, approved_bootstrap_activation_sha256=lifecycle.digest(parent.raw_activation),
            trusted_index_activation_sha256=lifecycle.digest(parent.index_activation),
            trusted_index_manifest_sha256=lifecycle.digest(parent.pointer), **base)
        _require(lifecycle.canonical(parent_value['incumbent_index_manifest']) == parent.pointer,
                 'CCRD bootstrap pin differs from exact parent manifest')
        active = 'bootstrap_raw_activation'
    else:
        parent_refs = pin.references(parent.pin_bytes, path=parent.pin_path,
                                     approved_child_activation_sha256=lifecycle.digest(parent.raw_activation))
        active = 'candidate_raw_activation'
    _require(lifecycle.canonical(parent_value[active]) == parent.raw_activation and parent_value['base_cw0'] == base_cw0,
             'CCRD retained parent pin differs from the exact raw parent or reviewed base')

    child_sha = bound['child_raw_activation_sha256']
    child_key, child_bytes = pin.make(
        parent_raw_activation=parent.raw_activation, parent_index_pointer=parent.pointer,
        candidate_raw_activation=candidate.raw_activation, approved_description=candidate.description,
        parent_activation_sha256=lifecycle.digest(parent.raw_activation), parent_pointer_sha256=lifecycle.digest(parent.pointer),
        approved_child_activation_sha256=child_sha, approved_description_sha256=approved.description_sha256, **base)
    _require(bound['child_pin'] == {'path': child_key, **_identity(child_bytes)},
             'CCRD reproduced child pin differs from the exact binding approval')
    child_refs = pin.references(child_bytes, path=child_key, approved_child_activation_sha256=child_sha)
    release.verify_successor(
        parent_release=parent.raw_activation, child_release=candidate.raw_activation,
        parent_index_activation=parent.index_activation, child_index_activation=candidate.index_activation,
        parent_index_manifest=parent.pointer, child_index_manifest=candidate.index_manifest,
        archive=candidate.base_archive, manifest=candidate.base_manifest, base_metadata=candidate.base_metadata,
        parent_overlay=candidate.parent_overlay, child_overlay=candidate.child_overlay,
        trusted_manifest_sha256=approved.base_manifest_sha256, approved_description=candidate.description,
        approved_description_sha256=approved.description_sha256, approved_child_release_sha256=child_sha)
    _require(release._manifest(candidate.base_manifest)[1] == base_cw0, 'CCRD reviewed base CW:0 identity differs')
    return plan, description, child_key, child_bytes, parent_refs, child_refs, parent_raw, child_raw


def _binding_file(path, raw, *, create=False):
    # An incomplete or foreign file is never replaced. The loader must check
    # against the independently approved digest even if a file already exists.
    _require(isinstance(path, Path) and path.parent.is_dir() and not path.parent.is_symlink(),
             'CCRD binding output requires an existing private directory')
    if create:
        try:
            with path.open('xb') as output:
                output.write(raw)
        except FileExistsError:
            pass
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        if create:
            raise
    else:
        with os.fdopen(fd, 'rb') as stream:
            _require(stat.S_ISREG(os.fstat(stream.fileno()).st_mode) and stream.read(binding.MAX_BINDING + 1) == raw,
                     'CCRD binding file differs from the exact approved bytes')


class _Stage:
    def __init__(self, candidate, parent, approvals, prove_parent, raw_store_factory, index_store):
        if __package__:
            from . import ccrd_raw_index_store as index_transport
            from . import ccrd_stage_objects as objects
            from . import ccrd_staging_plan as planning
        else:
            import ccrd_raw_index_store as index_transport
            import ccrd_stage_objects as objects
            import ccrd_staging_plan as planning
        self.candidate, self.parent, self.approvals = candidate, parent, approvals
        self.prove_parent, self.index = prove_parent, index_store
        (self.plan, self.description, self.child_key, self.child_bytes,
         parent_refs, child_refs, parent_raw, child_raw) = _prepare(candidate, parent, approvals, planning, objects)
        self.manifest_key = child_raw['index_activation']['path']
        self.parent_manifest_key = parent_raw['index_activation']['path']
        _require(callable(prove_parent) and getattr(index_store, 'generation', None) == self.plan['generation'],
                 'CCRD parent proof callback and exact candidate index store are required')
        self.index_writes = {entry['target'] for entry in self.plan['objects']} | {self.manifest_key}
        self.archive_copies = {entry['target'] for entry in self.plan['objects'] if entry['kind'] == 'archive'}
        if approvals.archive_copy_sha256 is not None:
            _require(pin._sha(approvals.archive_copy_sha256) == index_transport.archive_copy_sha256(self.plan),
                     'CCRD archive-copy approval differs from exact plan entries')
        preserved = {ref['path'] for ref in parent_refs}
        _require(self.parent_manifest_key in preserved and not preserved & self.index_writes,
                 'CCRD staging targets do not preserve the exact parent manifest and members')
        overlay = child_raw['overlay']
        self.artifacts = ({overlay['path']: candidate.child_overlay}
                          if overlay is not None and overlay['path'] not in preserved else {})
        self.refs = {ref['path']: ref for ref in pin._union([*parent_refs, *child_refs])}
        self.preserved = preserved
        self.parent_store = raw_store_factory(pin_path=parent.pin_path, pin_bytes=parent.pin_bytes,
                                              refs=parent_refs, artifacts={})
        self.child_store = raw_store_factory(pin_path=self.child_key, pin_bytes=self.child_bytes,
                                             refs=child_refs, artifacts=self.artifacts)

    def guard(self, *, child=False):
        proof = self.prove_parent()
        _require(type(proof) is Barrier and proof.writers_and_gc_coordinated is True,
                 'CCRD fresh authoritative parent and writer/GC proof is required')
        _require(type(proof.approvals) is Approvals and proof.approvals == self.approvals, 'CCRD approvals changed')
        _require(type(proof.parent) is Parent and proof.parent == self.parent,
                 'CCRD exact parent revision, pin, pointer/ETag or idle journal changed')
        pointer = self.index.parent_pointer()
        _require(type(pointer) is bytes and pointer == self.parent.pointer, 'CCRD live parent pointer missing or changed')
        parent_pin = self.parent_store.read_pin()
        _require(type(parent_pin) is bytes and parent_pin == self.parent.pin_bytes, 'CCRD exact parent pin missing or changed')
        self.inspect(self.parent_manifest_key)
        child_pin = self.read_child_pin() if child else None
        return parent_pin, child_pin

    def read_child_pin(self):
        raw = self.child_store.read_pin()
        _require(type(raw) is bytes and raw == self.child_bytes, 'CCRD exact child staging pin missing or changed')
        return raw

    def inspect(self, key, *, missing=False):
        ref = self.refs[key]
        store = self.parent_store if key in self.preserved else self.child_store
        try:
            actual = store.inspect(key)
        except transport.IntegrityError:
            raise ValueError('CCRD stored member differs: ' + key) from None
        if actual is None and missing:
            return None
        _require(type(actual) is dict and type(actual.get('bytes')) is int and type(actual.get('sha256')) is str
                 and actual == {field: ref[field] for field in ('bytes', 'sha256')},
                 'CCRD stored member missing or differs: ' + key)
        return actual

    def finish(self, path):
        p, c = self.parent, self.candidate
        self.guard(child=True)
        immutable = self.index.read_manifest()
        _require(type(immutable) is bytes and immutable == c.index_manifest, 'CCRD exact child immutable manifest missing or changed')
        readbacks = {key: self.inspect(key) for key in self.refs}
        index_keys = {ref['path'] for raw in (p.pointer, immutable)
                      for ref in lifecycle.references(pin._json(raw, pin.MAX_POINTER, 'index manifest'), 'current.json')}
        parent_pin, child_pin = self.guard(child=True)
        # The raw store streams whole bodies, not HEADs. The independently
        # verified snapshots below are byte-equivalent to those readbacks by
        # exact size/hash. The candidate Space activations are still local.
        observed = binding.Observation(
            parent_space_revision=p.space_revision, parent_pin=parent_pin, child_pin=child_pin,
            parent_raw_activation=p.raw_activation, child_raw_activation=c.raw_activation,
            parent_index_activation=p.index_activation, child_index_activation=c.index_activation,
            parent_index_manifest=p.pointer, child_index_manifest=immutable,
            base_archive=c.base_archive, base_manifest=c.base_manifest, base_metadata=c.base_metadata,
            parent_overlay=c.parent_overlay, child_overlay=c.child_overlay,
            index_members={key: readbacks[key] for key in index_keys})
        _binding_file(path, c.binding, create=True)
        return Staged(path, self.approvals.binding_sha256, observed)


class _IndexStageStore:
    """Guarded raw writes through legacy interfaces, without legacy reconciliation."""
    def __init__(self, staging, guard):
        self.staging, self.guard = staging, guard
        self.pending = self.refusal = None
        self.uncertain = False

    def _read(self, key, read):
        if self.refusal is not None:
            raise self.refusal  # Don't let a reconciliation read mask a refused gate.
        if self.pending is None:
            return read()
        pending_key, expected = self.pending
        # Admit at most the pending PUT's exact-key readback. Legacy staging
        # catches create exceptions and continues if this read matches. For
        # raw staging that is an observation ONLY, not success or permission
        # to proceed. Latch the stopping error before attempting the read.
        self.refusal = transport.WriteOutcomeUnknown(pending_key)
        if key != pending_key:
            raise self.refusal
        try:
            actual = read()
        except Exception:
            raise self.refusal from None
        if self.uncertain or actual != expected:
            self.refusal = transport.WriteOutcomeUnknown(key, exact_readback=actual == expected)
            raise self.refusal
        self.pending = self.refusal = None
        return actual

    def parent_pointer(self):
        return self._read(None, self.staging.index.parent_pointer)

    def inspect(self, key):
        return self._read(key, lambda: self.staging.inspect(key, missing=True))

    inspect_preserved = inspect  # Both are scoped to the pin closure, including legacy DB paths.

    def read_manifest(self):
        return self._read(self.staging.manifest_key, self.staging.index.read_manifest)

    def _idle(self):
        if self.refusal is not None:
            raise self.refusal
        if self.pending is not None:
            raise transport.WriteOutcomeUnknown(self.pending[0])

    def _create(self, key, expected, put):
        self._idle()

        def before_create():
            try:
                self._idle()
                _require(self.guard(child=True) is not False, 'CCRD guarded index write refused')
                self.pending = (key, expected)
            except Exception as error:
                self.refusal = error
                raise

        try:
            put(before_create)
        except Exception as error:
            if self.refusal is not None:
                raise self.refusal from None
            if self.pending is None:
                self.refusal = error  # Failure before admission, not a reconciled PUT.
                raise
            self.uncertain = True
            raise transport.WriteOutcomeUnknown(key) from None
        if self.pending is None and self.refusal is None:
            self.refusal = RuntimeError('CCRD index writer did not invoke the pre-PUT guard')
        if self.refusal is not None:
            raise self.refusal

    def create(self, key, path, expected):
        def put(guard):
            s = self.staging
            _require(key in s.index_writes and key != s.manifest_key, 'unapproved CCRD index write')
            if key in s.archive_copies:
                approved = s.approvals.archive_copy_sha256
                _require(approved is not None, 'CCRD missing archive-copy target without separate approval')
                s.index.create_archive_copy_once(key, path, expected, approved_archive_copy_sha256=approved,
                                                 before_create=guard)
            else:
                s.index.create_member_once(key, path, expected, before_create=guard)

        self._create(key, expected, put)

    def create_manifest(self, raw):
        def put(guard):
            _require(raw == self.staging.candidate.index_manifest, 'unapproved CCRD manifest write')
            self.staging.index.create_manifest_once(raw, before_create=guard)

        self._create(self.staging.manifest_key, raw, put)


def stage(candidate, *, parent, approvals, prove_parent, claim_once, raw_store_factory, index_store,
          parent_root, candidate_root, candidate_cw, capture, observe_consumer, binding_file):
    """Stage only immutable objects, then return the binding file and exact observation.

    ``raw_store_factory`` supplies ccrd_raw_stage_store.S3Store-compatible
    transports for the independently bound parent and reproduced child pins.
    ``index_store`` implements the existing generation/pointer/manifest reads
    and ``create_member_once(key, path, expected, *, before_create)`` /
    ``create_manifest_once(raw, *, before_create)``. Missing yearly archive
    targets require the separate ``Approvals.archive_copy_sha256`` and
    ``create_archive_copy_once(key, path, expected, *, approved_archive_copy_sha256,
    before_create)``; existing exact targets need neither. Creation must
    snapshot and verify the body, call the guard synchronously immediately
    before the single conditional PUT, and not retry/redirect it. Failure or
    ambiguous acknowledgement must raise even if that key is observed exact.
    The legacy S3Store.create has no such hook; do not use it as this writer.
    ``capture``/``observe_consumer`` are the stage_manifest fresh read callbacks
    (source revision/text and the expected raw-backed parent consumer).
    The binding file is exact externally approved input bytes, not a receipt;
    a later loader must authenticate its digest and verify fresh observations.

    ``claim_once(binding_sha256)`` must durably admit a single staging invocation
    for this binding across processes, without advancing the publication journal.
    Never auto-clear the claim, even on failure. Use ``observe`` for recovery;
    an absent object after an uncertain PUT is not permission to replay.
    """
    if __package__:
        from . import ccrd_stage_manifest as manifests
        from . import ccrd_stage_objects as objects
    else:
        import ccrd_stage_manifest as manifests
        import ccrd_stage_objects as objects
    _require(callable(claim_once) and all(callable(getattr(index_store, name, None)) for name in
                                          ('create_member_once', 'create_manifest_once')),
             'CCRD requires a durable attempt claim and index transport with guarded single-PUT methods')
    _require(callable(capture) and callable(observe_consumer), 'CCRD requires fresh source and consumer readers')
    s = _Stage(candidate, parent, approvals, prove_parent, raw_store_factory, index_store)
    if approvals.archive_copy_sha256 is not None:
        _require(callable(getattr(index_store, 'create_archive_copy_once', None)),
                 'CCRD separately approved archive copies require a guarded archive-copy transport')
    _binding_file(binding_file, candidate.binding)
    s.guard()
    for key in sorted(s.refs.keys() - s.index_writes - s.artifacts.keys() - {s.parent_manifest_key}):
        s.inspect(key)  # Never create/repair an incumbent or preserved reference.
    # The planner needs new generation archive keys even though their bytes
    # are unchanged. Detect missing/mismatched targets BEFORE any claim or
    # root creation. A normal CW/metadata approval grants no copy authority.
    for key in sorted(s.archive_copies):
        actual = s.inspect(key, missing=True)
        _require(actual is not None or approvals.archive_copy_sha256 is not None,
                 'CCRD missing archive-copy target without separate approval: ' + key)

    claimed = False

    def guard(*, child=False):
        nonlocal claimed
        manifests._source_check(s.plan, capture())
        s.guard(child=child)
        if not claimed:
            try:
                granted = claim_once(approvals.binding_sha256)
            except Exception:
                raise RuntimeError('CCRD staging claim unconfirmed; observe, do not replay') from None
            _require(granted is True, 'CCRD staging already claimed or not authorized; observe, do not replay')
            claimed = True
            manifests._source_check(s.plan, capture())
            s.guard(child=child)

    # Refuse a conflicting pre-existing overlay/manifest before adding a root.
    for key in s.artifacts:
        s.inspect(key, missing=True)
    prior = s.index.read_manifest()
    _require(prior is None or (type(prior) is bytes and prior == candidate.index_manifest),
             'CCRD existing candidate manifest has different bytes')
    root_ready = False

    def ensure_root():
        nonlocal root_ready
        if root_ready:
            return
        transport._check_create_result(s.child_key, s.child_store.create_pin(before_create=guard))
        s.read_child_pin()  # Required even when the create API reported success.
        for key in s.artifacts:
            transport._check_create_result(key, s.child_store.create_object(key, before_create=lambda: guard(child=True)))
        root_ready = True

    index = _IndexStageStore(s, guard)
    try:
        # stage_objects verifies all local inputs before calling ensure_root.
        # The actual index write guard runs in the transport after payload prep.
        objects.stage(s.plan, approved_description=s.description, parent_root=parent_root,
                      candidate_root=candidate_root, candidate_cw=candidate_cw, store=index, before_create=ensure_root)
        ensure_root()  # All index members may have existed already.
        manifests.stage_manifest(s.plan, approved_description=s.description, store=index, capture=capture,
                                 observe=observe_consumer, apply=True, before_create=ensure_root)
    except Exception:
        index._idle()  # Preserve any latched refusal/unknown, never finish with a pending PUT.
        raise
    index._idle()
    return s.finish(binding_file)


def observe(candidate, *, parent, approvals, prove_parent, raw_store_factory, index_store, binding_file):
    """Read-only remotely. Emit the local binding only if all exact objects are now present.

    This verifies staging, not source/consumer readiness, publication, or that a
    previous request cannot still land. It never grants a new write attempt.
    """
    s = _Stage(candidate, parent, approvals, prove_parent, raw_store_factory, index_store)
    return s.finish(binding_file)
