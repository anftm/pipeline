"""Raw CW:0 publication and pre-pointer restore. No CLI or production defaults.

Every action admits an exact checkpoint, not a transaction ID or state name.
Dispatch consumes a fresh durable claim and does not record acceptance. A
restarted caller may inspect, then separately accept a settled exact outcome;
it cannot dispatch from a claimed state. Even an old head after a lost CAS
is not proof the request cannot land. The trusted admission implementation
must maintain writer/GC exclusion, authenticate approvals and execution, and
account for prior unresolved requests. This module does not implement a fence.
"""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
import json
from pathlib import Path
from urllib.parse import unquote

from . import ccrd_activation_inspection as activation
from . import ccrd_activation_recovery as recovery
from . import ccrd_consumer_inspection as consumer
from . import ccrd_lifecycle as lifecycle
from . import ccrd_raw_binding as binding
from . import ccrd_raw_bootstrap as bootstrap
from . import ccrd_raw_lineage as lineage
from . import ccrd_raw_release as release
from . import ccrd_raw_restore as restore
from . import ccrd_raw_staging_pin as pin
from . import ccrd_space_activation as space
from . import ccrd_stage_manifest as manifests
from . import ccrd_staging_plan as planning
from . import ccrd_transaction as tx
from .reader_page_cas import strong_etag

canonical, digest = lifecycle.canonical, lifecycle.digest


@dataclass(frozen=True)
class Approvals:
    """External digests, not values copied from stage output or the journal."""

    transaction: str
    binding_sha256: str
    description_sha256: str
    intent_sha256: str
    base_manifest_sha256: str
    base_cw0_bytes: int
    base_cw0_sha256: str


@dataclass(frozen=True)
class BootstrapAnchor:
    prepared: bootstrap.Prepared
    plan_raw: bytes
    approved_plan_sha256: str
    receipt_raw: bytes
    approved_receipt_sha256: str


@dataclass(frozen=True)
class Reads:
    """Fixed-resource authoritative readers supplied by the trusted integrator.

    space_file takes a pinned revision, repo path and byte limit. immutable
    takes an exact bucket key and byte limit, returning bytes or a proven
    absence. inspect streams the entire object and measures bytes/SHA-256;
    neither metadata nor a declared identity is a readback. exact_diff checks
    a sole Git parent and the complete regular-file replacement diff. api is
    authenticated for Space HEAD, runtime and settings/path observations.
    consumer_get reads public HTTP; capture reads the exact upstream source.
    """

    api: object
    space_file: Callable[[str, str, int], bytes]
    immutable: Callable[[str, int], bytes | None]
    inspect: Callable[[str], dict | None]
    exact_diff: Callable[[str, str], set[str]]
    consumer_get: Callable[[str, int], bytes]
    capture: Callable[[], dict]


@dataclass(frozen=True)
class SpaceDispatch:
    checkpoint: tx.Current
    revision: str


class ObservationRequired(RuntimeError):
    """The original action must stop. A separate read can help settle outcome."""


def _require(ok, message):
    if not ok:
        raise ValueError(message)


def make_intent(*, space_plan, parent_manifest, candidate_manifest, description, pointer_etag,
                bootstrap_receipt_sha256=None) -> bytes:
    """Build inert proposal bytes from an exact raw activation plan for review."""
    recovery._plan(space_plan)
    _require(space._raw_mode(space_plan), 'CCRD publication requires a raw Space plan')
    return canonical({'version': 2, 'kind': 'ccrd-cw0-durable-intent',
                      'parent_pointer_hex': parent_manifest.hex(), 'candidate_manifest_hex': candidate_manifest.hex(),
                      'activation_plan': space_plan, binding.FIELD: space_plan[binding.FIELD],
                      'description_sha256': digest(description), 'parent_pointer_etag': strong_etag(pointer_etag),
                      'bootstrap_receipt_sha256': bootstrap_receipt_sha256})


class Coordinator:
    """One separately approved raw proposal. All adapters must be dedicated/serial.

    binding_raw and description are exact bytes (e.g. raw-binding.json and
    description.json), not a legacy stage receipt. No receipt substitutes for
    the fresh immutable closure reads. `admit(action, current, *, approvals,
    revision, pointer_etag)` is passed the exact proposal/checkpoint and the
    required live revision and pointer ETag for the action. It must return
    True only under externally maintained exclusion, independent execution/
    artifact approval and settlement of earlier writes. Called before expensive
    checks and again at each write boundary. It must not write or convert a
    matching readback into permission to replay.

    `commit_space_once(parent_revision=..., changes=...)` is a trusted one-shot
    Space transport, consuming only the seven fixed byte payloads and returning
    a definite commit OID acknowledgement; a timeout or failed preupload stops
    this action. `pointer` and `journal` must likewise implement strict raw
    one-shot acknowledgement, not the legacy convergence contract. No generic
    authenticated client or retryable callback is treated as such a transport.
    """

    def __init__(self, *, binding_raw: bytes, description: bytes, intent: bytes, approvals: Approvals,
                 reads: Reads, journal: tx.Store, pointer, admit, commit_space_once):
        _require(type(approvals) is Approvals and callable(admit) and callable(commit_space_once),
                 'CCRD raw approval, admission and one-shot dispatch adapters are required')
        for raw, limit, sha, label in ((binding_raw, binding.MAX_BINDING, approvals.binding_sha256, 'binding'),
                                       (description, release.MAX_DESCRIPTION, approvals.description_sha256, 'description'),
                                       (intent, tx.MAX_BYTES, approvals.intent_sha256, 'intent')):
            binding._check_bytes(raw, limit, lifecycle.sha(sha), label)
        self._base_cw0 = {'bytes': approvals.base_cw0_bytes, 'sha256': approvals.base_cw0_sha256}
        pin._identity(self._base_cw0, 'trusted base CW:0', release.MAX_FILE)
        lifecycle.sha(approvals.base_manifest_sha256)
        self._approvals, self._binding_raw, self._description, self._intent_raw = approvals, binding_raw, description, intent
        self._bound = binding.decode(binding_raw)
        desc = pin._json(description, release.MAX_DESCRIPTION, 'description', canonical=True)
        draft = tx.raw_draft(intent, transaction=approvals.transaction, previous=None)
        self._intent = tx.decode_raw_intent(intent, json.loads(draft))
        self._plan = recovery._plan(self._intent['activation_plan'])
        self._reads, self._journal, self._pointer = reads, journal, pointer
        self._admit, self._commit_space_once = admit, commit_space_once
        self._stopped = False
        self._parent_tag = self._intent['parent_pointer_etag']
        self._parent = self._plan['parent_revision']
        self._pointer_bytes = {side: bytes.fromhex(self._intent[key]) for side, key in
                               (('parent', 'parent_pointer_hex'), ('child', 'candidate_manifest_hex'))}
        parent_raw, child_raw = space._raw_activations(self._plan)
        self._raw = {'parent': parent_raw, 'child': child_raw}
        self._selectors = {side: release.decode_release(raw) for side, raw in self._raw.items()}
        self._index = {'parent': bytes.fromhex(self._plan['parent_activation_hex']),
                       'child': canonical(self._plan['activation'])}
        self._candidate_plan = planning.make(self._pointer_bytes['parent'], desc)
        _require(self._intent[binding.FIELD] == self._bound
                 and self._intent['description_sha256'] == approvals.description_sha256
                 and self._plan['candidate_description_sha256'] == desc['candidate_identity']
                 and self._plan['new_text'] == desc['new_text']
                 and self._plan['candidate_metadata'] == {path: desc['metadata'][path] for path in space.metadata.PATHS}
                 and self._pointer_bytes['child'] == canonical(self._candidate_plan['manifest']),
                 'CCRD durable intent differs from approved binding, description or staging plan')

    def _get(self, url, limit):
        prefix = f'https://huggingface.co/spaces/{space.SPACE}/resolve/'
        _require(url.startswith(prefix), 'CCRD read outside the pinned Space')
        revision, path = url[len(prefix):].split('/', 1)
        # The only URLs here come from the fixed-path observers and payload readers.
        _require(tx.REV.fullmatch(revision) is not None, 'CCRD Space read requires an exact revision')
        return self._reads.space_file(revision, unquote(path), limit)

    def _state(self):
        api = self._reads.api
        main = api.space_info(space.SPACE, timeout=20).sha
        runtime = api.get_space_runtime(space.SPACE)
        raw = runtime.raw
        return main, runtime.stage, raw.get('sha') if isinstance(raw, dict) else None

    def _tag(self, side, expected=None):
        raw, etag = self._pointer.read_for_update()
        etag = strong_etag(etag)
        _require(type(raw) is bytes and raw == self._pointer_bytes[side]
                 and (expected is None or etag == expected)
                 and (etag == self._parent_tag if side == 'parent' else etag != self._parent_tag),
                 'CCRD pointer bytes or ETag differ from the exact phase')
        return etag

    def _object(self, ref):
        raw = self._reads.immutable(ref['path'], ref['bytes'])
        _require(type(raw) is bytes and len(raw) == ref['bytes'] and digest(raw) == ref['sha256'],
                 'CCRD retained object missing or differs: ' + ref['path'])
        return raw

    def _roots(self):
        pins, index = {}, {}
        for side in self._raw:
            pins[side] = self._object(self._bound[f'{side}_pin'])
            path = self._selectors[side]['index_activation']['path']
            raw = self._reads.immutable(path, release.MAX_INDEX)
            _require(type(raw) is bytes and raw == self._pointer_bytes[side],
                     'CCRD exact immutable index manifest missing or differs: ' + path)
            index[side] = raw
        return pins, index

    def _closure(self):
        pins, index = self._roots()
        refs = pin._union([ref for side, raw in pins.items()
                           for ref in lifecycle.references(json.loads(raw), self._bound[f'{side}_pin']['path'])])
        parent, child = (self._selectors[side] for side in ('parent', 'child'))
        snapshots = {}
        for ref in (parent['archive'], parent['manifest'], parent['base_metadata'], parent['overlay'], child['overlay']):
            if ref is not None and ref['path'] not in snapshots:
                snapshots[ref['path']] = self._object(ref)
        manifests_read = {self._selectors[side]['index_activation']['path']: raw for side, raw in index.items()}
        actual = {}
        for ref in refs:
            key = ref['path']; expected = {field: ref[field] for field in ('bytes', 'sha256')}
            if key in snapshots or key in manifests_read:
                raw = snapshots[key] if key in snapshots else manifests_read[key]
                measured = {'bytes': len(raw), 'sha256': digest(raw)}
            else:
                measured = self._reads.inspect(key)
            _require(type(measured) is dict and type(measured.get('bytes')) is int
                     and type(measured.get('sha256')) is str and measured == expected,
                     'CCRD retained member missing or differs: ' + key)
            actual[key] = measured
        index_keys = {ref['path'] for raw in index.values()
                      for ref in lifecycle.references(json.loads(raw), 'current.json')}
        _require(index_keys <= actual.keys(), 'CCRD retained pins omit an exact index member')
        p, read = self._parent, self._reads.space_file

        def overlay(rel):
            return None if rel['overlay'] is None else snapshots[rel['overlay']['path']]

        return binding.Observation(
            parent_space_revision=p, parent_pin=pins['parent'], child_pin=pins['child'],
            parent_raw_activation=read(p, space.RAW_ACTIVATION, release.MAX_ACTIVATION),
            child_raw_activation=self._raw['child'], parent_index_activation=read(p, space.ACTIVATION, space.MAX_ACTIVATION),
            child_index_activation=self._index['child'], parent_index_manifest=index['parent'],
            child_index_manifest=index['child'], base_archive=snapshots[parent['archive']['path']],
            base_manifest=snapshots[parent['manifest']['path']], base_metadata=snapshots[parent['base_metadata']['path']],
            index_members={key: actual[key] for key in index_keys}, parent_overlay=overlay(parent), child_overlay=overlay(child))

    def _verify_closure(self):
        a = self._approvals
        binding.verify(self._binding_raw, approved_binding_sha256=a.binding_sha256,
                       approved_description=self._description, approved_description_sha256=a.description_sha256,
                       trusted_base_manifest_sha256=a.base_manifest_sha256, base_cw0=self._base_cw0,
                       observed=self._closure())

    def _active(self, expected, *states):
        current = tx.load_raw(self._journal)
        _require(type(expected) is tx.Current and current is not None and current == expected
                 and current.record['transaction'] == self._approvals.transaction
                 and current.record['durable_intent_sha256'] == self._approvals.intent_sha256,
                 'CCRD admitted journal head, record, ETag or approved intent differs')
        _require(current.record['state'] in states, 'CCRD action is unavailable from the exact current state')
        tx.audit_raw(self._journal, current)
        return current

    def _admitted(self, action, current, revision, etag=None):
        if self._stopped:
            raise ObservationRequired('CCRD write action stopped; diagnose separately, do not replay')
        _require(self._admit(action, current, approvals=self._approvals, revision=revision,
                             pointer_etag=self._parent_tag if etag is None else etag) is True,
                 'CCRD fresh execution/approval and writer/GC admission refused')

    def _journal_write(self, method, /, *args, **kwargs):
        try:
            return method(self._journal, *args, **kwargs)
        except BaseException:
            # The journal may already have dispatched an immutable PUT or
            # head CAS. Do not turn an exception or cancellation into a loop.
            self._stopped = True
            raise

    def _selected(self, revision, side):
        _require(self._state() == (revision, 'RUNNING', revision), 'CCRD Space main or runtime differs from exact phase')
        for path, expected in ((space.ACTIVATION, self._index[side]), (space.RAW_ACTIVATION, self._raw[side])):
            raw = self._reads.space_file(revision, path, len(expected))
            _require(type(raw) is bytes and raw == expected, 'CCRD Space selector differs: ' + path)
        space._ocr_disabled(self._reads.api, revision, get=self._get, raw_mode=True)
        _require(self._state() == (revision, 'RUNNING', revision), 'CCRD Space changed during phase check')

    def _boundary(self, revision, side, pointer_side, etag):
        self._tag(pointer_side, etag)
        self._roots()
        self._selected(revision, side)
        self._tag(pointer_side, etag)

    def _guard(self, action, current, revision, side, *, pointer_side='parent', etag=None):
        expected = self._parent_tag if pointer_side == 'parent' else strong_etag(etag)

        def check():
            # Whole-body closure was streamed at action entry under exclusion.
            # Re-read its small immutable roots, selectors, runtime and exact
            # pointer before each write. This is not a substitute for exclusion.
            self._admitted(action, current, revision, expected)
            self._boundary(revision, side, pointer_side, expected)
        return check

    def _live(self, revision, side, *, pointer_side='parent', etag=None):
        expected = tx.raw_side(self._intent, side)
        self._boundary(revision, side, pointer_side, etag)
        activated = activation.observe(self._reads.api, generation=expected['generation'],
                                       manifest_sha256=expected['index_manifest_sha256'], get=self._get)
        consumed = consumer.observe_raw(expected_generation=expected['generation'],
                                        expected_raw_activation_sha256=expected['raw_activation_sha256'],
                                        expected_index_manifest_sha256=expected['index_manifest_sha256'],
                                        expected_base_metadata_sha256=expected['base_metadata_sha256'],
                                        expected_text=expected['cw0'], get=self._reads.consumer_get)
        tx.verify_raw_evidence(self._intent, side, revision, activated, consumed)
        self._boundary(revision, side, pointer_side, etag)
        return activated, consumed

    def _space_observed(self, status, revision=None):
        observed = recovery.observe(self._plan, api=self._reads.api, get=self._get, exact_diff=self._reads.exact_diff)
        _require(observed['status'] == status and (revision is None or observed['revision'] == revision),
                 'CCRD exact Space revision does not match the admitted phase')
        return observed

    def _source(self):
        manifests._source_check(self._candidate_plan, self._reads.capture())

    def prepare(self, *, previous: tx.Current | None, bootstrap_anchor: BootstrapAnchor | None = None) -> tx.Current:
        """Open an exact approved raw intent from an audited terminal or true absence."""
        self._admitted('prepare', previous, self._parent)
        draft = tx.raw_draft(self._intent_raw, transaction=self._approvals.transaction, previous=previous)
        a = self._approvals
        stage = lineage.Stage(self._binding_raw, a.binding_sha256, self._description, a.description_sha256,
                              a.base_manifest_sha256, self._base_cw0, self._closure())
        reads = lineage.Reads(self._state, self._reads.space_file, self._pointer.read_for_update, self._reads.immutable)
        anchor = self._intent['bootstrap_receipt_sha256']
        if anchor is not None:
            _require(type(bootstrap_anchor) is BootstrapAnchor and bootstrap_anchor.approved_receipt_sha256 == anchor,
                     'CCRD first raw intent lacks its independently approved bootstrap receipt')
            proof = lineage.verify_first(stage, reads=reads, prepared=bootstrap_anchor.prepared,
                                         plan_raw=bootstrap_anchor.plan_raw, approved_plan_sha256=bootstrap_anchor.approved_plan_sha256,
                                         receipt_raw=bootstrap_anchor.receipt_raw, approved_receipt_sha256=anchor,
                                         journal_store=self._journal, legacy_terminal=previous)
        else:
            _require(bootstrap_anchor is None and type(previous) is tx.Current,
                     'CCRD raw successor requires its independently trusted raw terminal')
            current = tx.load_raw(self._journal)
            _require(current == previous, 'CCRD exact predecessor journal differs')
            tx.audit_raw(self._journal, current)
            record = current.record
            prior = self._journal.read_intent(tx._intent_key(record['transaction'], record['durable_intent_sha256']))
            proof = lineage.verify_next(stage, reads=reads, checkpoint=current, prior_intent=prior, next_record=draft,
                                        next_intent=self._intent_raw, read_current=lambda: tx.load_raw(self._journal))
        _require(proof.pointer_etag == self._parent_tag, 'CCRD approved intent ETag differs from exact lineage')
        self._space_observed('parent', self._parent)
        self._source()
        self._live(self._parent, 'parent')
        return self._journal_write(tx.begin_raw, previous=previous, proposed_record=draft, intent=self._intent_raw,
                                   before_write=self._guard('prepare', previous, self._parent, 'parent'))

    def start_space(self, current):
        current = self._active(current, 'prepared')
        action = 'start-space'
        self._admitted(action, current, self._parent)
        self._verify_closure()
        self._space_observed('parent', self._parent)
        self._source()
        self._live(self._parent, 'parent')
        return self._journal_write(tx.advance_raw, current, 'space-intent',
                                   before_write=self._guard(action, current, self._parent, 'parent'))

    def _dispatch_space(self, current, *, action, operation, parent, side, changes):
        claimed = self._journal_write(tx.claim_raw_write, current, operation=operation,
                                      before_write=self._guard(action, current, parent, side))
        # The payload was snapshotted before the claim. Recheck consumer and
        # source after the claim, then bind dispatch to that very claim.
        try:
            if operation == 'space':
                self._source()
            self._live(parent, side)
            self._guard(action, claimed, parent, side)()
            tx.check_raw_write_claim(self._journal, claimed, operation=operation)
        except BaseException:
            self._stopped = True
            raise
        self._stopped = True
        try:
            revision = self._commit_space_once(parent_revision=parent, changes=changes)
            if (type(revision) is not str or not tx.REV.fullmatch(revision) or revision in (parent, self._parent)
                    or self._reads.api.space_info(space.SPACE, timeout=20).sha != revision):
                raise ValueError('unconfirmed Space commit')
        except Exception:
            raise ObservationRequired('CCRD Space dispatch not confirmed; inspect its claim, do not replay') from None
        self._stopped = False
        return SpaceDispatch(claimed, revision)

    def dispatch_space(self, current, *, candidate_root: Path, new_text: bytes):
        current = self._active(current, 'space-intent')
        action = 'dispatch-space'
        self._admitted(action, current, self._parent)
        changes = space._local_changes(self._plan, candidate_root, new_text)
        self._verify_closure()
        self._space_observed('parent', self._parent)
        self._source()
        self._live(self._parent, 'parent')
        return self._dispatch_space(current, action=action, operation='space', parent=self._parent,
                                    side='parent', changes=changes)

    def inspect_space(self, current):
        """Diagnostic only. Parent visibility does not resolve a claimed dispatch."""
        current = self._active(current, 'space-intent', 'space-claimed')
        observed = recovery.observe(self._plan, api=self._reads.api, get=self._get, exact_diff=self._reads.exact_diff)
        self._tag('parent')
        self._active(current, current.record['state'])
        return observed

    def record_space(self, current, *, revision: str):
        current = self._active(current, 'space-claimed')
        _require(type(revision) is str and tx.REV.fullmatch(revision), 'CCRD recording requires an exact admitted child SHA')
        action = 'record-space'
        self._admitted(action, current, revision)
        self._verify_closure()
        observed = self._space_observed('candidate', revision)
        self._source()
        activated, consumed = self._live(revision, 'child')
        evidence = canonical({'version': 2, 'kind': 'ccrd-activation-evidence', 'revision': revision,
                              'generation': self._plan['candidate_generation'],
                              'manifest_sha256': self._plan['candidate_manifest_sha256'],
                              'space_plan_sha256': self._plan['plan_sha256'], 'consumer_verified': True,
                              'activation_verified': True, 'recovery': observed, 'activation': activated, 'consumer': consumed})
        return self._journal_write(tx.advance_raw, current, 'space-verified', space_revision=revision, evidence=evidence,
                                   before_write=self._guard(action, current, revision, 'child'))

    def _candidate_live(self, current, action, *, pointer_side='parent', etag=None):
        revision = current.record['space_revision']
        self._admitted(action, current, revision, etag)
        self._verify_closure()
        self._space_observed('candidate', revision)
        self._source()
        self._live(revision, 'child', pointer_side=pointer_side, etag=etag)
        return self._guard(action, current, revision, 'child', pointer_side=pointer_side, etag=etag)

    def start_pointer(self, current):
        current = self._active(current, 'space-verified')
        return self._journal_write(tx.advance_raw, current, 'pointer-intent',
                                   before_write=self._candidate_live(current, 'start-pointer'))

    def dispatch_pointer(self, current) -> tx.Current:
        current = self._active(current, 'pointer-intent')
        action = 'dispatch-pointer'
        claimed = self._journal_write(tx.claim_raw_write, current, operation='pointer',
                                      before_write=self._candidate_live(current, action))
        revision = claimed.record['space_revision']
        try:
            self._source()
            self._live(revision, 'child')
            self._guard(action, claimed, revision, 'child')()
            tx.check_raw_write_claim(self._journal, claimed, operation='pointer')
        except BaseException:
            self._stopped = True
            raise
        self._stopped = True
        try:
            ack = self._pointer.compare_and_swap(raw=self._pointer_bytes['child'], expected_etag=self._parent_tag)
            if ack is not None:
                raise ValueError('unconfirmed pointer ACK')
        except Exception:
            # Even an exact matching readback does not complete this action.
            try:
                self._pointer.read_for_update()
            except Exception:
                pass
            raise ObservationRequired('CCRD pointer dispatch not confirmed; inspect its claim, do not replay') from None
        try:
            self._tag('child')
        except Exception:
            raise ObservationRequired('CCRD pointer readback not confirmed; inspect its claim, do not replay') from None
        self._stopped = False
        return claimed

    def inspect_pointer(self, current):
        current = self._active(current, 'pointer-intent', 'pointer-claimed', 'pointer-verified')
        raw, etag = self._pointer.read_for_update()
        etag = strong_etag(etag)
        if type(raw) is bytes and raw == self._pointer_bytes['parent'] and etag == self._parent_tag:
            status = 'parent'
        elif type(raw) is bytes and raw == self._pointer_bytes['child'] and etag != self._parent_tag:
            status = 'candidate'
        else:
            raise ValueError('CCRD pointer is foreign or its exact ETag drifted')
        self._active(current, current.record['state'])
        return {'status': status, 'etag': etag}

    def record_pointer(self, current, *, etag: str):
        current = self._active(current, 'pointer-claimed')
        etag = self._tag('child', strong_etag(etag))
        return self._journal_write(tx.advance_raw, current, 'pointer-verified', pointer_etag=etag,
                                   before_write=self._candidate_live(current, 'record-pointer', pointer_side='child', etag=etag))

    def _terminal_readback(self, current, revision, side, pointer_side, etag):
        self._stopped = True
        self._live(revision, side, pointer_side=pointer_side, etag=etag)
        result = self._active(current, current.record['state'])
        self._stopped = False
        return result

    def complete(self, current):
        current = self._active(current, 'pointer-verified')
        etag = current.record['pointer_etag']
        result = self._journal_write(tx.advance_raw, current, 'complete',
                                     before_write=self._candidate_live(current, 'complete', pointer_side='child', etag=etag))
        return self._terminal_readback(result, current.record['space_revision'], 'child', 'child', etag)

    def _restore_observed(self, current, *, status=None):
        record = current.record
        result = restore.observe(self._plan, candidate_revision=record['space_revision'],
                                 claimed=record['state'] == 'rollback-claimed', api=self._reads.api,
                                 get=self._get, exact_diff=self._reads.exact_diff)
        _require(status is None or result['status'] == status, 'CCRD exact pre-pointer restore case differs')
        return result

    def start_restore(self, current):
        current = self._active(current, 'space-intent', 'space-verified', 'pointer-intent')
        action = 'start-restore'
        candidate = current.record['space_revision']
        revision, side = (candidate, 'child') if candidate is not None else (self._parent, 'parent')
        self._admitted(action, current, revision)
        self._verify_closure()
        self._restore_observed(current, status='candidate' if side == 'child' else 'parent')
        self._live(revision, side)
        return self._journal_write(tx.advance_raw, current, 'rollback-intent',
                                   before_write=self._guard(action, current, revision, side))

    def dispatch_restore(self, current):
        current = self._active(current, 'rollback-intent')
        revision = current.record['space_revision']
        _require(revision is not None, 'CCRD restore of untouched Space needs no commit')
        action = 'dispatch-restore'
        self._admitted(action, current, revision)
        self._verify_closure()
        changes = restore.read_parent(self._plan, get=self._get)
        self._restore_observed(current, status='candidate')
        self._live(revision, 'child')
        return self._dispatch_space(current, action=action, operation='rollback', parent=revision,
                                    side='child', changes=changes)

    def inspect_restore(self, current):
        current = self._active(current, 'rollback-intent', 'rollback-claimed')
        result = self._restore_observed(current)
        self._tag('parent')
        self._active(current, current.record['state'])
        return result

    def record_restore(self, current, *, revision: str):
        current = self._active(current, 'rollback-intent', 'rollback-claimed')
        _require(type(revision) is str and tx.REV.fullmatch(revision), 'CCRD recording requires an exact admitted restore SHA')
        action = 'record-restore'
        changed = current.record['space_revision'] is not None
        _require(not changed or current.record['state'] == 'rollback-claimed', 'CCRD restored child requires a durable claim')
        self._admitted(action, current, revision)
        self._verify_closure()
        observed = self._restore_observed(current, status='restored-child' if changed else 'parent')
        _require(observed['revision'] == revision, 'CCRD restore revision differs from the admitted SHA')
        activated, consumed = self._live(revision, 'parent')
        evidence = canonical({'version': 2, 'kind': 'ccrd-rollback-evidence', 'revision': revision,
                              'parent_sha256': self._plan['parent_pointer_sha256'],
                              'candidate_generation': self._plan['candidate_generation'],
                              'space_plan_sha256': self._plan['plan_sha256'], 'pointer_etag': self._parent_tag,
                              'consumer_parent_verified': True, 'activation_parent_verified': True,
                              'pointer_parent_verified': True, 'activation': activated, 'consumer': consumed, 'recovery': observed})
        result = self._journal_write(tx.advance_raw, current, 'rolled-back', space_revision=revision, evidence=evidence,
                                     before_write=self._guard(action, current, revision, 'parent'))
        return self._terminal_readback(result, revision, 'parent', 'parent', self._parent_tag)
