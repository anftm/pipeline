"""Index-preserving first raw cutover. Separate from the CW:0 journal.

These steps require independently approved inputs, trusted transports and
actual coordination of Space, bucket and GC writers. Neither a pin nor a
matching pointer and ETag is an external fence. Keep the pin on all outcomes.
After a dispatch attempt, observe only; the old large checkout is not a rollback.
"""
from __future__ import annotations

from dataclasses import dataclass
import re

try:
    from . import ccrd_activation_recovery as recovery
    from . import ccrd_consumer_inspection as consumer
    from . import ccrd_lifecycle as lifecycle
    from . import ccrd_raw_release as release
    from . import ccrd_raw_staging_pin as pin
    from . import ccrd_raw_stage_store as transport
    from . import ccrd_space_activation as space
    from .reader_page_cas import strong_etag
except ImportError:
    import ccrd_activation_recovery as recovery
    import ccrd_consumer_inspection as consumer
    import ccrd_lifecycle as lifecycle
    import ccrd_raw_release as release
    import ccrd_raw_staging_pin as pin
    import ccrd_raw_stage_store as transport
    import ccrd_space_activation as space
    from reader_page_cas import strong_etag

RAW_PATH = 'data/raw-release.json'
MAX_PLAN = 16 * 1024
MAX_FILES = 20_000
PLAN_KIND = 'ccrd-raw-bootstrap-plan'
RECEIPT_KIND = 'ccrd-raw-bootstrap-receipt'
TREE_FIELDS = ('parent_revision', 'revision', 'tree', 'files')


class ObservationRequired(RuntimeError):
    """Space write outcome is not established; do not dispatch again."""


@dataclass(frozen=True)
class Prepared:
    index_activation: bytes
    index_manifest: bytes
    raw_activation: bytes
    identities: release.VerifiedRelease
    pin_path: str
    pin_bytes: bytes
    members: tuple[tuple[str, int, str, str], ...]
    artifacts: tuple[tuple[str, bytes], ...]

    def store(self, *, s3=None):
        refs = [{'bucket': lifecycle.BUCKET, 'path': path, 'bytes': size, 'sha256': sha, 'role': role}
                for path, size, sha, role in self.members]
        return transport.S3Store(pin_path=self.pin_path, pin_bytes=self.pin_bytes, refs=refs,
                                 artifacts=self.artifacts, store=s3)


def _require(ok, message):
    if not ok:
        raise ValueError(message)


def _identity(raw):
    return {'bytes': len(raw), 'sha256': lifecycle.digest(raw)}


def prepare(*, index_activation, index_manifest, raw_activation, archive, manifest, base_metadata,
            trusted_index_activation_sha256, trusted_index_manifest_sha256,
            approved_bootstrap_activation_sha256, trusted_base_manifest_sha256, base_cw0, overlay=None):
    """Verify local artifacts against external approvals, not the live pointer."""
    approvals = dict(trusted_index_activation_sha256=trusted_index_activation_sha256,
                     trusted_index_manifest_sha256=trusted_index_manifest_sha256,
                     approved_bootstrap_activation_sha256=approved_bootstrap_activation_sha256,
                     trusted_base_manifest_sha256=trusted_base_manifest_sha256, base_cw0=base_cw0)
    key, value = pin.make_bootstrap(incumbent_index_activation=index_activation,
                                   incumbent_index_manifest=index_manifest,
                                   bootstrap_raw_activation=raw_activation, **approvals)
    refs = pin.bootstrap_references(value, path=key, **approvals)
    verified = release.verify_release(raw_activation, index_activation=index_activation,
                                      index_manifest=index_manifest, archive=archive, manifest=manifest,
                                      base_metadata=base_metadata, trusted_manifest_sha256=trusted_base_manifest_sha256,
                                      overlay=overlay)
    # An overlay does not establish the separately approved identity of the
    # baseline original; bind the base identity even when it is not selected.
    _require(release._manifest(manifest)[1] == base_cw0, 'CCRD approved base CW:0 differs from verified manifest')
    raw = release.decode_release(raw_activation)
    inputs = {'archive': archive, 'manifest': manifest, 'base_metadata': base_metadata, 'overlay': overlay}
    artifacts = tuple((raw[field]['path'], data) for field, data in inputs.items() if data is not None)
    members = tuple((ref['path'], ref['bytes'], ref['sha256'], ref['role']) for ref in refs)
    return Prepared(index_activation, index_manifest, raw_activation, verified, key, value, members, artifacts)


def make_plan(prepared: Prepared, *, parent_revision: str, revision: str, tree: str, files: int,
              pointer_etag: str) -> bytes:
    """Bind the prebuilt exact direct child and the incumbent CAS evidence."""
    _require(all(type(x) is str and re.fullmatch(r'[0-9a-f]{40}', x) for x in (parent_revision, revision, tree))
             and parent_revision != revision and type(files) is int and 2 <= files <= MAX_FILES,
             'invalid exact compact CCRD candidate identity')
    return lifecycle.canonical({'version': 1, 'kind': PLAN_KIND, 'space': space.SPACE,
                                'parent_revision': parent_revision, 'revision': revision, 'tree': tree,
                                'files': files, 'pointer_etag': strong_etag(pointer_etag),
                                'pin': {'path': prepared.pin_path, **_identity(prepared.pin_bytes)},
                                'index_manifest_sha256': prepared.identities.index_manifest_sha256,
                                'index_activation_sha256': lifecycle.digest(prepared.index_activation),
                                'raw_activation_sha256': prepared.identities.release_sha256,
                                'base_metadata_sha256': prepared.identities.base_metadata_sha256,
                                'generation': prepared.identities.index_generation,
                                'cw0': {'bytes': prepared.identities.cw0_bytes,
                                        'sha256': prepared.identities.cw0_sha256}})


def _plan(prepared, raw, expected_sha256):
    lifecycle.sha(expected_sha256)
    _require(type(raw) is bytes and 0 < len(raw) <= MAX_PLAN and lifecycle.digest(raw) == expected_sha256,
             'CCRD compact cutover plan differs from exact approval')
    value = release._json(raw, 'bootstrap cutover plan')
    _require(type(value) is dict and all(k in value for k in (*TREE_FIELDS, 'pointer_etag')),
             'invalid compact CCRD cutover plan')
    _require(make_plan(prepared, **{k: value[k] for k in (*TREE_FIELDS, 'pointer_etag')}) == raw,
             'CCRD compact cutover plan is not canonical or its inputs differ')
    return value


def _pointer(store, prepared, plan):
    observed, etag = store.read_for_update()
    _require(observed == prepared.index_manifest and strong_etag(etag) == plan['pointer_etag'],
             'CCRD incumbent pointer bytes or ETag changed')


def _paths(hub, prepared, revision):
    _require(hub.read_exact(revision, space.ACTIVATION, len(prepared.index_activation)) == prepared.index_activation,
             'CCRD exact index activation differs')
    _require(hub.read_exact(revision, RAW_PATH, len(prepared.raw_activation)) == prepared.raw_activation,
             'CCRD exact raw activation differs')


def _tree(git, plan):
    actual = git.tree_identity(plan['revision'])
    _require(type(actual) is dict and type(actual.get('files')) is int
             and actual == {key: plan[key] for key in TREE_FIELDS}, 'CCRD exact compact Git identity differs')


def _incumbent(hub, pointer_store, prepared, plan):
    parent = plan['parent_revision']
    _pointer(pointer_store, prepared, plan)
    _require(hub.head() == parent and hub.runtime() == ('RUNNING', parent), 'CCRD incumbent Space revision changed')
    _require(hub.raw_absent(parent) is True and hub.ocr_disabled(parent) is True,
             'CCRD incumbent raw absence or disabled OCR not authenticated')
    _require(hub.read_exact(parent, space.ACTIVATION, len(prepared.index_activation)) == prepared.index_activation,
             'CCRD incumbent index activation differs')
    _require(hub.head() == parent and hub.runtime() == ('RUNNING', parent), 'CCRD incumbent Space changed on readback')
    _pointer(pointer_store, prepared, plan)


def _require_pin(store, prepared):
    _require(store.read_pin() == prepared.pin_bytes, 'CCRD compact cutover requires the exact retained pin')


def _closure(store, prepared):
    _require_pin(store, prepared)
    for path, size, sha, _role in prepared.members:
        _require(store.inspect(path) == {'bytes': size, 'sha256': sha}, 'CCRD bootstrap closure incomplete: ' + path)
    _require_pin(store, prepared)


def stage(prepared, plan_raw, *, approved_plan_sha256, git, hub, pointer_store, store, check_writers):
    """First create/read back the root, then the approved raw members, then check all refs.

    ``git`` reads the independently checked local direct child. ``hub`` must
    authenticate the exact Space reads and distinguish absence from unreadability.
    A successful result is only staging, not readiness or authorization to cut over.
    An unconfirmed create stops this invocation even when exact bytes were read
    back. Keep the pin and reconcile with read-only observations; do not replay.
    """
    plan = _plan(prepared, plan_raw, approved_plan_sha256)
    _tree(git, plan)
    _paths(git, prepared, plan['revision'])
    index_ref = release.decode_release(prepared.raw_activation)['index_activation']
    _require(store.inspect(index_ref['path']) == _identity(prepared.index_manifest),
             'CCRD exact incumbent immutable manifest missing or different')

    def guard():
        _require(check_writers() is True, 'CCRD actual writer/GC checks refused bootstrap staging')
        _incumbent(hub, pointer_store, prepared, plan)

    guard()
    pin_result = transport._check_create_result(prepared.pin_path, store.create_pin(before_create=guard))
    _require_pin(store, prepared)
    outcomes = {}
    for path, _ in prepared.artifacts:
        _require_pin(store, prepared)
        outcomes[path] = transport._check_create_result(path, store.create_object(path, before_create=guard))
    _closure(store, prepared)
    guard()
    return {'kind': 'ccrd-raw-bootstrap-staged', 'plan_sha256': approved_plan_sha256,
            'pin': plan['pin'], 'pin_result': pin_result, 'raw_objects': outcomes,
            'members_verified': len(prepared.members), 'pointer_written': False, 'space_written': False}


def apply_once(prepared, plan_raw, *, approved_plan_sha256, git, hub, pointer_store, store,
               check_writers, claim_once, promote):
    """Dispatch exactly one externally guarded direct-child cutover.

    ``claim_once`` must durably reserve this approved plan once across processes,
    not just check a status or use a disposable CI file. ``promote`` must enforce
    expected-parent and exact-child (no other refs, retry, or pointer writes).
    An uncertain or failed dispatch must only be observed, not reapplied here.
    """
    plan = _plan(prepared, plan_raw, approved_plan_sha256)
    _tree(git, plan)
    _paths(git, prepared, plan['revision'])
    _closure(store, prepared)
    _require(check_writers() is True, 'CCRD actual writer/GC checks refused cutover')
    _incumbent(hub, pointer_store, prepared, plan)
    _require_pin(store, prepared)
    _claim(claim_once, approved_plan_sha256)
    _incumbent(hub, pointer_store, prepared, plan)
    _require_pin(store, prepared)
    _require(check_writers() is True, 'CCRD actual writer/GC checks no longer permit cutover')
    sent = _dispatch(plan, promote, hub)
    return {'kind': 'ccrd-raw-bootstrap-dispatched', 'plan_sha256': approved_plan_sha256,
            'revision': sent, 'runtime_verified': False, 'pointer_written': False}


def _claim(claim_once, approved_sha256):
    try:
        claimed = claim_once(approved_sha256)
    except Exception:
        raise ObservationRequired('CCRD dispatch claim not confirmed; inspect without replay') from None
    _require(claimed is True, 'CCRD exact cutover mutation already claimed or unconfirmed')


def _dispatch(plan, promote, hub):
    try:
        sent = promote(parent_revision=plan['parent_revision'], revision=plan['revision'])
        if sent == plan['revision'] and hub.head() == sent:
            return sent
    except Exception:
        pass  # The request may already have landed; suppress transport/credential details.
    raise ObservationRequired('CCRD cutover dispatch not confirmed; inspect without replay')


def _receipt(plan, plan_sha256):
    return lifecycle.canonical({**plan, 'kind': RECEIPT_KIND, 'plan_sha256': plan_sha256})


def _readback(prepared, plan, *, head, hub, pointer_store, store, get_consumer):
    _require(head == plan['revision'], 'CCRD cutover main is neither the incumbent nor the approved exact child')
    _tree(hub, plan)
    _paths(hub, prepared, head)
    _require(hub.ocr_disabled(head) is True, 'CCRD cutover OCR scope differs')
    stage_name, runtime = hub.runtime()
    if stage_name in {'BUILDING', 'RUNNING_BUILDING', 'APP_STARTING', 'RUNNING_APP_STARTING'} \
            and runtime in {None, plan['parent_revision'], head}:
        raise recovery.RuntimePending('exact compact CCRD candidate is still deploying')
    _require(stage_name == 'RUNNING' and runtime == head, 'CCRD cutover runtime is not the approved exact child')
    _closure(store, prepared)
    _pointer(pointer_store, prepared, plan)
    _require(hub.head() == head and hub.runtime() == ('RUNNING', head), 'CCRD child changed before consumer inspection')
    consumer.observe_raw(expected_generation=plan['generation'], expected_text=plan['cw0'],
                         expected_raw_activation_sha256=plan['raw_activation_sha256'],
                         expected_index_manifest_sha256=plan['index_manifest_sha256'],
                         expected_base_metadata_sha256=plan['base_metadata_sha256'], get=get_consumer)
    _require(hub.head() == head and hub.runtime() == ('RUNNING', head) and hub.ocr_disabled(head) is True,
             'CCRD cutover revision, runtime or OCR changed during public readback')
    _require_pin(store, prepared)
    _pointer(pointer_store, prepared, plan)


def observe(prepared, plan_raw, *, approved_plan_sha256, hub, pointer_store, store, get_consumer=consumer.get_bytes):
    """Observe only; None is still the incumbent, not proof no request can land."""
    plan = _plan(prepared, plan_raw, approved_plan_sha256)
    _pointer(pointer_store, prepared, plan)
    head = hub.head()
    if head == plan['parent_revision']:
        _incumbent(hub, pointer_store, prepared, plan)
        return None
    _readback(prepared, plan, head=head, hub=hub, pointer_store=pointer_store, store=store, get_consumer=get_consumer)
    return _receipt(plan, approved_plan_sha256)


def read_receipt(raw, *, approved_receipt_sha256, prepared, plan_raw, approved_plan_sha256):
    """Read externally approved bootstrap acceptance, not self-approved bucket data."""
    plan = _plan(prepared, plan_raw, approved_plan_sha256)
    lifecycle.sha(approved_receipt_sha256)
    _require(type(raw) is bytes and 0 < len(raw) <= MAX_PLAN and lifecycle.digest(raw) == approved_receipt_sha256
             and raw == _receipt(plan, approved_plan_sha256), 'CCRD bootstrap receipt differs from approved plan')
    return release._json(raw, 'bootstrap cutover receipt')
