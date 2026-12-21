#!/usr/bin/env python3
"""Collect unreferenced objects in the two Reader-owned buckets during maintenance."""
from __future__ import annotations

import argparse
from contextlib import ExitStack
import gzip
import hashlib
import io
import json
import os
import re
import time
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

try:
    from . import reader_gc_graph as graph, reader_lifecycle as lifecycle, reader_gc_retirement as retirement
    from .reader_bucket_store import HubBucketStore, retry_s3
    from .reader_gc_fence import GitHubProducerFence, assert_collector_context
    from .reader_gc_stream import HashingReader
    from . import reader_catalog_wire as catalog_wire
    from . import reader_gc_chm_window
    from .publish_reader_v3 import current, project_sidecar, observe_consumer
except ImportError:
    import reader_gc_graph as graph
    import reader_lifecycle as lifecycle
    import reader_gc_retirement as retirement
    from reader_bucket_store import HubBucketStore, retry_s3
    from reader_gc_fence import GitHubProducerFence, assert_collector_context
    from reader_gc_stream import HashingReader
    import reader_catalog_wire as catalog_wire
    import reader_gc_chm_window
    from publish_reader_v3 import current, project_sidecar, observe_consumer


ASSETS = graph.READER_ASSETS_BUCKET
CATALOG = "reader-index/reader_catalog.json"
SIDECAR = "reader-index/reader_assets.json.gz"
CONSUMERS = "reader-index/reader_gc_consumers.json"
# Only the legacy full-object snapshot API needs a whole-document decode.
MAX_FULL_SNAPSHOT_CATALOG_BYTES = 64 * 1024 * 1024
MAX_CONTROL_BYTES = 32 * 1024 * 1024  # retained metadata, not total catalog size
MAX_ORPHAN_SNAPSHOT_BYTES = 64 * 1024 * 1024
ORPHAN_SNAPSHOT = re.compile(r"reader-index/snapshots/([0-9a-f]{64})/reader_assets\.json\.gz\Z")


ACKNOWLEDGMENTS = "reader-index/reader_gc_acknowledgments.json"
# Only known generated payload/manifest layouts. Do not infer disposability
# from broad mixed-purpose roots such as objects/, native/, or derived/.
SCHEDULED_DERIVATIVE = re.compile(
    r'pages/image/(?:jpg|jpeg|png|bmp|webp|gif|tif|tiff)/[0-9a-f]{64}/'
    r'(?:document\.(?:webp|avif)|page-manifest\.json|pages/page-[0-9]{6}\.webp)'
    r'|chapters/ebook/(?:epub|mobi|azw3|fb2)/[0-9a-f]{64}/[0-9a-f]{16}/'
    r'(?:chapter-manifest\.json|epub-search-index\.json\.gz|chapters/chapter-[0-9]{4,}\.xhtml)'
    r'|documents/(?:web/(?:html|htm|mht|mhtml)/[0-9a-f]{64}/(?:document\.html|document-manifest\.json)'
    r'|spreadsheet/(?:xls|xlsx|csv|ods)/[0-9a-f]{64}/(?:document\.html|worksheet-manifest\.json))'
)
PATH_PREFIX = re.compile(
    r'[a-z0-9][a-z0-9._-]*(?:/[a-z0-9][a-z0-9._-]*)*/'
)


def validate_path_prefix(value):
    if (not isinstance(value, str) or len(value) > 256
            or (value and not PATH_PREFIX.fullmatch(value))):
        raise ValueError('path prefix must be a normalized relative directory ending in /')
    return value


def catalog_acknowledged(store, identity):
    """Whether both deployments were proven against this exact base generation.

    The publishing workflow writes one receipt after it verifies both deployed
    projections, because the 2 GB canonical catalog never had working ``acks``.
    A missing or stale receipt keeps every generation.
    """
    if identity.get('redirect_sidecar_pending'):
        return False, 'sidecar-reconciliation-pending'
    try:
        receipt = json.loads(store.read_bytes(ASSETS, ACKNOWLEDGMENTS))
    except FileNotFoundError:
        return False, "no-acknowledgment-receipt"
    current = receipt.get("current") or {}
    if (receipt.get("version") != 1 or receipt.get("kind") != "reader-gc-acknowledgments"
            or current.get("generation") != identity["current"]
            or current.get("sidecar_sha256") != identity.get("bound_sidecar_sha256")
            or current.get("catalog_sha256") != identity["digest"]):
        return False, "stale-acknowledgment-receipt"
    return True, "workflow-receipt"


def _verify_ccrd_withdrawal(store, bucket, pointer, pointer_raw, status):
    try:
        receipt_raw = store.read_bytes(bucket, 'control/ocr-consumer.json')
    except FileNotFoundError as error:
        raise ValueError('CCRD OCR withdrawal receipt is missing') from error
    receipt = json.loads(receipt_raw)
    graph.ccrd_lifecycle.references(receipt, 'control/ocr-consumer.json')
    if (receipt.get('status') != 'consumer-withdrawn'
            or receipt.get('previous_generation') != pointer['generation']
            or receipt.get('pointer_sha256') != hashlib.sha256(pointer_raw).hexdigest()
            or receipt.get('resources') != []
            or not {'CCRD', 'CW', 'RMRB', 'PLA'} <= set(status.get('loaded_sources', []))
            or (status.get('bucket') or {}).get('generation') != receipt.get('base_generation')):
        raise ValueError('CCRD OCR withdrawal receipt is stale or incomplete')
    if store.read_bytes(bucket, 'control/ocr-consumer.json') != receipt_raw:
        raise RuntimeError('CCRD OCR consumer receipt changed during acceptance')


def observe_ccrd_projection(store, client):
    """Reader-only deletion still requires the actual fourth-domain consumer.

    CCRD text exports retain Reader resources, so the deployed CCRD index must
    resolve the exact OCR release the bucket pointer names before any Reader
    object is deleted. A missing pointer means the domain is not in use.
    """
    bucket = graph.ccrd_lifecycle.BUCKET
    try:
        raw = store.read_bytes(bucket, 'control/ocr-current.json')
    except FileNotFoundError:
        return None
    pointer = json.loads(raw)
    graph.ccrd_lifecycle.references(pointer, 'control/ocr-current.json')
    ref = graph.ccrd_lifecycle.resource(pointer['release'])
    release_raw = store.read_bytes(ref['bucket'], ref['path'])
    if len(release_raw) != ref['bytes'] or hashlib.sha256(release_raw).hexdigest() != ref['sha256']:
        raise ValueError('CCRD consumer release checksum mismatch')
    release = json.loads(release_raw)
    graph.ccrd_lifecycle.references(release, ref['path'])
    response = client.get('https://vomebook-search.hf.space/api/index-status',
                          headers={'Cache-Control': 'no-cache'})
    response.raise_for_status()
    status = response.json()
    if release['generation'] != pointer['generation']:
        raise ValueError('CCRD current release differs from its pointer')
    if status.get('ready') is not True or not {'CCRD', 'CW'} <= set(status.get('loaded_sources', [])):
        raise ValueError('CCRD consumer is not ready with its base sources')
    withdrawn = status.get('ocr_release') is None
    if withdrawn:
        _verify_ccrd_withdrawal(store, bucket, pointer, raw, status)
    elif status.get('ocr_release') != pointer['generation']:
        # `ocr_release` is set only after the Space pinned the exact OCR
        # activation; the source list names logical OCR repositories, not a
        # literal "OCR" database.
        raise ValueError('CCRD has not loaded the exact current OCR release')
    if store.read_bytes(bucket, 'control/ocr-current.json') != raw:
        raise RuntimeError('CCRD pointer changed during consumer acceptance')
    return {'checked_url': 'https://vomebook-search.hf.space/api/index-status',
            'checked_at': lifecycle.now_iso(), 'generation': pointer['generation'], 'release': ref,
            'projection_verified': True, 'consumer_withdrawn': withdrawn}


def encode(payload):
    return (json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n").encode()


def snapshot_digest(store, bucket, path):
    if hasattr(store, "digest"):
        return store.digest(bucket, path)
    return hashlib.sha256(store.read_bytes(bucket, path)).hexdigest()


def read_catalog_stream(store, parser):
    """Run a streaming parser over the catalog without materializing it."""
    if hasattr(store, "read_graph_json"):
        return store.read_graph_json(ASSETS, CATALOG, parser=parser)
    raw = store.read_bytes(ASSETS, CATALOG)
    return parser([raw], raw.startswith(b"\x1f\x8b"))


def catalog_identity(store):
    """Digest plus the current generation identity, streamed.

    The canonical catalog can exceed 2 GB, so it is never decoded whole.
    """
    try:
        from .reader_gc_stream import catalog_identity as parser
    except ImportError:
        from reader_gc_stream import catalog_identity as parser
    payload, digest = read_catalog_stream(store, parser)
    return {**payload, "digest": digest}


def _observe_reader_projection(store, client, surface, url, base, expected, pointer):
    response = client.get(url, headers={"Cache-Control": "no-cache"})
    response.raise_for_status()
    projection = graph.decode(response.content)
    if projection.get("v") != 1 or projection.get("f") != expected.get("f"):
        raise ValueError(f"{surface} has not deployed the current complete sidecar")
    if pointer:
        receipt = observe_consumer(store, surface, client)
    else:
        receipt = {"checked_url": url, "checked_at": lifecycle.now_iso(), "projection_verified": True}
    receipt = {**receipt, "base_sidecar_sha256": hashlib.sha256(
        json.dumps(base, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
        "deployed_projection_sha256": hashlib.sha256(response.content).hexdigest()}
    return projection, receipt


def observe_projections(store, client):
    base_raw = store.read_bytes(ASSETS, SIDECAR)
    base = graph.decode(base_raw)
    identity = catalog_identity(store)
    if identity.get('redirect_sidecar_pending'):
        raise RuntimeError('sidecar reconciliation is pending; GC remains blocked')
    pointer, v3_catalog = current(store)
    expected = project_sidecar(base, v3_catalog) if pointer else base
    receipts, refs = {}, {}
    for surface, url in (("hf", "https://voiceofml-search.hf.space/api/reader-assets"),
                         ("pages", "https://vomebook.github.io/search/data/reader_assets.json.gz")):
        projection, receipts[surface] = _observe_reader_projection(
            store, client, surface, url, base, expected, pointer)
        for ref in lifecycle.sidecar_references(projection):
            refs[(ref["bucket"], ref["path"])] = ref
    ccrd = observe_ccrd_projection(store, client)
    if ccrd:
        receipts['ccrd'] = ccrd
        ref = ccrd['release']
        refs[(ref['bucket'], ref['path'])] = ref
    if store.read_bytes(ASSETS, SIDECAR) != base_raw:
        raise RuntimeError("canonical sidecar changed during consumer acceptance")
    if snapshot_digest(store, ASSETS, CATALOG) != identity["digest"]:
        raise RuntimeError("canonical catalog changed during consumer acceptance")
    if current(store)[0] != pointer:
        raise RuntimeError("v3 pointer changed during consumer acceptance")
    if identity["bound_sidecar_sha256"] != receipts["hf"]["base_sidecar_sha256"]:
        raise ValueError("catalog does not bind the current canonical sidecar")
    return identity, {"version": 1, "kind": "reader-gc-consumers", "receipts": receipts,
                      "resources": list(refs.values())}


class CatalogControlView(dict):
    """Processing/snapshot metadata, never a reference graph or a publishable catalog."""

    def __init__(self, digest, current, generations, retired):
        super().__init__(current={'generation': current}, generations=generations, retired_generations=retired)
        self.wire_digest = digest


def catalog_control_view(stream, current, digest):
    """Skip reference arrays and opaque fields without building their decoded trees."""
    wire = catalog_wire
    reader = wire._Reader(stream, 4 * 1024**3, wire.MAX_ENTRY_BYTES)
    events = reader.events()
    used = 0

    def skip():
        depth = 0
        for event, _ in events:
            depth += (event in ('start_map', 'start_array')) - (event in ('end_map', 'end_array'))
            if depth > 64:
                raise ValueError('catalog control input too deeply nested')
            if not depth:
                return
        raise ValueError('incomplete catalog control input')

    def fields(wanted):
        nonlocal used
        result = {}
        for key in wire._map(events, wire.MAX_ENTRY_BYTES):
            if key not in wanted:
                skip()
                continue
            # These are small identities/acks, not unbounded catalog entries.
            value = wire._value(events, next(events), wire.BLOCK)
            used += len(wire._catalog_json(value)) + len(key)
            if used > MAX_CONTROL_BYTES:
                raise ValueError('catalog control metadata exceeds budget')
            result[key] = value
        return result

    generations, retired = {}, {}
    actual = None
    try:
        for section in wire._map(events, wire.MAX_ENTRY_BYTES):
            if section == 'current':
                actual = fields({'generation'}).get('generation')
            elif section in ('generations', 'retired_generations'):
                for name in wire._map(events, wire.MAX_ENTRY_BYTES):
                    if section == 'retired_generations':
                        retired[name] = fields({'withdrawal_reset_id', 'replacement_acks', 'snapshot'})
                    elif name == current:
                        generations[name] = fields({'sidecar_sha256', 'published_at', 'snapshot'})
                    else:
                        skip()
                        generations[name] = {}
            else:
                skip()
        if next(events, None) is not None or actual != current or current not in generations:
            raise ValueError('catalog control generation mismatch')
    except StopIteration as error:
        raise ValueError('truncated catalog control input') from error
    return CatalogControlView(digest, current, generations, retired)


def _guard_retirement_write(store, identity, source_digest):
    if snapshot_digest(store, ASSETS, CATALOG) != source_digest:
        raise RuntimeError("catalog changed before retirement")
    if not catalog_acknowledged(store, identity)[0]:
        raise RuntimeError('acknowledgment changed before retirement')
    reader_gc_chm_window.require_clear(store)


def _write_retired_catalog(store, identity, consumers, encoded, source_digest, digest, changed, result):
    _guard_retirement_write(store, identity, source_digest)
    store.put_bytes(ASSETS, CONSUMERS, encode(consumers))
    if not changed:
        return
    _guard_retirement_write(store, identity, source_digest)
    store.put_bytes(ASSETS, CATALOG, encoded)
    if snapshot_digest(store, ASSETS, CATALOG) != digest:
        raise RuntimeError("retired catalog readback mismatch")
    result.update(catalog_written=True, catalog_sha256=digest, after_bytes=len(encoded))


def retire_catalog(store, identity, consumers, grace_days, *, apply):
    """Return only the control view for downstream planning, never a decoded reference tree."""
    if apply:
        reader_gc_chm_window.require_clear(store)
    try:
        from .reader_gc_stream import compact_catalog_stream
    except ImportError:
        from reader_gc_stream import compact_catalog_stream
    current_id = identity["current"]
    acknowledged, reason = catalog_acknowledged(store, identity)

    def build(chunks, compressed):
        return compact_catalog_stream(chunks, compressed, current=current_id,
                                      acknowledged=acknowledged, grace_days=grace_days)

    encoded, source_digest, stats = read_catalog_stream(store, build)
    if source_digest != identity["digest"]:
        raise RuntimeError("catalog changed during retirement scan")
    changed = stats["dropped"] > 0 or stats["withdrawal_acks_updated"] > 0
    planned_digest = hashlib.sha256(encoded).hexdigest() if changed else None
    digest = planned_digest if apply and acknowledged and changed else source_digest
    with io.BytesIO(encoded) as stream:
        view = catalog_control_view(stream, current_id, digest)
    result = {"apply_requested": apply, "catalog_written": False,
              "after_bytes": stats["source_bytes"],
              "dropped": stats["dropped"], "withdrawal_acks_updated": stats["withdrawal_acks_updated"],
              "after_generations": stats["kept"],
              "retired_generations": stats["retired_generations"],
              "current": current_id,
              "acknowledged": acknowledged,
              "acknowledgment_source": reason,
              "bound_sidecar_sha256": identity.get("bound_sidecar_sha256"),
              "catalog_sha256": source_digest,
              "source_catalog_sha256": source_digest}
    if changed:
        result.update(planned_digest=planned_digest, planned_bytes=len(encoded))
    if apply and acknowledged:
        _write_retired_catalog(store, identity, consumers, encoded, source_digest, digest, changed, result)
    return view, result


def _content_snapshot_path(snapshot):
    sha = snapshot.get("sha256")
    if isinstance(sha, str) and re.fullmatch(r"[0-9a-f]{64}", sha):
        return f"reader-index/snapshots/{sha}/reader_assets.json.gz"
    return None


def retired_snapshots(catalog):
    result = set()
    for generation, entry in catalog.get("retired_generations", {}).items():
        if entry.get('withdrawal_reset_id') and not lifecycle.dual_acked(entry.get('replacement_acks')):
            continue
        snapshot = entry.get("snapshot")
        if not snapshot:
            continue
        path = f"reader-index/generations/{generation}/reader_assets.json.gz"
        if (not re.fullmatch(r"[0-9a-f]{32}", generation)
                or snapshot.get("bucket") != ASSETS or snapshot.get("path") != path
                or not lifecycle.dual_acked(entry.get('replacement_acks'))):
            raise ValueError("invalid retired catalog snapshot")
        result.add(path)
        content_path = _content_snapshot_path(snapshot)
        if content_path:
            result.add(content_path)
    return result


def _retired_snapshot_inventory(store, catalog, reference_graph, targets):
    targets = {path for path in targets if (ASSETS, path) not in reference_graph.references}
    current_id = catalog["current"]["generation"]
    current_snapshot = catalog["generations"][current_id].get("snapshot")
    if not current_snapshot or current_snapshot["path"] in targets:
        raise ValueError("current catalog snapshot is not protected")
    refs = {}
    for entry in catalog.get("retired_generations", {}).values():
        snapshot = entry.get("snapshot")
        if not snapshot:
            continue
        refs[snapshot["path"]] = snapshot
        content_path = _content_snapshot_path(snapshot)
        if content_path:
            refs[content_path] = snapshot
    present, sizes = [], {}
    for path in sorted(targets):
        try:
            raw = store.read_bytes(ASSETS, path)
        except FileNotFoundError:
            continue
        ref = refs[path]
        if len(raw) != ref["bytes"] or hashlib.sha256(raw).hexdigest() != ref["sha256"]:
            raise ValueError("retired snapshot checksum mismatch")
        present.append(path)
        sizes[path] = len(raw)
    return present, sizes, current_snapshot


def _submit_retired_snapshot_batch(store, present, result, expected_digest, checkpoint, chm_guard):
    batch = {"bucket": ASSETS, "paths": present, "status": "submitted"}
    result["batches"].append(batch)
    if checkpoint:
        checkpoint(result)
    if snapshot_digest(store, ASSETS, CATALOG) != expected_digest:
        raise RuntimeError("catalog changed before snapshot deletion")
    reader_gc_chm_window.require_clear(store)
    if chm_guard:
        chm_guard(store)
    store.delete(ASSETS, present)
    batch["status"] = "accepted"
    if checkpoint:
        checkpoint(result)
    return batch


def _verify_snapshot_deletion(store, present, current_snapshot, current_raw, expected_digest):
    for path in present:
        try:
            store.read_bytes(ASSETS, path)
        except FileNotFoundError:
            continue
        raise RuntimeError("retired snapshot deletion readback still contains object")
    if store.read_bytes(ASSETS, current_snapshot["path"]) != current_raw:
        raise RuntimeError("current snapshot changed during retirement")
    if snapshot_digest(store, ASSETS, CATALOG) != expected_digest:
        raise RuntimeError("catalog changed during snapshot retirement")


def _snapshot_catalog_parser(catalog):
    def check_catalog(chunks, compressed):
        source = HashingReader(chunks)
        with ExitStack() as stack:
            wire = stack.enter_context(io.BufferedReader(source))
            decoded = stack.enter_context(gzip.GzipFile(fileobj=wire)) if compressed else wire
            if isinstance(catalog, CatalogControlView):
                actual = catalog_control_view(decoded, catalog['current']['generation'], None)
            else:
                raw = decoded.read(MAX_FULL_SNAPSHOT_CATALOG_BYTES + 1)
                if len(raw) > MAX_FULL_SNAPSHOT_CATALOG_BYTES:
                    raise ValueError('source catalog too large for full snapshot comparison')
                actual = json.loads(raw)
        digest = source.hash.hexdigest()
        if actual != catalog or (isinstance(catalog, CatalogControlView) and digest != catalog.wire_digest):
            raise RuntimeError('catalog changed before snapshot collection')
        return actual, digest
    return check_catalog


def collect_retired_snapshots(store, fence, catalog, *, apply=False, checkpoint=None, chm_guard=None):
    """Retire catalog-owned snapshots; this never authorizes content-bundle deletion."""
    if apply:
        reader_gc_chm_window.require_clear(store)
        # The source can still be huge (or gzip-compressed) after a no-op.
        # Bound the independent semantic readback, then fence by wire digest.
        # Only the freshly parsed object can authorize a target, never a caller's
        # projected dict, even if it comes with the correct public wire digest.
        catalog, expected_digest = read_catalog_stream(store, _snapshot_catalog_parser(catalog))
    else:
        expected_digest = snapshot_digest(store, ASSETS, CATALOG)
    targets = retired_snapshots(catalog)
    reference_graph = graph.ReferenceGraph(store, verify_collection_pins=True)
    scanned = reference_graph.build()
    if not scanned['graph_complete']:
        raise RuntimeError('reference graph is incomplete; snapshot deletion is blocked')
    present, sizes, current_snapshot = _retired_snapshot_inventory(store, catalog, reference_graph, targets)
    current_raw = store.read_bytes(ASSETS, current_snapshot["path"])
    if (len(current_raw) != current_snapshot["bytes"]
            or hashlib.sha256(current_raw).hexdigest() != current_snapshot["sha256"]):
        raise ValueError("current snapshot checksum mismatch")
    selected = sorted((ASSETS, path) for path in present)
    result = {"scope": "retired-catalog-snapshots", "planned_objects": len(present),
              "confirmed_deleted_objects": 0, "confirmed_deleted_bytes": 0,
              "deleted_bytes_complete": True, "applied": apply, "batches": [], 'complete': False,
              "plan_sha256": hashlib.sha256(encode(selected)).hexdigest()}
    if not apply or not present:
        result['complete'] = bool(apply)
        return result
    fence.check()
    verify_roots(store, reference_graph)
    if snapshot_digest(store, ASSETS, CATALOG) != expected_digest:
        raise RuntimeError("catalog changed before snapshot deletion")
    batch = _submit_retired_snapshot_batch(store, present, result, expected_digest, checkpoint, chm_guard)
    fence.check()
    verify_roots(store, reference_graph)
    _verify_snapshot_deletion(store, present, current_snapshot, current_raw, expected_digest)
    batch["status"] = "verified-deleted"
    result.update(confirmed_deleted_objects=len(present), confirmed_deleted_bytes=sum(sizes.values()), complete=True)
    if checkpoint:
        checkpoint(result)
    return result



def _catalog_snapshot_protection(catalog):
    protected_shas, protected_paths = set(), set()
    for group in ('generations', 'retired_generations'):
        entries = catalog.get(group) or {}
        if not isinstance(entries, dict):
            raise ValueError('invalid catalog generation map')
        for entry in entries.values():
            snapshot = entry.get('snapshot') if isinstance(entry, dict) else None
            if not isinstance(snapshot, dict):
                continue
            sha = snapshot.get('sha256')
            if isinstance(sha, str) and re.fullmatch(r'[0-9a-f]{64}', sha):
                protected_shas.add(sha)
            path = snapshot.get('path')
            if isinstance(path, str):
                protected_paths.add(path)
    protected_paths.update(retired_snapshots(catalog))
    return protected_shas, protected_paths


def _validate_orphan_snapshot(raw, path, sha):
    if hashlib.sha256(raw).hexdigest() != sha:
        raise ValueError('orphan snapshot checksum differs from its content address')
    try:
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
            body = stream.read(MAX_ORPHAN_SNAPSHOT_BYTES + 1)
    except (EOFError, OSError, ValueError) as error:
        raise ValueError('invalid orphan snapshot gzip') from error
    if len(body) > MAX_ORPHAN_SNAPSHOT_BYTES:
        raise ValueError('orphan snapshot expands beyond limit')
    try:
        value = json.loads(body)
    except (UnicodeDecodeError, ValueError) as error:
        raise ValueError('invalid orphan snapshot JSON') from error
    if not isinstance(value, dict) or value.get('v') != 1 or not isinstance(value.get('f'), dict):
        raise ValueError('invalid orphan snapshot sidecar')


def _orphan_snapshot_inventory(store, catalog, reference_graph):
    paths = sorted(store.list_files(ASSETS, ('reader-index/snapshots/',)))
    protected_shas, protected_paths = _catalog_snapshot_protection(catalog)
    present, sizes = [], {}
    for path in paths:
        match = ORPHAN_SNAPSHOT.fullmatch(path)
        if not match:
            raise ValueError('unexpected snapshot path: ' + path)
        sha = match.group(1)
        if sha in protected_shas or path in protected_paths or (ASSETS, path) in reference_graph.references:
            continue
        raw = store.read_bytes(ASSETS, path)
        _validate_orphan_snapshot(raw, path, sha)
        present.append(path)
        sizes[path] = len(raw)
    return present, sizes


def collect_orphan_snapshots(store, fence, catalog, *, apply=False, checkpoint=None, chm_guard=None):
    """Retire content-addressed sidecar snapshots unreferenced by every live root."""
    if apply:
        reader_gc_chm_window.require_clear(store)
        catalog, expected_digest = read_catalog_stream(store, _snapshot_catalog_parser(catalog))
    else:
        expected_digest = snapshot_digest(store, ASSETS, CATALOG)
    reference_graph = graph.ReferenceGraph(store, verify_collection_pins=True)
    scanned = reference_graph.build()
    if not scanned['graph_complete']:
        raise RuntimeError('reference graph is incomplete; orphan snapshot deletion is blocked')
    present, sizes = _orphan_snapshot_inventory(store, catalog, reference_graph)
    selected = sorted((ASSETS, path) for path in present)
    result = {"scope": "orphan-catalog-snapshots", "planned_objects": len(present),
              "confirmed_deleted_objects": 0, "confirmed_deleted_bytes": 0,
              "deleted_bytes_complete": True, "applied": apply, "batches": [], 'complete': False,
              "plan_sha256": hashlib.sha256(encode(selected)).hexdigest()}
    if not apply or not present:
        result['complete'] = bool(apply)
        return result
    fence.check()
    verify_roots(store, reference_graph)
    if snapshot_digest(store, ASSETS, CATALOG) != expected_digest:
        raise RuntimeError('catalog changed before orphan snapshot deletion')
    batch = {"bucket": ASSETS, "paths": present, "status": "submitted"}
    result['batches'].append(batch)
    if checkpoint:
        checkpoint(result)
    if snapshot_digest(store, ASSETS, CATALOG) != expected_digest:
        raise RuntimeError('catalog changed before orphan snapshot deletion')
    reader_gc_chm_window.require_clear(store)
    if chm_guard:
        chm_guard(store)
    store.delete(ASSETS, present)
    batch['status'] = 'accepted'
    if checkpoint:
        checkpoint(result)
    fence.check()
    verify_roots(store, reference_graph)
    for path in present:
        try:
            store.read_bytes(ASSETS, path)
        except FileNotFoundError:
            continue
        raise RuntimeError('orphan snapshot deletion readback still contains object')
    if snapshot_digest(store, ASSETS, CATALOG) != expected_digest:
        raise RuntimeError('catalog changed during orphan snapshot retirement')
    batch['status'] = 'verified-deleted'
    result.update(confirmed_deleted_objects=len(present),
                  confirmed_deleted_bytes=sum(sizes.values()), complete=True)
    if checkpoint:
        checkpoint(result)
    return result

def verify_roots(store, reference_graph, collected_roots=frozenset()):
    present_roots = set()
    for bucket, files in reference_graph.files.items():
        # A fresh root listing does not revalidate nested manifests traversed
        # by the graph. Never reuse versions from its earlier inventory as if
        # they were current pre-delete evidence.
        if hasattr(store, 'root_etags'):
            store.root_etags.pop(bucket, None)
        roots = (reference_graph.list_roots(bucket) if hasattr(reference_graph, "list_roots") else
                 {p for p in store.list_files(bucket, ("",)) if graph.is_root(p, bucket)})
        present_roots.update((bucket, path) for path in roots)
        expected = {p for p in files if graph.is_root(p, bucket)}
        retired = {p for b, p in collected_roots if b == bucket}
        if roots - retired != expected - retired:
            raise RuntimeError("root inventory changed before deletion")

    def recheck_root(item):
        ref, expected = item
        if ref in collected_roots and ref not in present_roots:
            return
        if hasattr(reference_graph, "changed"):
            changed = reference_graph.changed(ref)
            if ref in reference_graph.unreadable:
                raise RuntimeError("root unreadable before deletion")
        else:
            changed = snapshot_digest(store, *ref) != expected
        if changed:
            raise RuntimeError("root changed before deletion")

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(recheck_root, sorted(reference_graph.root_hashes.items())))


def verify_graph_documents(store, reference_graph):
    """Freshly verify every read nested dependency, not just named roots."""
    digests = getattr(reference_graph, 'loaded_digests', None)
    if not isinstance(digests, dict):
        raise RuntimeError('graph document identities are unavailable')
    nested = {ref: digest for ref, digest in digests.items() if ref not in reference_graph.root_hashes}
    by_bucket = {}
    for bucket, path in nested:
        by_bucket.setdefault(bucket, set()).add(path)
    for bucket, paths in by_bucket.items():
        if hasattr(store, 'list_exact_versions'):
            latest = store.list_exact_versions(bucket, paths)
            if set(latest) != paths:
                raise RuntimeError('nested graph document inventory changed before deletion')
            for path in paths:
                recorded = reference_graph.fingerprints.get((bucket, path))
                if (recorded != ('etag', latest[path]) or not isinstance(latest[path], str)
                        or not re.fullmatch(r'"[^"\r\n]+"', latest[path])):
                    raise RuntimeError('nested graph document version changed before deletion')
        else:
            def verify(path):
                if snapshot_digest(store, bucket, path) != nested[(bucket, path)]:
                    raise RuntimeError('nested graph document changed before deletion')
            with ThreadPoolExecutor(max_workers=8) as pool:
                list(pool.map(verify, sorted(paths)))


def validate_resume_ownership(resume):
    # Reject even absent external targets: an old journal cannot confer
    # deletion authority or count another owner's objects as reclaimed.
    if any(entry['bucket'] not in graph.READER_BUCKETS for entry in resume['targets']):
        raise ValueError('saved collection plan targets a bucket outside Reader ownership')


def s3_target_modified(store, bucket, path):
    namespace, name = store._location(bucket)
    return retry_s3(lambda: store._client(namespace).head_object(Bucket=name, Key=path)).get('LastModified')


def scheduled_candidates(reference_graph, report, retirement_roots):
    """Narrow before aging, without changing the full reference closure."""
    asset_candidates = report['buckets'][ASSETS]['candidates']
    # The graph pins siblings when walking a manifest. Guard the full receipt
    # root too, in case a consumer links directly into a nested bundle directory.
    pinned = {retirement.bundle_root(path) for bucket, path in reference_graph.references
              if bucket == ASSETS and path.startswith(('pages/image/', 'chapters/ebook/', 'documents/'))}
    return {f'{ASSETS}:{path}' for path in asset_candidates
            if SCHEDULED_DERIVATIVE.fullmatch(path) and retirement.bundle_root(path) not in pinned
            and (ASSETS, retirement.bundle_root(path)) in retirement_roots
            and (ASSETS, path) not in reference_graph.retired_roots}


def _restrict_to_retirement_roots(reference_graph, eligible, snapshots, retirement_roots):
    if retirement_roots is None:
        return eligible
    return {ref for ref in eligible if retirement.within(*ref, retirement_roots)
            or reference_graph.input_retired(ref) or ref in reference_graph.retired_roots
            or ref[0] == ASSETS and ref[1] in snapshots}


def _manual_retention(prior_state, reference_graph, report, catalog, grace_days, retirement_roots):
    state, retention = graph.plan_retention(prior_state, report, grace_days, 0)
    eligible = {tuple(key.split(':', 1)) for key in retention['past_grace_paths']}
    # Only an independently read graph catalog may supply the generation-
    # snapshot exception to managed paths. The caller may narrow it, never
    # introduce a target absent from that catalog.
    snapshots = retired_snapshots(catalog) & retired_snapshots(reference_graph.catalog)
    eligible.update((ASSETS, path) for path in snapshots if path in reference_graph.files.get(ASSETS, set())
                    and (ASSETS, path) not in reference_graph.references)
    # reader_only is retained for saved-plan compatibility. Archive/BHA and
    # CCRD stay outside the Reader deletion scope.
    excluded = {ref for ref in eligible if ref[0] not in graph.READER_BUCKETS}
    eligible -= excluded
    eligible = _restrict_to_retirement_roots(reference_graph, eligible, snapshots, retirement_roots)
    return state, eligible, snapshots, len(excluded)


def _select_targets(reference_graph, eligible, limit, resume, reader_only, path_prefix=''):
    validate_path_prefix(path_prefix)
    if path_prefix:
        eligible = {ref for ref in eligible if ref[1].startswith(path_prefix)}
    selected = sorted(eligible)[:limit] if limit else sorted(eligible)
    if not resume:
        return selected
    if resume.get('scope') == graph.SCHEDULED_SCOPE:
        raise ValueError('scheduled plans are audit-only and cannot be resumed')
    validate_resume_ownership(resume)
    previous = sorted((entry['bucket'], entry['path']) for entry in resume['targets'])
    if (resume.get('plan_sha256') != hashlib.sha256(encode(previous)).hexdigest()
            or resume.get('reader_only') != reader_only):
        raise ValueError('saved collection plan identity mismatch')
    if path_prefix and any(not path.startswith(path_prefix) for _, path in previous):
        raise ValueError('saved collection plan differs from requested path prefix')
    if any(ref[1] in reference_graph.files.get(ref[0], set()) and ref not in eligible for ref in previous):
        raise RuntimeError('a saved deletion target is no longer eligible')
    return previous


def _check_scheduled_request(*, grace_days, limit, retirement_roots, resume, reader_only, target_modified):
    if (grace_days != 1 or limit < 0 or retirement_roots is None
            or resume is not None or not reader_only or target_modified is None):
        raise ValueError('scheduled collection requires 24h grace, receipt-backed retired assets, '
                         'current object metadata and no resume')


def _observe_scheduled_targets(inspect, selected, state, observations, workers):
    # Reuploads since first_seen_at begin a fresh 24h observation.
    checked = {}
    for (bucket, path), modified in lifecycle.ordered_reads(inspect, selected, workers=workers):
        key = f'{bucket}:{path}'
        if modified > datetime.fromisoformat(state['orphans'][key]['first_seen_at']):
            state['orphans'][key]['first_seen_at'] = datetime.now(timezone.utc).isoformat()
            observations['recreated'] += 1
        else:
            checked[bucket, path] = modified
    return checked


def _collection_result(store, report, selected, excluded, *, resume, apply, reader_only,
                       scheduled, retirement_roots, path_prefix=''):
    sizes = getattr(store, 'object_sizes', {})
    target_sizes = {f'{bucket}:{path}': sizes.get((bucket, path)) for bucket, path in selected}
    if resume:
        target_sizes = {**resume.get('target_sizes', {}),
                        **{key: value for key, value in target_sizes.items() if value is not None}}
    selected_set = set(selected)
    result = {"planned_objects": len(selected), "confirmed_deleted_objects": 0,
              "confirmed_deleted_bytes": 0, "deleted_bytes_complete": True,
              "batches": [], "applied": apply, "reader_only": reader_only,
              "excluded_other_bucket_candidates": excluded,
               "targets": [{"bucket": bucket, "path": path} for bucket, path in selected],
               "target_sizes": target_sizes,
               "processing_retirements": [entry for entry in report.get('processing_retirements', [])
                    if (entry['bucket'], entry['path']) in selected_set],
                "plan_sha256": hashlib.sha256(encode(selected)).hexdigest(),
                "scope": graph.SCHEDULED_SCOPE if scheduled else (
                    'retired-assets' if retirement_roots is not None else 'unreferenced'),
                "complete": False}
    if path_prefix:
        result['path_prefix'] = path_prefix
    if resume:
        result['batches'] = [dict(entry) for entry in resume.get('batches', [])]
    return result


def _track_retention_root(store, reference_graph):
    # This collector owns the state mutation; include its new digest in the
    # root barrier instead of rejecting our own retention checkpoint.
    state_ref = (ASSETS, 'reader-index/reader_gc_state.json')
    reference_graph.files.setdefault(ASSETS, set()).add(state_ref[1])
    reference_graph.root_names.setdefault(ASSETS, set()).add(state_ref[1])
    reference_graph.references.add(state_ref)
    reference_graph.root_hashes[state_ref] = snapshot_digest(store, *state_ref)
    reference_graph.fingerprints[state_ref] = ('sha256', reference_graph.root_hashes[state_ref])


def _validate_deletion_batch(reference_graph, bucket, batch, snapshots):
    if any((bucket, p) in reference_graph.references for p in batch):
        raise RuntimeError('referenced object entered deletion batch')
    if any(not p.startswith(graph.managed_prefixes(bucket)) and not (
            bucket == ASSETS and (p in snapshots or (bucket, p) in reference_graph.retired_roots))
            for p in batch):
        raise RuntimeError('unmanaged object entered deletion batch')


def _verify_bucket_deletion(store, reference_graph, bucket, paths, target_sizes, result, state):
    remaining = store.list_files(bucket, ('',))
    retained = {p for b, p in reference_graph.references if b == bucket
                and p in reference_graph.files[bucket]}
    if not retained.issubset(remaining):
        raise RuntimeError('a retained object disappeared during collection')
    if set(paths) & remaining:
        raise RuntimeError('bucket deletion readback still contains planned objects')
    result['confirmed_deleted_objects'] += len(paths)
    result['confirmed_deleted_bytes'] += sum(target_sizes.get(f'{bucket}:{p}') or 0 for p in paths)
    result['deleted_bytes_complete'] &= all(target_sizes.get(f'{bucket}:{p}') is not None for p in paths)
    for record in result['batches']:
        if record['bucket'] == bucket:
            record['status'] = 'verified-deleted'
    for path in paths:
        state['orphans'].pop(f'{bucket}:{path}', None)


def _delete_targets(store, fence, reference_graph, selected, snapshots, state, result, *,
                    scheduled, inspect, checked, chm_guard, checkpoint, batch_size, workers):
    target_sizes = result['target_sizes']
    if checkpoint:
        # Persist the exact planned targets before the first delete request.
        checkpoint(result)
    lock = threading.Lock()
    last_barrier = [time.monotonic()]
    def barrier():
        reader_gc_chm_window.require_clear(store)
        if chm_guard:
            chm_guard(store)
        fence.check()
        verify_roots(store, reference_graph, frozenset() if scheduled else frozenset(selected))
        verify_graph_documents(store, reference_graph)
        last_barrier[0] = time.monotonic()
    def save():
        if checkpoint:
            checkpoint(result)
    for bucket in graph.READER_BUCKETS:
        paths = [path for b, path in selected if b == bucket]
        if not paths:
            continue
        barrier()
        existing_records = {(entry['bucket'], tuple(entry['paths'])): entry for entry in result['batches']}
        def delete_batch(batch):
            # Only surviving objects can be deleted. A resumed plan may still
            # name a retired processing handoff that is already absent; that
            # missing record is bookkeeping evidence, not a new unmanaged target.
            present = [path for path in batch if path in reference_graph.files[bucket]]
            if present:
                _validate_deletion_batch(reference_graph, bucket, present, snapshots)
            with lock:
                if time.monotonic() - last_barrier[0] >= 60:
                    barrier()
                record = existing_records.get((bucket, tuple(batch)))
                # Re-listing and a fresh complete graph prove which objects
                # survived a partial delete. No historical success hides a
                # recreated object or bypasses a new reference.
                if record is None:
                    record = {"bucket": bucket, "paths": batch, "status": "submitted"}
                    result['batches'].append(record)
                else:
                    record['status'] = 'submitted'
                save()
            if present:
                if scheduled:
                    for ref, modified in lifecycle.ordered_reads(
                            inspect, [(bucket, path) for path in present], workers=workers):
                        if modified != checked[ref]:
                            raise RuntimeError('scheduled target changed after planning')
                reader_gc_chm_window.require_clear(store)
                if chm_guard:
                    chm_guard(store)
                store.delete(bucket, present)
            with lock:
                record['status'] = 'accepted'
                save()
        batches = [paths[offset:offset + batch_size] for offset in range(0, len(paths), batch_size)]
        for _ in lifecycle.ordered_reads(delete_batch, batches, workers=workers):
            pass
        barrier()
        _verify_bucket_deletion(store, reference_graph, bucket, paths, target_sizes, result, state)
        save()
        print(f"{bucket}: verified deletion of {len(paths)} objects", flush=True)
    reader_gc_chm_window.require_clear(store)
    store.put_json(ASSETS, "reader-index/reader_gc_state.json", state)
    result['complete'] = True
    save()
    return result


def _apply_collection(store, fence, reference_graph, selected, snapshots, state, result, *,
                      apply, scheduled, inspect, checked, chm_guard, checkpoint, batch_size, workers):
    if not apply and not scheduled:
        return result
    fence.check()
    verify_roots(store, reference_graph)
    if scheduled:
        # Verify the dry-run evidence too. An apply's retention observation
        # can authorize deletion in a later window even with no batch now.
        verify_graph_documents(store, reference_graph)
    reader_gc_chm_window.require_clear(store)
    if not apply:
        return result
    store.put_json(ASSETS, 'reader-index/reader_gc_state.json', state)
    if scheduled:
        result['observations']['persisted'] = True
    _track_retention_root(store, reference_graph)
    return _delete_targets(store, fence, reference_graph, selected, snapshots, state, result,
                           scheduled=scheduled, inspect=inspect, checked=checked, chm_guard=chm_guard,
                           checkpoint=checkpoint, batch_size=batch_size, workers=workers)


def _reject_bootstrap_report(report, reference_graph):
    if ('verified_bootstrap_pins' in report
            or getattr(reference_graph, 'bootstrap_pins', None) is not None):
        raise RuntimeError('bootstrap pin verification reports cannot authorize collection')
    pins = getattr(reference_graph, 'collection_pins', None)
    if pins is not None:
        verified = report.get('verified_collection_pins')
        if not isinstance(verified, list) or sorted(pins) != sorted(verified):
            raise RuntimeError('raw staging pin verification did not cover every observed pin')


def collect(store, fence, reference_graph, report, catalog, *, grace_days=0, limit=0,
             batch_size=500, apply=False, checkpoint=None, reader_only=True,
             workers=1, resume=None, retirement_roots=None, chm_guard=None,
             scheduled=False, target_modified=None, path_prefix=''):
    _reject_bootstrap_report(report, reference_graph)
    if not report['graph_complete']:
        raise RuntimeError('reference graph is incomplete; no object deletion is authorized')
    if set(reference_graph.files) != set(graph.BUCKETS):
        raise RuntimeError('Reader deletion requires the complete four-bucket reference closure')
    if apply:
        reader_gc_chm_window.require_clear(store)
    if scheduled:
        _check_scheduled_request(grace_days=grace_days, limit=limit, retirement_roots=retirement_roots,
                                 resume=resume, reader_only=reader_only, target_modified=target_modified)
    prior_state = graph.read_gc_state(store)
    if scheduled:
        candidates = scheduled_candidates(reference_graph, report, retirement_roots)
        state, eligible = graph.plan_scheduled_retention(prior_state, report, candidates)
        observations = {'candidates': len(candidates), 'past_grace': len(eligible),
                        'persisted': False, 'recreated': 0}
        snapshots, excluded = set(), 0
    else:
        state, eligible, snapshots, excluded = _manual_retention(
            prior_state, reference_graph, report, catalog, grace_days, retirement_roots)
    selected = _select_targets(reference_graph, eligible, limit, resume, reader_only, path_prefix)
    if not 1 <= workers <= 8 or not 1 <= batch_size <= 1000:
        raise ValueError('invalid deletion worker or batch limit')

    def inspect(ref):
        modified = target_modified(*ref)
        if not isinstance(modified, datetime) or modified.utcoffset() is None:
            raise RuntimeError('scheduled target lacks a verified modification time')
        return ref, modified

    checked = None
    if scheduled:
        checked = _observe_scheduled_targets(inspect, selected, state, observations, workers)
        selected = list(checked)
    result = _collection_result(store, report, selected, excluded, resume=resume, apply=apply,
                                reader_only=reader_only, scheduled=scheduled, retirement_roots=retirement_roots,
                                path_prefix=path_prefix)
    if scheduled:
        result['observations'] = observations
        if not apply:
            result['candidate_sample'] = sorted(candidates)[:min(limit or 100, 100)]
    return _apply_collection(store, fence, reference_graph, selected, snapshots, state, result,
                             apply=apply, scheduled=scheduled, inspect=inspect, checked=checked, chm_guard=chm_guard,
                             checkpoint=checkpoint, batch_size=batch_size, workers=workers)


def _check_scheduled_cli(parser, args):
    if (args.grace_days != 1 or args.storage != 's3' or args.retired_assets_only
            or args.retired_snapshots_only or args.orphan_snapshots_only or args.auto_resume or args.resume_run
            or args.path_prefix or (args.workers, args.batch_size) != (4, 500)):
        parser.error('scheduled collection requires --grace-days 1, S3 and no other scope, resume or batching')


def _parse_collect_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--grace-days", type=int, default=0)
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--retired-snapshots-only", action="store_true")
    parser.add_argument("--orphan-snapshots-only", action="store_true")
    parser.add_argument("--reader-only", action="store_true", default=True,
                        help="Always delete only reader-assets-v2 and pdf-pages-v2; retain all external references")
    parser.add_argument("--storage", choices=("hub", "s3"), default="hub")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument('--workers', type=int, default=4)
    parser.add_argument('--batch-size', type=int, default=500)
    parser.add_argument('--resume-run', default='')
    parser.add_argument('--retired-assets-only', action='store_true')
    parser.add_argument('--auto-resume', action='store_true')
    parser.add_argument('--scheduled-retired-assets', action='store_true')
    parser.add_argument('--path-prefix', default='', help='Optional normalized directory prefix for a bounded plan')
    args = parser.parse_args()
    try:
        validate_path_prefix(args.path_prefix)
    except ValueError as error:
        parser.error(str(error))
    if (args.grace_days < 0 or args.limit < 0 or not 1 <= args.workers <= 8
            or not 1 <= args.batch_size <= 1000
            or args.resume_run and not re.fullmatch(r'[1-9][0-9]*', args.resume_run)):
        parser.error("grace and limit must be non-negative; workers and batch size must be bounded")
    if args.scheduled_retired_assets:
        _check_scheduled_cli(parser, args)
    return args


def _collection_store(storage):
    if storage == 's3':
        try:
            from .reader_gc_store import CollectionStore
        except ImportError:
            from reader_gc_store import CollectionStore
        return CollectionStore()
    return HubBucketStore()


def _wait_for_consumer_projections(store, httpx):
    deadline = time.monotonic() + 1200
    with httpx.Client(timeout=120, follow_redirects=True) as client:
        while True:
            try:
                identity, consumers = observe_projections(store, client)
                break
            except (ValueError, httpx.HTTPError):
                if time.monotonic() >= deadline:
                    raise RuntimeError('current consumer projection acceptance timed out') from None
                time.sleep(20)
    return identity, consumers


def _prepare_collection_catalog(store, fence, args, report, save, httpx):
    report['producer_fence'] = fence.check()
    identity, consumers = _wait_for_consumer_projections(store, httpx)
    fence.check()
    if args.apply:
        reader_gc_chm_window.require_clear(store)
    if args.scheduled_retired_assets:
        # The graph still streams all extant rollback references in this lane.
        report['catalog'] = {**identity, 'retirement_enabled': False}
        catalog = {}
    else:
        catalog, report['catalog'] = retire_catalog(store, identity, consumers, args.grace_days, apply=args.apply)
    save()
    return identity, consumers, catalog


def _collection_summary(result):
    return {k: v for k, v in result.items() if k != 'batches'}


def _collect_snapshot_report(store, fence, catalog, *, apply, checkpoint, report):
    report['collection'] = collect_retired_snapshots(store, fence, catalog,
        apply=apply, checkpoint=checkpoint if apply else None)
    report['complete'] = True
    print(json.dumps(_collection_summary(report['collection'])), flush=True)


def _collect_orphan_snapshot_report(store, fence, catalog, *, apply, checkpoint, report):
    report['collection'] = collect_orphan_snapshots(store, fence, catalog,
        apply=apply, checkpoint=checkpoint if apply else None)
    report['complete'] = True
    print(json.dumps(_collection_summary(report['collection'])), flush=True)


def _processing_supersessions(store, fence, catalog, consumers, scheduled):
    if scheduled:
        return {}
    try:
        from . import reader_processing_history
    except ImportError:
        import reader_processing_history
    fence.check()
    return reader_processing_history.reconcile(store, catalog, consumers)


def _write_supersession_audit(store, run, records, catalog):
    # Save exact original records and consumer proof before collecting history.
    audit = encode({'version': 1, 'kind': 'reader-processing-supersessions', 'records': records})
    audit_path = f'reader-index/gc/{run}/processing-supersessions-{hashlib.sha256(audit).hexdigest()}.json'
    if snapshot_digest(store, ASSETS, CATALOG) != catalog.wire_digest:
        raise RuntimeError('catalog changed before processing supersession audit')
    reader_gc_chm_window.require_clear(store)
    store.put_bytes(ASSETS, audit_path, audit)
    if store.read_bytes(ASSETS, audit_path) != audit:
        raise RuntimeError('processing supersession audit readback mismatch')


def _scan_collection_graph(store, fence, args, report, catalog, consumers, identity, run, save, progress):
    scheduled = args.scheduled_retired_assets
    supersessions = _processing_supersessions(store, fence, catalog, consumers, scheduled)
    report['processing_supersessions'] = [{'bucket': bucket, 'path': path, **value}
        for (bucket, path), value in sorted(supersessions.items())]
    save()
    if args.apply and supersessions:
        _write_supersession_audit(store, run, report['processing_supersessions'], catalog)
    reference_graph = graph.ReferenceGraph(store, progress=progress, processing_supersessions=supersessions,
        generation_grace_days=graph.KEEP_CATALOG_HISTORY if scheduled else args.grace_days,
        consumer_resources=consumers['resources'] if scheduled else (),
        verify_collection_pins=True)
    scanned = reference_graph.build()
    report['graph'] = scanned
    save()
    progress('deletion-preflight', graph_complete=scanned['graph_complete'], blockers=len(scanned['blockers']))
    expected_digest = identity['digest'] if scheduled else catalog.wire_digest
    if reference_graph.root_hashes.get(graph.CATALOG_REF) != expected_digest:
        raise RuntimeError('catalog changed after consumer acceptance')
    return reference_graph, scanned


def _load_resume_plan(store, args, scope):
    resume = None
    if args.path_prefix and not args.resume_run:
        # An explicit directory prefix starts a fresh graph-verified plan instead
        # of auto-resuming a broader saved plan. No delete authorization is inherited.
        return scope, None
    if args.auto_resume and not args.resume_run:
        saved, resume = retirement.pending_plan(store)
        if saved:
            args.resume_run = saved['run_id']
            scope = saved['scope']
            args.retired_assets_only = scope == 'retired-assets'
    if args.resume_run and resume is None:
        resume = retirement.read_collection(store, args.resume_run)
        if args.auto_resume and resume.get('complete'):
            resume = None
    return scope, resume


def _revalidate_resume_plan(args, reference_graph, report, resume):
    if not resume:
        return resume
    validate_resume_ownership(resume)
    if args.auto_resume:
        changed = [r for r in resume['targets'] if (r['bucket'], r['path']) in reference_graph.references]
        if changed:
            # Current ownership takes precedence over a saved delete plan.
            report['superseded_plan'] = {'run_id': args.resume_run, 'plan_sha256': resume['plan_sha256'],
                                         'reason': 'targets-referenced-again', 'retained': changed}
            return None
    return resume


def _collect_scanned_targets(store, fence, reference_graph, scanned, catalog, args, report, resume, checkpoint):
    scheduled = args.scheduled_retired_assets
    hints = retirement.load(store) if scheduled or args.retired_assets_only else None
    report['retirement_receipts'] = len(hints or {})
    resume = _revalidate_resume_plan(args, reference_graph, report, resume)
    return collect(store, fence, reference_graph, scanned, catalog,
        grace_days=args.grace_days, limit=args.limit, apply=args.apply,
        checkpoint=checkpoint if args.apply else None, reader_only=args.reader_only,
        workers=args.workers, batch_size=args.batch_size, resume=resume, scheduled=scheduled,
        target_modified=(lambda bucket, path: s3_target_modified(store, bucket, path)) if scheduled else None,
        retirement_roots=retirement.targets(hints) if hints is not None else None,
        path_prefix=args.path_prefix)


def main():
    import httpx
    args = _parse_collect_args()
    if args.apply:
        assert_collector_context()
    store = _collection_store(args.storage)
    if args.apply:
        reader_gc_chm_window.require_clear(store)
    fence = GitHubProducerFence()
    report = {"version": 1, "mode": "collect" if args.apply else "plan", "grace_days": args.grace_days,
              "started_at": lifecycle.now_iso(), "complete": False}
    if args.scheduled_retired_assets:
        report.update(scope=graph.SCHEDULED_SCOPE, limit=args.limit, grace_hours=24,
                      resume_enabled=False, catalog_retirement_enabled=False)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    def save():
        args.output.write_bytes(encode(report))
    run = os.environ.get("GITHUB_RUN_ID", "local")
    scope = 'retired-assets' if args.retired_assets_only else 'unreferenced'
    last_checkpoint = [0.0]
    def checkpoint(result, force=False):
        report["collection"] = result
        if force or result.get('complete') or time.monotonic() - last_checkpoint[0] >= 30:
            save()
            reader_gc_chm_window.require_clear(store)
            retirement.save_collection(store, run, result)
            if args.auto_resume:
                reader_gc_chm_window.require_clear(store)
                retirement.save_cursor(store, run, result.get('scope', scope), result, result.get('complete', False))
            last_checkpoint[0] = time.monotonic()
    last_progress = 0
    def progress(stage, **counts):
        nonlocal last_progress
        value = {"stage": stage, "updated_at": lifecycle.now_iso(), **counts}
        print(json.dumps(value), flush=True)
        if args.apply and time.monotonic() - last_progress >= 30:
            reader_gc_chm_window.require_clear(store)
            store.put_bytes(ASSETS, f"reader-index/gc/{run}/progress.json", encode(value))
            last_progress = time.monotonic()
    store.inventory_progress = lambda bucket, count: progress("inventory-progress", bucket=bucket, objects=count)
    try:
        identity, consumers, catalog = _prepare_collection_catalog(store, fence, args, report, save, httpx)
        if args.retired_snapshots_only:
            _collect_snapshot_report(store, fence, catalog, apply=args.apply, checkpoint=checkpoint, report=report)
            return
        if args.orphan_snapshots_only:
            _collect_orphan_snapshot_report(store, fence, catalog, apply=args.apply, checkpoint=checkpoint, report=report)
            return
        reference_graph, scanned = _scan_collection_graph(
            store, fence, args, report, catalog, consumers, identity, run, save, progress)
        scope, resume = _load_resume_plan(store, args, scope)
        report['collection'] = _collect_scanned_targets(
            store, fence, reference_graph, scanned, catalog, args, report, resume, checkpoint)
        report['complete'] = True
        print(json.dumps({'catalog': report['catalog'],
                          'collection': _collection_summary(report['collection'])}), flush=True)
    except Exception as error:
        report["error"] = f"{type(error).__name__}: {error}"
        raise
    finally:
        report["finished_at"] = lifecycle.now_iso()
        save()
        if args.apply and report.get('collection'):
            checkpoint(report['collection'], force=True)


if __name__ == "__main__":
    main()
