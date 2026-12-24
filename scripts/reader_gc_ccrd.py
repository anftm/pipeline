#!/usr/bin/env python3
"""Retire old CCRD OCR generations after an exact live-consumer check.

Publication is additive: `publish_ccrd_ocr.py` keeps the current release and
writes one rollback root per parent. This tier is the only writer allowed to
delete that history. It keeps the current release plus a configurable number
of ancestors and only removes complete, committed generations older than that
frontier.

Deletion order is control roots first, then data. If the data phase is
interrupted, the next plan still sees the expired generation as unreachable
and lists its members as orphans; it cannot make a kept release incomplete.
An actual committed or retained branch outside the current parent chain blocks
the whole plan. Uploading intents stay protected. An explicit completed reset's
empty retired control records are auditable tombstones, never deletion grants.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import httpx

try:
    from . import ccrd_lifecycle as lifecycle, ccrd_bootstrap_retention as bootstrap_retention
    from . import ccrd_raw_staging_pin as raw_pin
    from .reader_bucket_store import HubBucketStore
    from .reader_gc_fence import assert_workflow_context
    from . import reader_gc_chm_window
except ImportError:
    import ccrd_lifecycle as lifecycle
    import ccrd_bootstrap_retention as bootstrap_retention
    import ccrd_raw_staging_pin as raw_pin
    from reader_bucket_store import HubBucketStore
    from reader_gc_fence import assert_workflow_context
    import reader_gc_chm_window


BUCKET = lifecycle.BUCKET
CURRENT = "control/ocr-current.json"
IDS = "control/ocr-ids.json"
AUTOMATION = "control/ocr-automation.json"
CONSUMER = "control/ocr-consumer.json"
ROLLOUT = "control/newspaper-rollout.json"
INTENT_PREFIX = "control/intents/"
RETENTION_PREFIX = "control/retained/"
JOURNAL_PREFIX = "reports/ccrd-ocr-gc/"
BOOTSTRAP_REPORT_KIND = 'ccrd-bootstrap-pin-verification'
LIVE_STATUS = "https://vomebook-search.hf.space/api/index-status"


class Blocker(Exception):
    """A condition that must stop planning before any write happens."""


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def read_json(store, path, *, required=True, cached=False):
    try:
        reader = getattr(store, 'read_cached_bytes', store.read_bytes) if cached else store.read_bytes
        raw = reader(BUCKET, path)
    except FileNotFoundError:
        if required:
            raise Blocker(f"missing required control document: {path}")
        return None, None
    try:
        if path.startswith(raw_pin.PIN_PREFIX):
            payload = raw_pin._json(raw, raw_pin.MAX_PIN, 'pin', canonical=True)
        else:
            payload = json.loads(raw)
    except ValueError:
        raise Blocker(f"invalid JSON document: {path}")
    return payload, raw


def generation_of(path, prefix):
    name = path[len(prefix):]
    if "/" in name or not name.endswith(".json"):
        raise Blocker(f"unexpected control filename: {path}")
    generation = name[:-5]
    if not re.fullmatch(r"[0-9a-f]{64}", generation):
        raise Blocker(f"invalid generation filename: {path}")
    return generation


def schema(payload, path):
    try:
        return lifecycle.references(payload, path)
    except ValueError as error:
        raise Blocker(f"{path}: {error}")


def inventory(store, include_staging):
    prefixes = lifecycle.MANAGED_PREFIXES if include_staging else tuple(
        prefix for prefix in lifecycle.MANAGED_PREFIXES if not prefix.startswith("staging/ocr/"))
    sizes = {}
    for prefix in prefixes:
        try:
            files = store.list_files(BUCKET, (prefix,))
        except Exception as error:
            raise Blocker(f"cannot inventory {prefix}: {error}")
        for path in files:
            if path in sizes:
                continue
            known = getattr(store, "object_sizes", {}).get((BUCKET, path))
            if type(known) is int and known >= 0:
                sizes[path] = known
                continue
            try:
                sizes[path] = store.stat(BUCKET, path)
            except FileNotFoundError:
                continue
    return sizes


def legacy_inventory(store):
    """Report legacy CCRD/CW generations without making them candidates.

    `generations/` predates the OCR library and is outside every managed OCR
    prefix. It has its own pointer (`current.json`) and is never touched by
    this tier; the report exists so its occupancy is not mistaken for OCR.
    """
    try:
        files = store.list_files(BUCKET, ("generations/",))
    except Exception as error:
        raise Blocker(f"cannot inventory generations/: {error}")
    sizes = {}
    for path in files:
        try:
            sizes[path] = store.stat(BUCKET, path)
        except FileNotFoundError:
            continue
    groups = {}
    for path, size in sizes.items():
        parts = path.split("/")
        generation = parts[1] if len(parts) > 2 else ""
        groups.setdefault(generation, 0)
        groups[generation] += size
    active = _legacy_active_generations(store)
    return {"files": len(sizes), "bytes": sum(sizes.values()),
            "generations": len(groups),
            "active_generations": sorted(active),
            "active_bytes": sum(groups.get(gen, 0) for gen in active),
            "retired_generations": sorted(set(groups) - active),
            "retired_bytes": sum(size for gen, size in groups.items() if gen not in active),
            "note": "legacy CCRD/CW generations are outside this tier; no deletion is planned"}


def _legacy_active_generations(store):
    try:
        current, _ = read_json(store, "current.json", required=False)
    except Blocker:
        current = None
    active = set()
    if current and current.get("format") == 1:
        for item in current.get("databases", {}).values():
            if isinstance(item, dict) and isinstance(item.get("path"), str):
                parts = item["path"].split("/")
                if len(parts) > 2 and parts[0] == "generations":
                    active.add(parts[1])
    return active


def require_member(sizes, ref, label):
    path = ref["path"]
    if path not in sizes:
        raise Blocker(f"{label}: referenced object is missing: {path}")
    if sizes[path] != ref["bytes"]:
        raise Blocker(f"{label}: object size differs from its reference: {path}")


def intent_members(intent, path, sizes, *, strict):
    """Managed CCRD members named by an intent.

    Intents also retain Reader provenance and a few legacy non-managed CCRD
    documents. Those are outside this tier's deletion namespace. A strict
    caller (a kept or deferred generation) must have every managed member; an
    expiring generation may already be partially deleted by an interrupted
    run, so its missing members are reported instead of blocking recovery.
    """
    members, missing = set(), set()
    for ref in intent["resources"]:
        if ref["bucket"] != BUCKET:
            continue
        if ref["path"] not in sizes:
            if strict:
                raise Blocker(f"{path}: referenced object is missing: {ref['path']}")
            missing.add(ref["path"])
            continue
        require_member(sizes, ref, path)
        members.add(ref["path"])
    return members, missing


def release_identity(store, generation, sizes):
    """Validate one release without walking its thousands of export pages.

    The publication intent is the authoritative, upload-complete member list:
    `publish_ccrd_ocr.py` writes every release/export/TXT/database reference
    there before publishing the pointer, and `merge_unpromoted_intent` carries
    old members across a resumed upload. Re-reading all export manifests on
    every plan multiplied the request count by the whole library.
    """
    path = f"releases/ocr-{generation}/manifest.json"
    release, raw = read_json(store, path, cached=True)
    if release.get("generation") != generation:
        raise Blocker(f"{path}: release generation differs from its path")
    refs = schema(release, path)
    if sizes.get(path) != len(raw):
        raise Blocker(f"{path}: release manifest size differs from the inventory")
    database = release.get("database", {})
    if not database.get("path", "").startswith("indexes/ocr/"):
        raise Blocker(f"{path}: database is outside indexes/ocr/")
    for ref in release.get("exports", []):
        if ref.get("bucket") == BUCKET and not ref.get("path", "").startswith("text/exports/"):
            raise Blocker(f"{path}: export is outside text/exports/")
    return path, release, raw, refs


def kept_closure(store, generation, sizes, *, verify_contents=False):
    """Exact protected set for one kept generation.

    The intent already names every member; the release manifest is checked for
    identity and is itself the fourth-domain root. A missing member blocks the
    plan. `verify_contents` additionally re-reads TXT bodies, which is not the
    default because publication already verified them.
    """
    path, _, raw, refs = release_identity(store, generation, sizes)
    intent_path = f"control/intents/{generation}.json"
    intent, _ = read_json(store, intent_path)
    found, missing = intent_members(intent, intent_path, sizes, strict=False)
    if missing:
        raise Blocker(f"{intent_path}: referenced object is missing: {sorted(missing)[0]}")
    members = {member: sizes[member] for member in found}
    members[path] = len(raw)
    for ref in refs:
        if ref.get("bucket") != BUCKET:
            continue
        member = ref.get("path", "")
        if member.startswith(("text/exports/", "text/objects/", "indexes/ocr/", "releases/ocr-")) \
                and member not in members:
            raise Blocker(f"{path}: release member is absent from its intent: {member}")
    if verify_contents:
        _verify_kept_txt(store, intent)
    return members


def _verify_kept_txt(store, intent):
    for ref in intent["resources"]:
        if ref.get("bucket") != BUCKET or not ref["path"].startswith("text/objects/"):
            continue
        body = store.read_bytes(BUCKET, ref["path"])
        if len(body) != ref["bytes"] or digest(body) != ref["sha256"]:
            raise Blocker(f"{ref['path']}: TXT checksum differs from its reference")


def live_projection(client):
    response = client.get(LIVE_STATUS, headers={"Cache-Control": "no-cache"}, timeout=60)
    response.raise_for_status()
    return response.json()


def accept_live(client, generation):
    if client is None:
        raise Blocker("live CCRD status was not checked")
    status = live_projection(client)
    # `ocr_release` is populated only after the Space pinned the exact OCR
    # activation. The deployed source list names the logical OCR repositories,
    # not the physical "OCR" database, so requiring a literal "OCR" source
    # would reject a healthy deployment.
    if (status.get("ready") is not True or status.get("ocr_release") != generation
            or not {"CCRD", "CW"} <= set(status.get("loaded_sources", []))):
        raise Blocker("live CCRD has not loaded the exact current OCR generation")
    return status


def _reset_control_identity(gen, intent, retained):
    if intent is None:
        raise Blocker(f"outside-chain retired history lacks an intent: {gen}")
    controls = [intent]
    if retained is not None:
        controls.append(retained)
    values = [item['payload'] for item in controls]
    if any(value.get('status') != 'retired' or value.get('resources') != []
           or value.get('retirement_reason') != 'explicit-document-reset' for value in values):
        raise Blocker(f"outside-chain retirement is not an empty reset tombstone: {gen}")
    reset_id = values[0].get('reset_id')
    if (not isinstance(reset_id, str) or not re.fullmatch(r'[a-z0-9-]{8,80}', reset_id)
            or any(value.get('reset_id') != reset_id for value in values)):
        raise Blocker(f"outside-chain reset identity mismatch: {gen}")
    return controls, reset_id


def _completed_reset_consumer(consumer):
    return (isinstance(consumer, dict) and consumer.get('ready') is True
            and consumer.get('ocr_release') is None and isinstance(consumer.get('loaded_sources'), list)
            and {'CCRD', 'CW', 'RMRB', 'PLA'} <= set(consumer['loaded_sources']))


def _valid_reset_previous_pointer(previous):
    return (isinstance(previous, dict) and previous.get('kind') == 'ccrd-ocr-current'
            and re.fullmatch(r'[0-9a-f]{64}', str(previous.get('generation', ''))))


def _reset_control_audit(path, rows):
    by_path = {}
    for row in rows:
        if (not isinstance(row, dict) or not isinstance(row.get('path'), str)
                or row['path'] in by_path or type(row.get('bytes')) is not int or row['bytes'] < 1
                or not re.fullmatch(r'[0-9a-f]{64}', str(row.get('sha256', '')))):
            raise Blocker(f"reset receipt has invalid control audit: {path}")
        by_path[row['path']] = row
    return by_path


def _read_reset_receipt(store, path, reset_id):
    receipt, raw = read_json(store, path)
    rows = receipt.get('retired_control')
    consumer = receipt.get('consumer')
    previous = receipt.get('previous_pointer')
    if (receipt.get('version') != 1 or receipt.get('kind') != 'ccrd-ocr-reset'
            or receipt.get('reset_id') != reset_id or receipt.get('status') != 'withdrawn'
            or receipt.get('applied') is not True or not isinstance(rows, list)
            or not _completed_reset_consumer(consumer) or not _valid_reset_previous_pointer(previous)):
        raise Blocker(f"reset receipt is not a completed withdrawal: {path}")
    by_path = _reset_control_audit(path, rows)
    return digest(raw), by_path


def reset_tombstone_receipt(store, gen, intent, retained, cache):
    """Validate an out-of-chain control pair retired by a completed reset.

    This only recognizes an audit record, not authority to delete any prior
    generation's data. Apply rechecks the exact receipt and control hashes.
    """
    controls, reset_id = _reset_control_identity(gen, intent, retained)
    path = f'reports/ccrd-ocr-reset/{reset_id}/withdrawal.json'
    if path not in cache:
        cache[path] = _read_reset_receipt(store, path, reset_id)
    receipt_sha, by_path = cache[path]
    for item in controls:
        audit = by_path.get(item['path'])
        if not audit:
            raise Blocker(f"reset receipt lacks retired control: {item['path']}")
        if item is intent and audit.get('generation') != gen:
            raise Blocker(f"reset receipt intent generation mismatch: {item['path']}")
        if item is retained and audit.get('generation') not in (None, gen):
            raise Blocker(f"reset receipt retention generation mismatch: {item['path']}")
    return path, receipt_sha


def _read_ocr_plan_inputs(store, keep_generations, limit):
    rollout, rollout_raw = read_json(store, ROLLOUT, required=False)
    if rollout and rollout.get('status') != 'committed':
        raise Blocker('pending newspaper rollout retains the previous OCR generation; collection is blocked')
    if keep_generations < 2:
        raise ValueError("keep-generations must retain the current release and its rollback parent")
    if type(limit) is not int or limit < 0:
        raise ValueError("limit must not be negative")
    pointer, pointer_raw = read_json(store, CURRENT, required=False)
    return pointer, pointer_raw, rollout_raw


def _plan_empty_ocr(store, client, verify_live):
    # A deliberately withdrawn library is a normal scheduled no-op. Any
    # leftover content requires its saved reset plan, never guessed deletion.
    if store.list_files(BUCKET, lifecycle.MANAGED_PREFIXES):
        raise Blocker('OCR pointer absent with remaining data; resume the explicit withdrawal plan')
    if verify_live:
        accept_live(client, None)
    return {'version': 1, 'kind': 'ccrd-ocr-gc-plan', 'observed_at': now(),
            'bucket': BUCKET, 'current': None, 'reason': 'no-active-ocr-library',
            'kept': [], 'expiring': [], 'deferred': [], 'candidates': [],
            'objects': {'candidates': 0, 'candidate_bytes': 0}, 'deletion_enabled': False}


def _validate_ocr_pointer(store, pointer, pointer_raw):
    if pointer.get("kind") != "ccrd-ocr-current" or pointer.get("version") != 1:
        raise Blocker("current OCR pointer has an unknown schema")
    generation = pointer.get("generation")
    if not isinstance(generation, str) or not re.fullmatch(r"[0-9a-f]{64}", generation):
        raise Blocker("current OCR pointer has no exact generation")
    if pointer.get("release", {}).get("path") != f"releases/ocr-{generation}/manifest.json":
        raise Blocker("current OCR pointer does not name its release manifest")
    if pointer.get("release") not in pointer.get("resources", []):
        raise Blocker("current OCR pointer does not retain its release")
    schema(pointer, CURRENT)
    if store.read_bytes(BUCKET, CURRENT) != pointer_raw:
        raise Blocker("OCR pointer changed while it was being read")
    return generation


@dataclass(frozen=True)
class _OcrControls:
    intents: dict
    retained: dict
    snapshot: set
    hashes: dict


def _read_ocr_intent(store, path):
    intent, raw = read_json(store, path, cached=True)
    gen = generation_of(path, INTENT_PREFIX)
    if intent.get("kind") != "ccrd-ocr-intent" or intent.get("version") != 1:
        raise Blocker(f"{path}: unknown intent schema")
    if intent.get("generation") != gen:
        raise Blocker(f"{path}: intent generation differs from its path")
    status = intent.get("status")
    if status not in {"uploading", "committed", "retired"}:
        raise Blocker(f"{path}: unknown intent status")
    schema(intent, path)
    return gen, {"path": path, "status": status, "parent": intent.get("expected_parent"),
                 "payload": intent, "raw": raw}


def _read_ocr_retention(store, path):
    history, raw = read_json(store, path, cached=True)
    gen = generation_of(path, RETENTION_PREFIX)
    if history.get("kind") != "ccrd-ocr-retention" or history.get("version") != 1:
        raise Blocker(f"{path}: unknown retention schema")
    status = history.get("status", "committed")
    refs = schema(history, path)
    if status == "retired":
        if history.get("resources") != []:
            raise Blocker(f"{path}: retired retention still names resources")
    elif status == "committed":
        if len(refs) != 1 or refs[0]["path"] != f"releases/ocr-{gen}/manifest.json":
            raise Blocker(f"{path}: retention does not name its own release")
    else:
        raise Blocker(f"{path}: unknown retention status")
    return gen, {"path": path, "status": status, "raw": raw, "payload": history}


def _read_ocr_controls(store, pointer_raw, rollout_raw):
    controls = _OcrControls(intents={}, retained={}, snapshot=set(), hashes={
        CURRENT: digest(pointer_raw), ROLLOUT: digest(rollout_raw) if rollout_raw is not None else None,
    })
    for prefix, read, entries in ((INTENT_PREFIX, _read_ocr_intent, controls.intents),
                                  (RETENTION_PREFIX, _read_ocr_retention, controls.retained)):
        for path in sorted(store.list_files(BUCKET, (prefix,))):
            gen, item = read(store, path)
            entries[gen] = item
            controls.snapshot.add(path)
            controls.hashes[path] = digest(item['raw'])
    return controls


def _ocr_parent_chain(pointer, generation, intents):
    chain, cursor = [], generation
    while cursor:
        if cursor in chain:
            raise Blocker("OCR parent chain contains a cycle")
        if cursor not in intents:
            raise Blocker(f"generation {cursor} has no intent")
        chain.append(cursor)
        cursor = intents[cursor]["parent"]
    if pointer.get("parent") is None:
        if len(chain) != 1:
            raise Blocker("current pointer has no parent but the chain is longer")
    elif chain[1:2] != [pointer["parent"]]:
        raise Blocker("current pointer parent differs from the intent chain")
    return chain


def _check_ocr_history(store, generation, chain, controls):
    # A committed generation outside the live chain is a publication race, not
    # history. Only completed explicit-reset tombstones may be acknowledged;
    # their audit records never authorize deletion of old generation data.
    reset_receipts, reset_tombstones, open_intents = {}, [], []
    for gen, item in sorted(controls.intents.items()):
        if gen in chain:
            continue
        if item["status"] == "uploading":
            open_intents.append(gen)
            continue
        if item['status'] == 'retired':
            path, receipt_sha = reset_tombstone_receipt(store, gen, item, controls.retained.get(gen), reset_receipts)
            controls.hashes[path] = receipt_sha
            reset_tombstones.append(gen)
            continue
        raise Blocker(f"committed generation is outside the current parent chain: {gen}")
    for gen in sorted(controls.retained):
        if gen not in chain and gen not in reset_tombstones:
            raise Blocker(f"retained generation is outside the current parent chain: {gen}")
    if controls.intents[generation]["status"] != "committed":
        raise Blocker("the current generation is not committed")
    if generation in controls.retained:
        raise Blocker("current generation has a retention record outside its rollback history")
    return reset_tombstones, open_intents


@dataclass(frozen=True)
class _OcrFrontier:
    kept: list
    expiring: list
    deferred: list
    already_retired: list
    completed: list
    held_expiring: list


def _has_rollback_root(gen, retained):
    return gen in retained and retained[gen]["status"] == "committed"


def _ocr_cleanup_pending(gen, retained, sizes):
    return _has_rollback_root(gen, retained) or any(
        path.startswith((f"releases/ocr-{gen}/", f"indexes/ocr/{gen}/")) for path in sizes)


def _choose_ocr_expiration(cleanup, fresh, limit):
    # Finish a partial retirement before touching newer committed history.
    if cleanup:
        expiring = cleanup[:limit] if limit else cleanup
        return expiring, [gen for gen in fresh if gen not in expiring]
    # Expire from the oldest end so repeated limited runs make progress and
    # the newest rollback ancestors survive longest.
    expiring = fresh[-limit:] if limit else fresh
    return expiring, fresh[:len(fresh) - len(expiring)]


def _ocr_frontier(chain, controls, sizes, keep_generations, limit, reset_tombstones):
    keep, frontier = chain[:keep_generations], chain[keep_generations:]
    already_retired = [gen for gen in frontier if controls.intents[gen]["status"] == "retired"]
    cleanup = [gen for gen in already_retired if _ocr_cleanup_pending(gen, controls.retained, sizes)]
    fresh = [gen for gen in frontier if controls.intents[gen]["status"] == "committed"]
    expiring, deferred = _choose_ocr_expiration(cleanup, fresh, limit)
    # Unknown pre-reset ownership makes even newly expiring closures unsafe to
    # retire: their payloads may share objects with old data. If a fully
    # evidenced reset tombstone is present, only a truly empty automatic apply
    # can proceed; any surviving unprotected data/history remains blocked.
    held_expiring = list(expiring) if reset_tombstones else []
    if held_expiring:
        deferred = list(dict.fromkeys([*deferred, *held_expiring]))
        expiring = []
    # A retired generation with no leftover objects is already complete and
    # must not be treated as a deferred closure root.
    completed = [gen for gen in already_retired if gen not in cleanup]
    return _OcrFrontier(keep, expiring, deferred, already_retired, completed, held_expiring)


def _check_ocr_rollback_roots(generation, frontier, controls):
    if generation not in frontier.kept:
        raise Blocker("retention frontier dropped the current generation")
    for gen in frontier.kept:
        if gen != generation and not _has_rollback_root(gen, controls.retained):
            raise Blocker(f"kept generation has no live rollback retention root: {gen}")
    for gen in frontier.expiring:
        if controls.intents[gen]["status"] == "committed" and not _has_rollback_root(gen, controls.retained):
            raise Blocker(f"cannot expire a generation without live rollback history: {gen}")


def _protect_ocr_control_refs(store, pointer, control_hashes):
    protected = set()
    protected.update(ref["path"] for ref in pointer.get("resources", []))
    ids_payload = None
    for name in (IDS, AUTOMATION, CONSUMER):
        payload, control_raw = read_json(store, name, required=(name == IDS))
        control_hashes[name] = digest(control_raw) if control_raw is not None else None
        if payload is None:
            continue
        if name == IDS:
            ids_payload = payload
        for ref in schema(payload, name):
            if ref["bucket"] == BUCKET:
                protected.add(ref["path"])
    if pointer["release"] not in ids_payload.get("resources", []):
        raise Blocker("stable OCR ID registry does not retain the current release")
    return protected


def _protect_ocr_generations(store, protected, controls, kept, open_intents, sizes, *, verify_contents):
    for gen in kept:
        protected.update(kept_closure(store, gen, sizes, verify_contents=verify_contents))
    for gen in open_intents:
        # The intent (including `merge_unpromoted_intent` carry-over) is the
        # authoritative member list for an interrupted upload. Its release may
        # be incomplete, so it is deliberately not treated as a closure root.
        intent = controls.intents[gen]
        members, _ = intent_members(intent["payload"], intent["path"], sizes, strict=False)
        protected.update(members)
        protected.add(intent["path"])
    # Deferred generations keep their control roots too; only the explicit
    # expiration set may remove history in this run.
    for gen in kept:
        protected.add(controls.intents[gen]["path"])
        if gen in controls.retained:
            protected.add(controls.retained[gen]["path"])


def _expired_ocr_summary(expiring, controls, sizes):
    expired = {}
    for gen in expiring:
        intent = controls.intents[gen]
        members, missing = intent_members(intent["payload"], intent["path"], sizes, strict=False)
        for path in (f"releases/ocr-{gen}/manifest.json", f"indexes/ocr/{gen}/OCR.sqlite3"):
            if path in sizes:
                members.add(path)
            else:
                missing.add(path)
        expired[gen] = {"members": len(members), "missing": len(missing), "bytes": sum(sizes[path] for path in members),
                        "intent": intent["path"],
                        "retained": controls.retained[gen]["path"] if gen in controls.retained else None}
    return expired


def _ocr_candidates(sizes, protected, chain, controls, reset_tombstones):
    # A reset tombstone has discarded its old member list. It proves only that
    # control was withdrawn, not that any surviving unreferenced data is safe
    # to erase. Fail closed instead of laundering an orphan into a candidate.
    unproven = 0
    if reset_tombstones:
        unproven = len(sorted(path for path in sizes if path not in protected))
        protected.update(sizes)
    candidates = sorted(path for path in sizes if path not in protected)
    release_generations = {
        path[len("releases/ocr-"):].split("/", 1)[0]
        for path in sizes
        if path.startswith("releases/ocr-") and path.endswith("/manifest.json")
    }
    unknown = sorted(release_generations - set(chain) - set(controls.intents) - set(controls.retained))
    if unknown:
        raise Blocker(f"OCR releases outside the current history: {', '.join(unknown[:3])}")
    if any(path.startswith("control/") for path in candidates):
        raise Blocker("managed candidate list unexpectedly contains control documents")
    return candidates, unproven


def _retirement_savings(raw, retired):
    return max(0, len(raw) - len(json.dumps(retired, ensure_ascii=False, sort_keys=True).encode() + b"\n"))


def _plan_ocr_retirement(expiring, controls):
    # Both control roots stay as small retired audit records. Stripping their
    # resources before data deletion keeps the four-bucket graph complete
    # during an interrupted run and never leaves a dangling reference.
    retire_intents, retire_retention = set(), set()
    control_bytes = 0
    for gen in expiring:
        intent = controls.intents[gen]
        if intent["status"] == "committed":
            retire_intents.add(intent["path"])
            control_bytes += _retirement_savings(intent["raw"], retired_intent(intent["payload"], now()))
        if _has_rollback_root(gen, controls.retained):
            history = controls.retained[gen]
            retire_retention.add(history["path"])
            control_bytes += _retirement_savings(history["raw"], retired_retention(history["raw"], now()))
    return sorted(retire_intents), sorted(retire_retention), control_bytes


def plan(store, *, keep_generations=2, limit=0, include_staging=False,
         client=None, verify_live=True, verify_contents=False):
    """Build a plan without writing or deleting anything."""
    pointer, pointer_raw, rollout_raw = _read_ocr_plan_inputs(store, keep_generations, limit)
    if pointer is None:
        return _plan_empty_ocr(store, client, verify_live)
    generation = _validate_ocr_pointer(store, pointer, pointer_raw)
    sizes = inventory(store, include_staging)
    controls = _read_ocr_controls(store, pointer_raw, rollout_raw)
    chain = _ocr_parent_chain(pointer, generation, controls.intents)
    reset_tombstones, open_intents = _check_ocr_history(store, generation, chain, controls)
    frontier = _ocr_frontier(chain, controls, sizes, keep_generations, limit, reset_tombstones)
    _check_ocr_rollback_roots(generation, frontier, controls)

    protected = _protect_ocr_control_refs(store, pointer, controls.hashes)
    _protect_ocr_generations(store, protected, controls, frontier.kept + frontier.deferred, open_intents, sizes,
                             verify_contents=verify_contents)
    expired = _expired_ocr_summary(frontier.expiring, controls, sizes)
    candidates, unproven = _ocr_candidates(sizes, protected, chain, controls, reset_tombstones)
    retire_intents, retire_retention, control_bytes = _plan_ocr_retirement(frontier.expiring, controls)
    allowed_control = sorted(set(retire_intents) | set(retire_retention))
    candidate_bytes = sum(sizes[path] for path in candidates)
    live = accept_live(client, generation) if verify_live else None
    if store.read_bytes(BUCKET, CURRENT) != pointer_raw:
        raise Blocker("OCR pointer changed during live-consumer acceptance")

    return {
        "version": 1, "kind": "ccrd-ocr-gc-plan", "observed_at": now(),
        "bucket": BUCKET, "current": generation, "parent": pointer.get("parent"),
        "keep_generations": keep_generations,
        "kept": frontier.kept, "expiring": frontier.expiring, "deferred": frontier.deferred,
        "live": {"checked": bool(verify_live), "generation": generation,
                 "ready": live.get("ready") if live else None,
                 "loaded_sources": live.get("loaded_sources") if live else None},
        "objects": {"managed": len(sizes), "managed_bytes": sum(sizes.values()),
                    "protected": len(protected), "candidates": len(candidates),
                    "candidate_bytes": candidate_bytes,
                    "control_candidates": len(allowed_control), "control_bytes": control_bytes,
                    "total_reclaimable_bytes": candidate_bytes + control_bytes},
        "candidates": candidates,
        "candidate_sizes": {path: sizes[path] for path in candidates},
        "control_candidates": allowed_control,
        "retire_intents": retire_intents,
        "retire_retention": retire_retention,
        "expired": expired,
        "generations": {"total": len(chain), "kept": len(frontier.kept),
                        "expiring": len(frontier.expiring), "deferred": len(frontier.deferred),
                        "already_retired": frontier.already_retired,
                        "completed": frontier.completed,
                        "open_intents": open_intents, "reset_tombstones": reset_tombstones},
        'reset_history_safety_hold': {'active': bool(reset_tombstones),
            'unproven_objects': unproven, 'held_generations': frontier.held_expiring,
            'automatic_deletion_blocked': bool(unproven or frontier.held_expiring)},
        "limit": limit,
        "control_snapshot": sorted(controls.snapshot),
        'control_hashes': controls.hashes,
        'protected_sizes': {path: sizes[path] for path in protected if path in sizes},
        "legacy_generations": legacy_inventory(store),
        "deletion_enabled": False,
    }


def retired_retention(raw, stamp):
    history = json.loads(raw)
    retired = {key: value for key, value in history.items() if key not in {"resources"}}
    retired["status"] = "retired"
    retired["resources"] = []
    retired["retired_at"] = stamp
    retired["release"] = history.get("resources", [None])[0]
    return retired


def retired_intent(intent, stamp):
    retired = {key: value for key, value in intent.items() if key not in {"resources"}}
    retired["status"] = "retired"
    retired["resources"] = []
    retired["retired_at"] = stamp
    return retired


def _require_clear(store, chm_guard):
    reader_gc_chm_window.require_clear(store)
    if chm_guard:
        chm_guard(store)


def _apply_empty_ocr(store, report, client):
    if read_json(store, CURRENT, required=False)[0] is not None or store.list_files(BUCKET, lifecycle.MANAGED_PREFIXES):
        raise Blocker('OCR library changed after empty plan')
    if client is not None:
        accept_live(client, None)
    report.update(applied=True, complete=True, deleted={'objects': 0, 'bytes': 0, 'control': 0})
    return report


def _ocr_apply_snapshot(store, report, client):
    if client is not None:
        accept_live(client, report["current"])
    pointer, _ = read_json(store, CURRENT)
    if pointer.get("generation") != report["current"]:
        raise Blocker("OCR pointer changed before deletion")
    current_control = set(store.list_files(BUCKET, (INTENT_PREFIX,))) \
        | set(store.list_files(BUCKET, (RETENTION_PREFIX,)))
    if current_control != set(report["control_snapshot"]):
        raise Blocker("OCR control history changed before deletion")
    return current_control


def _read_ocr_apply_history(store, current_control, report):
    all_intents, all_retained = {}, {}
    for path in sorted(current_control):
        value, _ = read_json(store, path, cached=True)
        if path.startswith(INTENT_PREFIX):
            gen = generation_of(path, INTENT_PREFIX)
            all_intents[gen] = {'path': path, 'payload': value}
        else:
            gen = generation_of(path, RETENTION_PREFIX)
            all_retained[gen] = {'path': path, 'payload': value}
    chain, cursor = set(), report['current']
    while cursor:
        if cursor in chain or cursor not in all_intents:
            raise Blocker('OCR parent chain changed before deletion')
        chain.add(cursor)
        cursor = all_intents[cursor]['payload'].get('expected_parent')
    return chain, all_intents, all_retained


def _recheck_ocr_reset_history(store, chain, all_intents, all_retained, expected_controls):
    # Never trust a plan-supplied flag alone: re-derive whether this exact
    # control snapshot contains out-of-chain reset tombstones before writing.
    # Historical reset records do not confer any deletion authority.
    reset_cache, actual_tombstones = {}, []
    for gen, item in sorted(all_intents.items()):
        if gen in chain:
            continue
        status = item['payload'].get('status')
        if status == 'uploading':
            continue
        if status != 'retired':
            raise Blocker('committed generation is outside the current parent chain: ' + gen)
        receipt_path, receipt_sha = reset_tombstone_receipt(store, gen, item, all_retained.get(gen), reset_cache)
        if expected_controls.get(receipt_path) != receipt_sha:
            raise Blocker('reset history receipt was not pinned by the plan')
        actual_tombstones.append(gen)
    if any(gen not in chain and gen not in actual_tombstones for gen in all_retained):
        raise Blocker('retained generation is outside the current parent chain')
    return actual_tombstones


def _apply_empty_ocr_reset(report, actual_tombstones, client, barrier):
    hold = report.get('reset_history_safety_hold')
    if (actual_tombstones != report.get('generations', {}).get('reset_tombstones')
            or not isinstance(hold, dict) or hold.get('active') is not True
            or hold.get('automatic_deletion_blocked') is not False
            or type(hold.get('unproven_objects')) is not int or hold['unproven_objects'] != 0
            or hold.get('held_generations') != []
            or any(report.get(field) for field in ('candidates', 'expiring', 'retire_intents',
                                                   'retire_retention', 'control_candidates'))):
        raise Blocker('reset history is only eligible for an explicitly proven empty apply')
    # An empty apply has no data/control mutation. Check the consumer and
    # exact pinned controls once more and return without a deletion phase.
    barrier()
    if client is not None:
        accept_live(client, report['current'])
        report['live_after'] = {'checked': True, 'generation': report['current'], 'ready': True}
    report.update(applied=True, complete=True, deletion_enabled=True,
                  batches=[], accepted={'objects': 0, 'bytes': 0},
                  deleted={'objects': 0, 'bytes': 0, 'control': 0,
                           'intents_retired': 0, 'retention_retired': 0}, finished_at=now())
    return report


def _retire_ocr_intent(store, gen, retire_set, expected_controls):
    path = f"{INTENT_PREFIX}{gen}.json"
    intent, _ = read_json(store, path)
    if intent.get("generation") != gen:
        raise Blocker(f"intent generation changed before retirement: {path}")
    if path in retire_set:
        if intent.get("status") != "committed":
            raise Blocker(f"intent changed before retirement: {path}")
        reader_gc_chm_window.require_clear(store)
        store.put_json(BUCKET, path, retired_intent(intent, now()))
        expected_controls[path] = digest(store.read_bytes(BUCKET, path))
    elif intent.get("status") != "retired":
        raise Blocker(f"unexpected intent status before cleanup: {path}")


def _retire_ocr_retention(store, gen, retention_set, expected_controls):
    path = f"{RETENTION_PREFIX}{gen}.json"
    try:
        history, raw = read_json(store, path)
    except Blocker:
        history, raw = None, None
    if path in retention_set:
        if history is None or history.get("status", "committed") != "committed":
            raise Blocker(f"retention changed before retirement: {path}")
        reader_gc_chm_window.require_clear(store)
        store.put_json(BUCKET, path, retired_retention(raw, now()))
        expected_controls[path] = digest(store.read_bytes(BUCKET, path))
    elif history is not None and history.get("status") != "retired":
        raise Blocker(f"unexpected retention status before cleanup: {path}")


def _verify_ocr_retirement(store, gen, retention_set):
    intent_path = f"{INTENT_PREFIX}{gen}.json"
    intent, _ = read_json(store, intent_path)
    if intent.get("status") != "retired" or intent.get("resources") != []:
        raise RuntimeError(f"intent retirement readback failed: {intent_path}")
    retention_path = f"{RETENTION_PREFIX}{gen}.json"
    if retention_path in retention_set:
        history, _ = read_json(store, retention_path)
        if history.get("status") != "retired" or history.get("resources") != []:
            raise RuntimeError(f"retention retirement readback failed: {retention_path}")


def _retire_ocr_controls(store, report, expected_controls):
    retire = sorted(set(report.get("retire_intents", [])))
    retire_retention = sorted(set(report.get("retire_retention", [])))
    allowed_retire = {f"{INTENT_PREFIX}{gen}.json" for gen in report["expiring"]}
    allowed_retention = {f"{RETENTION_PREFIX}{gen}.json" for gen in report["expiring"]}
    retire_set, retention_set = set(retire), set(retire_retention)
    if not retire_set <= allowed_retire or not retention_set <= allowed_retention:
        raise Blocker("refusing to rewrite an unexpected control document")
    for gen in report["expiring"]:
        _retire_ocr_intent(store, gen, retire_set, expected_controls)
        _retire_ocr_retention(store, gen, retention_set, expected_controls)
    for gen in report["expiring"]:
        _verify_ocr_retirement(store, gen, retention_set)
    return len(retire), len(retire_retention)


def _verify_ocr_deletions(store, report, candidates):
    if candidates:
        remaining = inventory(store, True)
        if any(path in remaining for path in candidates):
            raise RuntimeError("data deletion readback failed")
        if any(remaining.get(path) != size for path, size in report['protected_sizes'].items()):
            raise RuntimeError('retained CCRD object disappeared or changed during collection')


def _mark_batches_verified(report):
    for batch in report['batches']:
        batch['status'] = 'verified-deleted'
    report['complete'] = True


def _delete_ocr_data(store, report, barrier, retired_counts, *, client, checkpoint, batch_size, chm_guard):
    candidates = list(report.get("candidates", []))
    if any(path.startswith("control/") for path in candidates):
        raise Blocker("refusing to delete a control document as data")
    deleted_objects = 0
    deleted_bytes = 0
    report['batches'] = []
    report['complete'] = False
    try:
        for start in range(0, len(candidates), batch_size):
            barrier()
            paths = candidates[start:start + batch_size]
            batch = {'paths': paths, 'status': 'submitted'}
            report['batches'].append(batch)
            if checkpoint:
                checkpoint(report)
            _require_clear(store, chm_guard)
            store.delete(BUCKET, paths)
            batch['status'] = 'accepted'
            deleted_bytes += sum(report.get('candidate_sizes', {}).get(path, 0) for path in paths)
            deleted_objects += len(paths)
            report['accepted'] = {'objects': deleted_objects, 'bytes': deleted_bytes}
            if checkpoint:
                checkpoint(report)
        _verify_ocr_deletions(store, report, candidates)
        barrier()
        if client is not None:
            accept_live(client, report['current'])
            report['live_after'] = {'checked': True, 'generation': report['current'], 'ready': True}
        _mark_batches_verified(report)
    finally:
        report["deleted"] = {"objects": deleted_objects if report['complete'] else 0,
                             "bytes": deleted_bytes if report['complete'] else 0,
                             "control": 0, "intents_retired": retired_counts[0],
                             "retention_retired": retired_counts[1]}
        report["finished_at"] = now()
    report["deletion_enabled"] = True
    report["applied"] = True
    return report


def apply(store, report, *, client=None, checkpoint=None, batch_size=500, chm_guard=None):
    """Retire expired control roots, then delete the planned data objects.

    The caller holds the publish-ccrd-index lock. The pointer, the control
    document set and the live generation are rechecked here as the last write
    barrier. Control roots become small retired audit records; data deletion
    is the only destructive step.
    """
    if report.get("kind") != "ccrd-ocr-gc-plan" or report.get("bucket") != BUCKET:
        raise ValueError("not a CCRD OCR GC plan")
    _require_clear(store, chm_guard)
    if not 1 <= batch_size <= 1000:
        raise ValueError('invalid CCRD deletion batch size')
    if report.get('reason') == 'no-active-ocr-library':
        return _apply_empty_ocr(store, report, client)

    current_control = _ocr_apply_snapshot(store, report, client)
    expected_controls = dict(report['control_hashes'])

    def barrier():
        _require_clear(store, chm_guard)
        controls = set(store.list_files(BUCKET, (INTENT_PREFIX, RETENTION_PREFIX)))
        if controls != set(report['control_snapshot']):
            raise Blocker('OCR control history changed during deletion')
        for path, expected in expected_controls.items():
            _, raw = read_json(store, path, required=expected is not None,
                               cached=path.startswith((INTENT_PREFIX, RETENTION_PREFIX)))
            if (digest(raw) if raw is not None else None) != expected:
                raise Blocker('OCR control content changed before deletion: ' + path)

    barrier()
    chain, intents, retained = _read_ocr_apply_history(store, current_control, report)
    tombstones = _recheck_ocr_reset_history(store, chain, intents, retained, expected_controls)
    if tombstones:
        return _apply_empty_ocr_reset(report, tombstones, client, barrier)

    retired_counts = _retire_ocr_controls(store, report, expected_controls)
    return _delete_ocr_data(store, report, barrier, retired_counts, client=client, checkpoint=checkpoint,
                            batch_size=batch_size, chm_guard=chm_guard)


def write_journal(store, report):
    stamp = report["observed_at"].replace(":", "").replace("-", "")
    run = os.environ.get("GITHUB_RUN_ID", "local")
    path = f"{JOURNAL_PREFIX}{stamp}-{run}-{str(report['current'])[:12]}.json"
    store.put_json(BUCKET, path, report)
    report["journal"] = path
    return path



LEGACY_CURRENT = "current.json"
LEGACY_PREFIX = "generations/"
INDEX_PREFIXES = (LEGACY_PREFIX, 'indexes/newspapers/')
LEGACY_JOURNAL_PREFIX = "reports/ccrd-legacy-gc/"
SOURCES_URL = "https://vomebook-search.hf.space/api/sources"


def _legacy_pointer_databases(databases):
    if not isinstance(databases, dict) or set(databases) != {"CCRD", "CW"}:
        raise Blocker("legacy CCRD pointer must name CCRD and CW")
    refs, active_dirs = {}, set()
    for name, item in databases.items():
        if not isinstance(item, dict):
            raise Blocker(f"legacy CCRD pointer has no {name} identity")
        path = item.get("path", "")
        match = re.fullmatch(r"generations/([^/]+)/(CCRD|CW)\.sqlite3", path)
        if not match or match.group(2) != name:
            raise Blocker(f"legacy CCRD pointer has an invalid {name} path")
        if (type(item.get("documents")) is not int or item["documents"] < 1
                or item.get("fts_rows") != item["documents"]):
            raise Blocker(f"legacy CCRD pointer has invalid {name} counts")
        ref = {"bucket": BUCKET, "path": path, "sha256": item.get("sha256"),
               "bytes": item.get("bytes"), "role": "runtime"}
        lifecycle.resource(ref)
        refs[path] = ref
        active_dirs.add(match.group(1))
    return refs, active_dirs


def legacy_pointer(store):
    payload, raw = read_json(store, LEGACY_CURRENT)
    if payload.get('format') == 2:
        refs = schema(payload, LEGACY_CURRENT)
        generation = payload['generation']
        if not re.fullmatch(r'ccrd-four-[0-9a-f]{64}', generation):
            raise Blocker('four-source pointer has an invalid generation')
        return payload, raw, {ref['path']: ref for ref in refs}, {generation}
    if payload.get("format") != 1 or payload.get("tokenizer_version") != lifecycle.TOKENIZER:
        raise Blocker("legacy CCRD pointer has an unknown format or tokenizer")
    refs, active_dirs = _legacy_pointer_databases(payload.get("databases"))
    return payload, raw, refs, active_dirs


def _index_identity(ref):
    return ref['bytes'], ref['sha256']


def _four_source_manifest(store, directory, path, payload, raw, sizes):
    refs = schema(payload, path)
    members = {path, *(ref['path'] for ref in refs)}
    missing = members - sizes.keys()
    for ref in refs:
        if ref['path'] in sizes:
            require_member(sizes, ref, path)
    previous = payload.get('previous_index_manifest_sha256')
    if not re.fullmatch(r'[0-9a-f]{64}', str(previous)):
        raise Blocker(path + ': missing exact previous index manifest')
    # Four-source manifests use content identity and parent hashes. S3's
    # immutable object timestamp orders branches without changing the schema.
    created = getattr(store, 'object_modified', {}).get((BUCKET, path))
    if created is None:
        created = datetime.min.replace(tzinfo=timezone.utc)
    return {'dir': directory, 'path': path, 'created': created, 'refs': members,
            'missing': missing, 'databases': payload['databases'], 'raw_bytes': len(raw),
            'sha256': digest(raw), 'previous_sha256': previous,
            'member_identities': {ref['path']: _index_identity(ref) for ref in refs}}


def _legacy_manifest_created_at(path, payload):
    if payload.get("created_at") is None:
        raise Blocker(f"{path}: generation has no created_at")
    try:
        created = datetime.fromisoformat(str(payload["created_at"]).replace("Z", "+00:00"))
    except ValueError:
        raise Blocker(f"{path}: invalid created_at")
    if created.tzinfo is None:
        raise Blocker(f'{path}: created_at must include a timezone')
    return created


def _legacy_manifest_members(path, databases, sizes):
    if not isinstance(databases, dict) or set(databases) != {"CCRD", "CW"}:
        raise Blocker(f"{path}: generation must name CCRD and CW")
    refs, missing, identities = {path}, set(), {}
    for name, item in databases.items():
        if not isinstance(item, dict):
            raise Blocker(f"{path}: invalid {name} identity")
        db_path = item.get("path", "")
        if (not db_path.startswith(LEGACY_PREFIX) or not db_path.endswith(f"/{name}.sqlite3")
                or type(item.get("documents")) is not int or item["documents"] < 1
                or item.get("fts_rows") != item["documents"]):
            raise Blocker(f"{path}: invalid {name} identity")
        ref = {"bucket": BUCKET, "path": db_path, "sha256": item.get("sha256"),
               "bytes": item.get("bytes"), "role": "runtime"}
        lifecycle.resource(ref)
        refs.add(db_path)
        identities[db_path] = _index_identity(ref)
        if db_path not in sizes:
            missing.add(db_path)
        elif sizes[db_path] != ref["bytes"]:
            raise Blocker(f"{path}: {name} size differs from its manifest")
    return refs, missing, identities


def legacy_manifest(store, directory, sizes):
    path = f"generations/{directory}/manifest.json"
    if path not in sizes:
        raise Blocker(f"missing legacy generation manifest: {path}")
    payload, raw = read_json(store, path, cached=True)
    if payload.get('format') == 2:
        return _four_source_manifest(store, directory, path, payload, raw, sizes)
    if payload.get("format") != 1 or payload.get("tokenizer_version") != lifecycle.TOKENIZER:
        raise Blocker(f"{path}: unknown legacy generation schema")
    created = _legacy_manifest_created_at(path, payload)
    databases = payload.get("databases")
    refs, missing, identities = _legacy_manifest_members(path, databases, sizes)
    return {"dir": directory, "path": path, "created": created, "refs": refs,
            "missing": missing, "databases": databases, "raw_bytes": len(raw), 'sha256': digest(raw),
            'member_identities': identities}


def legacy_tree(store):
    sizes = {}
    try:
        files = store.list_files(BUCKET, INDEX_PREFIXES)
    except Exception as error:
        raise Blocker(f"cannot inventory {LEGACY_PREFIX} ({type(error).__name__})") from None
    for path in files:
        known = getattr(store, "object_sizes", {}).get((BUCKET, path))
        if type(known) is int and known >= 0:
            sizes[path] = known
            continue
        try:
            sizes[path] = store.stat(BUCKET, path)
        except FileNotFoundError:
            continue
    dirs = {}
    for path in sizes:
        parts = path.split("/")
        if len(parts) >= 3 and parts[0] == "generations":
            dirs.setdefault(parts[1], set()).add(path)
    return sizes, dirs


def _legacy_live_bucket(status, pointer):
    bucket = status.get("bucket") or {}
    expected_sources = set(pointer['databases'])
    four_source = pointer.get('format') == 2
    if (status.get("ready") is not True or bucket.get("state") != "ready"
            or bucket.get("source") not in ({'space-activation', 'bucket-pointer'} if four_source else {'bucket-pointer'})
            or set(bucket.get("sources") or []) != expected_sources
            or not expected_sources <= set(status.get("loaded_sources") or [])):
        raise Blocker("live CCRD is not serving the bucket legacy pointer")
    if four_source:
        _check_four_source_activation(bucket, pointer)
    return bucket


def _check_four_source_activation(bucket, pointer):
    if (bucket.get('generation') != pointer['generation']
            or bucket.get('base_metadata_sha256') != pointer['base_metadata_sha256']):
        raise Blocker('live CCRD has not loaded the exact four-source index generation')


def _legacy_live_counts(client, pointer):
    sources = client.get(SOURCES_URL, headers={"Cache-Control": "no-cache"}, timeout=60)
    sources.raise_for_status()
    rows = sources.json()
    if isinstance(rows, dict):
        rows = rows.get("sources", [])
    counts = {row.get("slug"): row.get("count") for row in rows if isinstance(row, dict)}
    expected = {name: item['documents'] for name, item in pointer['databases'].items()}
    if any(counts.get(name) != expected[name] for name in expected):
        raise Blocker("live CCRD source counts differ from the bucket legacy pointer")
    return counts


def legacy_live(client, pointer):
    if client is None:
        raise Blocker("live CCRD status was not checked")
    bucket = _legacy_live_bucket(live_projection(client), pointer)
    counts = _legacy_live_counts(client, pointer)
    return {"bucket": bucket, "counts": counts, "checked_at": now()}


def index_control_pins(store, *, bootstrap_pins=None, collection_pins=None):
    """Collect declared index refs; verification modes may inspect v2 pin members."""
    if bootstrap_pins is not None and collection_pins is not None:
        raise ValueError('bootstrap report and collection pin verification are mutually exclusive')
    pin_records = bootstrap_pins if bootstrap_pins is not None else collection_pins
    paths = store.list_files(BUCKET, ('control/',))
    hashes, refs = {}, {}
    for path in sorted(paths):
        is_pin = path.startswith(raw_pin.PIN_PREFIX)
        payload, raw = read_json(store, path, cached=not is_pin)
        hashes[path] = digest(raw)
        declared = schema(payload, path)
        if pin_records is not None and is_pin:
            if payload['kind'] != raw_pin.BOOTSTRAP_KIND:
                raise Blocker('raw staging pin member verification only supports v2 bootstrap pins')
            pin_records[path] = len(raw), declared
        for ref in declared:
            key = ref['path']
            if ref['bucket'] == BUCKET and key.startswith(INDEX_PREFIXES):
                if (pin_records is not None and key in refs
                        and _index_identity(refs[key]) != _index_identity(ref)):
                    raise Blocker('conflicting index control pin member identity: ' + key)
                refs[key] = ref
    return hashes, refs


def _check_pin_identity(pinned_identities, path, identity):
    if path in pinned_identities and pinned_identities[path] != identity:
        raise Blocker('conflicting bootstrap pin and retained index identity: ' + path)


def _bootstrap_verification(store, bootstrap_pins):
    verification = {}
    if bootstrap_pins is not None:
        try:
            verification['verified_bootstrap_pins'] = bootstrap_retention.verify_closure(store, bootstrap_pins)
            verification['consistency'] = 'separate object observations, not an atomic snapshot'
        except bootstrap_retention.VerificationError as error:
            raise Blocker(str(error)) from None
    return verification


def _collection_verification(store, collection_pins):
    verification = {}
    if collection_pins is not None:
        verification['verified_collection_pins'] = []
        if collection_pins:
            try:
                verification['verified_collection_pins'] = bootstrap_retention.verify_closure(
                    store, collection_pins)
            except bootstrap_retention.VerificationError as error:
                raise Blocker(str(error)) from None
    return verification


def _legacy_plan_manifests(store, sizes, dirs, active_refs, active_dirs):
    for ref in active_refs.values():
        require_member(sizes, ref, "legacy pointer")
    if not active_dirs or any(d not in dirs for d in active_dirs):
        raise Blocker("legacy pointer names a missing generation directory")
    manifests = {}
    for directory, files in dirs.items():
        if f"generations/{directory}/manifest.json" in files:
            manifests[directory] = legacy_manifest(store, directory, sizes)
    return manifests


def _protect_active_index(pointer, pointer_raw, active_dirs, manifests, dirs, protected):
    for directory in active_dirs:
        protected.update(dirs[directory])
        manifest = manifests.get(directory)
        if manifest is None:
            raise Blocker(f"active legacy generation lacks a manifest: {directory}")
        if manifest["missing"]:
            raise Blocker(f"active legacy generation is incomplete: {directory}")
        if pointer.get('format') == 2 and manifest['sha256'] != digest(pointer_raw):
            raise Blocker('current four-source manifest differs from its pointer')
        protected.update(manifest["refs"])


def _keep_legacy_history(pointer, manifests, active_dirs, ordered, keep_old):
    kept_old = []
    by_hash = {item['sha256']: directory for directory, item in manifests.items()}
    parent_hash = pointer.get('previous_index_manifest_sha256')
    while parent_hash and len(kept_old) < keep_old:
        parent = by_hash.get(parent_hash)
        if parent is None or parent in active_dirs or parent in kept_old:
            raise Blocker('exact index rollback ancestor is missing or cyclic')
        kept_old.append(parent)
        parent_hash = manifests[parent].get('previous_sha256')
    for directory in ordered:
        if len(kept_old) >= keep_old:
            break
        if directory not in kept_old:
            kept_old.append(directory)
    return kept_old


def _legacy_frontier(pointer, manifests, active_dirs, keep_generations, limit):
    candidates = [d for d in manifests if d not in active_dirs]
    ordered = sorted(candidates, key=lambda d: (manifests[d]["created"], d), reverse=True)
    keep_old = max(0, keep_generations - len(active_dirs))
    kept = _keep_legacy_history(pointer, manifests, active_dirs, ordered, keep_old)
    remaining = [d for d in ordered if d not in kept]
    oldest = sorted(remaining, key=lambda d: (manifests[d]["created"], d))
    expiring = oldest[:limit] if limit else oldest
    return kept, expiring, oldest[len(expiring):]


def _protect_legacy_history(kept, manifests, dirs, protected):
    for directory in kept:
        if manifests[directory]["missing"]:
            raise Blocker(f"kept legacy generation is incomplete: {directory}")
        protected.update(dirs[directory])
        protected.update(manifests[directory]["refs"])
    for directory in kept:
        protected.add(manifests[directory]["path"])


def _expand_index_pins(manifests, dirs, protected, pinned_identities):
    # A retained manifest can reference databases outside its own generation.
    # Expand any manifest pinned by a rollout before choosing deletion targets.
    pending = [item for item in manifests.values() if item['path'] in protected]
    visited = set()
    while pending:
        item = pending.pop()
        if item['path'] in visited:
            continue
        visited.add(item['path'])
        if item['missing']:
            raise Blocker('retained index manifest is incomplete: ' + item['path'])
        _check_pin_identity(pinned_identities, item['path'], (item['raw_bytes'], item['sha256']))
        for path in pinned_identities.keys() & item['member_identities'].keys():
            _check_pin_identity(pinned_identities, path, item['member_identities'][path])
        protected.update(item['refs'])
        protected.update(dirs[item['dir']])
        pending.extend(other for other in manifests.values()
                       if other['path'] in protected and other['path'] not in visited)


def _legacy_candidates(sizes, protected, *, verify_bootstrap_pins=False):
    candidates = [] if verify_bootstrap_pins else sorted(
        path for path in sizes if path.startswith(INDEX_PREFIXES) and path not in protected)
    if any(path.startswith("control/") for path in candidates):
        raise Blocker("legacy candidate list unexpectedly contains control documents")
    return candidates


def _legacy_rows(sizes, dirs, manifests, active_dirs, kept_old, expiring, deferred):
    rows = []
    for directory in sorted(dirs):
        manifest = manifests.get(directory)
        rows.append({"directory": directory,
                     "created_at": manifest["created"].isoformat() if manifest else None,
                     "bytes": sum(sizes[path] for path in dirs[directory]),
                     "documents": manifest["databases"] if manifest else None,
                     "state": ("current" if directory in active_dirs else
                               "kept" if directory in kept_old else
                               "expiring" if directory in expiring else
                               "deferred" if directory in deferred else
                               "orphan")})
    return rows


def _validate_legacy_retention(keep_generations, limit):
    if type(keep_generations) is not int or keep_generations < 1:
        raise ValueError("keep-generations must be a positive integer for legacy generations")
    if type(limit) is not int or limit < 0:
        raise ValueError("limit must not be negative")


def _legacy_control_pins(store, sizes, active_refs, bootstrap_pins, *, collection_pins=None):
    control_hashes, control_refs = index_control_pins(
        store, bootstrap_pins=bootstrap_pins, collection_pins=collection_pins)
    pin_records = bootstrap_pins if bootstrap_pins is not None else collection_pins
    if pin_records is None and any(path.startswith(raw_pin.PIN_PREFIX) for path in control_hashes):
        raise Blocker('raw staging pin member verification is report-only; collection remains blocked')
    for ref in control_refs.values():
        require_member(sizes, ref, 'index control pin')
    pinned_identities = {ref['path']: _index_identity(ref)
                         for _, refs in (pin_records or {}).values() for ref in refs}
    for path in pinned_identities.keys() & active_refs.keys():
        _check_pin_identity(pinned_identities, path, _index_identity(active_refs[path]))
    return control_hashes, control_refs, pinned_identities


def legacy_plan(store, *, keep_generations=2, limit=0, client=None, verify_live=True,
                verify_bootstrap_pins=False, verify_collection_pins=False):
    if verify_bootstrap_pins and verify_collection_pins:
        raise ValueError('bootstrap report and collection pin verification are mutually exclusive')
    _validate_legacy_retention(keep_generations, limit)
    pointer, pointer_raw, active_refs, active_dirs = legacy_pointer(store)
    sizes, dirs = legacy_tree(store)
    manifests = _legacy_plan_manifests(store, sizes, dirs, active_refs, active_dirs)
    bootstrap_pins = {} if verify_bootstrap_pins else None
    collection_pins = {} if verify_collection_pins else None
    control_hashes, control_refs, pinned_identities = _legacy_control_pins(
        store, sizes, active_refs, bootstrap_pins, collection_pins=collection_pins)
    protected = set(active_refs)
    protected.update(control_refs)
    _protect_active_index(pointer, pointer_raw, active_dirs, manifests, dirs, protected)

    kept_old, expiring, deferred = _legacy_frontier(pointer, manifests, active_dirs, keep_generations, limit)
    _protect_legacy_history(kept_old + deferred, manifests, dirs, protected)
    _expand_index_pins(manifests, dirs, protected, pinned_identities)
    generation_candidates = _legacy_candidates(sizes, protected,
                                               verify_bootstrap_pins=verify_bootstrap_pins)
    live = legacy_live(client, pointer) if verify_live else None
    verification = _bootstrap_verification(store, bootstrap_pins)
    verification.update(_collection_verification(store, collection_pins))
    if store.read_bytes(BUCKET, LEGACY_CURRENT) != pointer_raw:
        raise Blocker("legacy CCRD pointer changed during planning")

    rows = _legacy_rows(sizes, dirs, manifests, active_dirs, kept_old, expiring, deferred)
    return {
        "version": 1, "kind": BOOTSTRAP_REPORT_KIND if verify_bootstrap_pins else "ccrd-legacy-gc-plan",
        "scope": "legacy-generations", "observed_at": now(), "bucket": BUCKET, "current_dirs": sorted(active_dirs),
        "pointer_sha256": digest(pointer_raw),
        "documents": {name: item['documents'] for name, item in pointer['databases'].items()},
        "live": live, "keep_generations": keep_generations,
        "kept": kept_old, "expiring": expiring, "deferred": deferred,
        "generations": rows,
        "objects": {"managed": len(sizes), "managed_bytes": sum(sizes.values()),
                    "protected": len(protected),
                    "candidates": len(generation_candidates),
                    "candidate_bytes": sum(sizes[path] for path in generation_candidates),
                    "total_reclaimable_bytes": sum(sizes[path] for path in generation_candidates)},
        "candidates": generation_candidates,
        "candidate_sizes": {path: sizes[path] for path in generation_candidates},
        "inventory_snapshot": sorted(sizes),
        "protected_sizes": {path: sizes[path] for path in protected if path in sizes},
        'manifest_hashes': {item['path']: item['sha256'] for item in manifests.values()},
        'control_hashes': control_hashes,
        "deletion_enabled": False,
        **verification,
    }


def _legacy_apply_inputs(store, report, client):
    pointer, pointer_raw, _, _ = legacy_pointer(store)
    if digest(pointer_raw) != report["pointer_sha256"]:
        raise Blocker("legacy CCRD pointer changed before deletion")
    if client is not None:
        legacy_live(client, pointer)
    sizes, _ = legacy_tree(store)
    if sorted(sizes) != report["inventory_snapshot"]:
        raise Blocker("legacy generations inventory changed before deletion")
    for path, size in report["protected_sizes"].items():
        if sizes.get(path) != size:
            raise Blocker(f"kept legacy object changed before deletion: {path}")
    candidates = list(report.get("candidates", []))
    if any(not path.startswith(INDEX_PREFIXES) for path in candidates):
        raise Blocker("refusing to delete outside managed index prefixes")
    return pointer, candidates


def _verify_legacy_deletions(store, report, candidates):
    remaining, _ = legacy_tree(store)
    if set(candidates) & remaining.keys():
        raise RuntimeError("legacy deletion readback failed")
    if any(remaining.get(path) != size for path, size in report['protected_sizes'].items()):
        raise RuntimeError('retained legacy object disappeared or changed during collection')


def _deny_bootstrap_report(report, message='bootstrap pin verification reports cannot authorize collection'):
    if report.get('kind') == BOOTSTRAP_REPORT_KIND or 'verified_bootstrap_pins' in report:
        raise Blocker(message)


def _verify_legacy_control_pins(store, report):
    collection_pins = {} if 'verified_collection_pins' in report else None
    observed_control, _ = index_control_pins(store, collection_pins=collection_pins)
    if collection_pins is None and any(path.startswith(raw_pin.PIN_PREFIX) for path in observed_control):
        raise Blocker('raw staging pin member verification is report-only; collection remains blocked')
    if collection_pins is not None:
        verified = report.get('verified_collection_pins')
        if not isinstance(verified, list) or sorted(collection_pins) != sorted(verified):
            raise Blocker('raw staging pin verification did not cover every observed pin')
        if collection_pins:
            try:
                bootstrap_retention.verify_closure(store, collection_pins)
            except bootstrap_retention.VerificationError as error:
                raise Blocker(str(error)) from None
    if observed_control != report['control_hashes']:
        raise Blocker('index control references changed during deletion')


def legacy_apply(store, report, *, client=None, checkpoint=None, batch_size=500, chm_guard=None):
    _deny_bootstrap_report(report)
    if report.get("kind") != "ccrd-legacy-gc-plan" or report.get("bucket") != BUCKET:
        raise ValueError("not a legacy CCRD GC plan")
    _require_clear(store, chm_guard)
    if not 1 <= batch_size <= 1000:
        raise ValueError('invalid legacy deletion batch size')
    pointer, candidates = _legacy_apply_inputs(store, report, client)
    deleted_paths = set()
    deleted_bytes = 0
    report.update(complete=False, batches=[])

    def barrier():
        _require_clear(store, chm_guard)
        if digest(store.read_bytes(BUCKET, LEGACY_CURRENT)) != report['pointer_sha256']:
            raise Blocker('legacy CCRD pointer changed during deletion')
        listed = store.list_files(BUCKET, INDEX_PREFIXES)
        known_manifests = set(report['manifest_hashes']) - deleted_paths
        actual_manifests = {path for path in listed if re.fullmatch(r'generations/[^/]+/manifest\.json', path)}
        if actual_manifests != known_manifests:
            raise Blocker('index manifest inventory changed during deletion')
        for path, expected in report['manifest_hashes'].items():
            if path not in deleted_paths and digest(read_json(store, path, cached=True)[1]) != expected:
                raise Blocker('legacy generation manifest changed during deletion: ' + path)
        _verify_legacy_control_pins(store, report)

    def remove(paths):
        nonlocal deleted_bytes
        for start in range(0, len(paths), batch_size):
            barrier()
            batch = paths[start:start + batch_size]
            receipt = {'paths': batch, 'status': 'submitted'}
            report['batches'].append(receipt)
            if checkpoint:
                checkpoint(report)
            _require_clear(store, chm_guard)
            store.delete(BUCKET, batch)
            deleted_paths.update(batch)
            deleted_bytes += sum(report['candidate_sizes'].get(path, 0) for path in batch)
            receipt['status'] = 'accepted'
            report['accepted'] = {'objects': len(deleted_paths), 'bytes': deleted_bytes}
            if checkpoint:
                checkpoint(report)
    try:
        # Remove the manifest first: a retry then treats the directory as an
        # orphan and can finish deleting its remaining files without guessing
        # a retention timestamp.
        manifests = [f'generations/{directory}/manifest.json' for directory in report['expiring']]
        remove([path for path in manifests if path in candidates])
        remove([path for path in candidates if path not in deleted_paths])
        _verify_legacy_deletions(store, report, candidates)
        barrier()
        if client is not None:
            report['live_after'] = legacy_live(client, pointer)
        _mark_batches_verified(report)
    finally:
        report["deleted"] = {"objects": len(deleted_paths) if report['complete'] else 0,
                             "bytes": deleted_bytes if report['complete'] else 0}
        report["finished_at"] = now()
    report["deletion_enabled"] = True
    report["applied"] = True
    return report


def write_legacy_journal(store, report):
    _deny_bootstrap_report(report, 'bootstrap pin verification reports cannot be written as collection journals')
    stamp = report["observed_at"].replace(":", "").replace("-", "")
    run = os.environ.get("GITHUB_RUN_ID", "local")
    current = "-".join(report["current_dirs"])[:12]
    path = f"{LEGACY_JOURNAL_PREFIX}{stamp}-{run}-{current}.json"
    store.put_json(BUCKET, path, report)
    report["journal"] = path
    return path


def write_output(path, report):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
                    encoding="utf-8")


def _check_bootstrap_flag(parser, args):
    if args.verify_bootstrap_pins and args.verify_collection_pins:
        parser.error('--verify-bootstrap-pins and --verify-collection-pins are mutually exclusive')
    if args.verify_bootstrap_pins and (args.apply or args.scope != 'legacy-generations'):
        parser.error('--verify-bootstrap-pins requires a read-only legacy-generations plan')
    if args.verify_collection_pins and args.scope != 'legacy-generations':
        parser.error('--verify-collection-pins requires legacy-generations scope')


def _parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scope", choices=("ocr", "legacy-generations"), default="ocr",
                        help="ocr: retired OCR releases; legacy-generations: old CCRD/CW indexes")
    parser.add_argument("--apply", action="store_true",
                        help="delete after planning; default is plan only")
    parser.add_argument("--verify-bootstrap-pins", action="store_true",
                        help="legacy plan only: stream and verify v2 pin members without authorizing collection")
    parser.add_argument("--verify-collection-pins", action="store_true",
                        help="legacy scope: verify v2 pin members before authorizing collection")
    parser.add_argument("--keep-generations", type=int, default=2,
                        help="total retained generations including current; OCR minimum 2, legacy minimum 1")
    parser.add_argument("--limit", type=int, default=0,
                        help="maximum generations to expire in this run; zero means all")
    parser.add_argument("--include-staging", action="store_true",
                        help="also reclaim abandoned staging/ocr objects (OCR scope)")
    parser.add_argument("--verify-contents", action="store_true",
                        help="also re-read kept TXT bodies (OCR scope; slow)")
    parser.add_argument("--skip-live", action="store_true",
                        help="skip live CCRD acceptance; only valid outside Actions")
    parser.add_argument('--storage', choices=('hub', 's3'), default='hub')
    parser.add_argument("--output", type=Path, default=Path("output/gc/ccrd-ocr-gc.json"))
    args = parser.parse_args(argv)
    if args.limit < 0:
        parser.error("--limit must not be negative")
    if args.scope == "ocr" and args.keep_generations < 2:
        parser.error("OCR scope must retain the current release and its rollback parent")
    if args.scope == "legacy-generations" and args.keep_generations < 1:
        parser.error("legacy scope must retain at least the current generation")
    if args.scope != "ocr" and (args.include_staging or args.verify_contents):
        parser.error("--include-staging/--verify-contents only apply to OCR scope")
    _check_bootstrap_flag(parser, args)
    if args.skip_live and os.environ.get("GITHUB_ACTIONS") == "true":
        parser.error("--skip-live is not allowed in Actions")
    return args


def _open_store(storage):
    if storage == 's3':
        try:
            from .reader_gc_store import CcrdCollectionStore
        except ImportError:
            from reader_gc_store import CcrdCollectionStore
        return CcrdCollectionStore()
    return HubBucketStore()


def _cli_plan(args, store, client):
    if args.scope == "legacy-generations":
        return legacy_plan(store, keep_generations=args.keep_generations, limit=args.limit,
                           client=client, verify_live=not args.skip_live,
                           verify_bootstrap_pins=args.verify_bootstrap_pins,
                           verify_collection_pins=args.verify_collection_pins)
    return plan(store, keep_generations=args.keep_generations, limit=args.limit,
                include_staging=args.include_staging, client=client,
                verify_live=not args.skip_live, verify_contents=args.verify_contents)


def _journaled_apply(args, store, report, client):
    journal = write_legacy_journal if args.scope == "legacy-generations" else write_journal
    try:
        report["phase"] = "planned"
        reader_gc_chm_window.require_clear(store)
        journal(store, report)
        last_save = 0.0

        def checkpoint(value):
            nonlocal last_save
            if value.get('complete') or time.monotonic() - last_save > 30:
                write_output(args.output, value)
                reader_gc_chm_window.require_clear(store)
                journal(store, value)
                last_save = time.monotonic()

        if args.scope == "legacy-generations":
            legacy_apply(store, report, client=client, checkpoint=checkpoint)
        else:
            apply(store, report, client=client, checkpoint=checkpoint)
        report["phase"] = "applied"
        reader_gc_chm_window.require_clear(store)
        journal(store, report)
    except Exception as error:
        report["phase"] = "failed"
        report["error"] = f"{type(error).__name__}: {error}"
        try:
            reader_gc_chm_window.require_clear(store)
            journal(store, report)
        except Exception:
            pass
        raise
    finally:
        write_output(args.output, report)


def _execute_plan(args, client):
    store = _open_store(args.storage)
    if args.apply:
        reader_gc_chm_window.require_clear(store)
    return store, _cli_plan(args, store, client)


def _planned_report_kind(args):
    if args.verify_bootstrap_pins:
        return BOOTSTRAP_REPORT_KIND
    if args.scope == "legacy-generations":
        return "ccrd-legacy-gc-plan"
    return "ccrd-ocr-gc-plan"


def _blocked_plan_report(args, plan_kind, reason):
    report = {"version": 1, "kind": plan_kind, "scope": args.scope,
              "observed_at": now(), "bucket": BUCKET, "blockers": [reason],
              "deletion_enabled": False, "applied": False}
    if args.verify_bootstrap_pins:
        report['verified_bootstrap_pins'] = []
    if args.verify_collection_pins:
        report['verified_collection_pins'] = []
    return report


def _plan_failure_reason(error):
    if isinstance(error, Blocker):
        return str(error)
    return f'bootstrap pin verification could not complete ({type(error).__name__})'


def main(argv=None):
    args = _parse_args(argv)
    if args.apply:
        assert_workflow_context(".github/workflows/reader-gc-ccrd.yml")

    plan_kind = _planned_report_kind(args)
    with httpx.Client() as client:
        try:
            store, report = _execute_plan(args, client)
        except Exception as error:
            if not isinstance(error, Blocker) and not args.verify_bootstrap_pins:
                raise
            # Leave a blocked report, not a prior success at the same path.
            # Raw provider errors can include signed URLs or request details.
            report = _blocked_plan_report(args, plan_kind, _plan_failure_reason(error))
            write_output(args.output, report)
            print(json.dumps({"scope": args.scope, "blockers": report["blockers"]},
                             ensure_ascii=False, indent=2))
            return 2 if args.apply or args.verify_bootstrap_pins or args.verify_collection_pins else 0
        write_output(args.output, report)
        if args.apply:
            _journaled_apply(args, store, report, client)
    write_output(args.output, report)
    keys = ("scope", "current", "current_dirs", "kept", "expiring", "deferred", "objects",
            "deleted", "blockers", "journal", "phase", "error", "verified_bootstrap_pins")
    print(json.dumps({key: report[key] for key in keys if key in report},
                     ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
