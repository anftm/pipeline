"""Durable journal for coordinating one search data promotion.

Each record is content-addressed and written once.  The mutable head is a
single-object CAS, not a distributed lock or a cross-site transaction.  Its
sequence detects an ABA only when every writer obeys this protocol; callers
must coordinate all known writers and treat unknown writers as a real risk.
Consumer observations must be obtained and validated by the caller, not guessed
from this journal or the desired pointer.  This module never deploys a site.
"""
from __future__ import annotations

import hashlib
import json
import re
import uuid
from dataclasses import dataclass
from typing import Protocol

try:
    from . import search_snapshot
    from .reader_bucket_store import S3BucketStore, S3NotFound
    from .reader_page_cas import strong_etag
    from .search_publication_pointer import (
        BUCKET,
        _generation,
        apply_pointer,
        decode_pointer,
        make_pointer,
    )
except ImportError:
    import search_snapshot
    from reader_bucket_store import S3BucketStore, S3NotFound
    from reader_page_cas import strong_etag
    from search_publication_pointer import (
        BUCKET,
        _generation,
        apply_pointer,
        decode_pointer,
        make_pointer,
    )


HEAD_KEY = "published/transition.json"
RECORD_ROOT = "published/transitions/"
HEX32 = re.compile(r"[0-9a-f]{32}\Z")
HEX64 = re.compile(r"[0-9a-f]{64}\Z")
MAX_JSON = 128 * 1024
STATES = frozenset({"prepared", "applying", "verified", "publishing", "pointer-observed", "complete",
                    "rolling-back", "rolled-back"})
SITES = frozenset({"pages", "space"})


def _intent_timestamp(value: object) -> None:
    from datetime import datetime, timedelta
    if not isinstance(value, str) or not value.endswith("Z"):
        raise ValueError("invalid operation creation time")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as error:
        raise ValueError("invalid operation creation time") from error
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError("operation creation time must be UTC")


class TransitionStore(Protocol):
    def read_head(self) -> tuple[bytes | None, str | None]: ...
    def write_head(self, raw: bytes, etag: str | None) -> None: ...
    def read_record(self, key: str) -> bytes | None: ...
    def create_record(self, key: str, raw: bytes) -> None: ...
    def read_pointer(self) -> bytes: ...
    def create_receipt(self, key: str, raw: bytes) -> None: ...
    def read_receipt(self, key: str) -> bytes | None: ...


class CachedTransitionStore:
    """Invocation-local validation cache for a write-once journal.

    Only verified record bytes, receipt identities, and fully audited history
    tips are reused. Raw reads (including staging/readback), head, pointer and
    CAS all go to the backing store. Re-wrap the backing store for a fresh
    audit: this cache cannot detect deletion or alteration after verification.
    """
    def __init__(self, store: TransitionStore):
        self._store = store
        self._record_bytes: dict[str, bytes] = {}
        self._verified_receipts: set[tuple[str, str, str, str]] = set()
        self._audited_tips: set[str] = set()

    def __getattr__(self, name):
        return getattr(self._store, name)


def _json(raw: bytes) -> dict:
    if not isinstance(raw, bytes) or not 0 < len(raw) <= MAX_JSON:
        raise ValueError("invalid or oversized transition JSON")
    try:
        value = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("invalid transition JSON") from error
    if not isinstance(value, dict) or search_snapshot.canonical(value) != raw:
        raise ValueError("transition JSON is not a canonical object")
    return value


def _exact(value: object, fields: set[str]) -> dict:
    if not isinstance(value, dict) or set(value) != fields:
        raise ValueError("invalid transition schema")
    return value


def _digest(value: object, *, optional: bool = False) -> str | None:
    if value is None and optional:
        return None
    if not isinstance(value, str) or not HEX64.fullmatch(value):
        raise ValueError("invalid transition digest")
    return value


def _id(value: object) -> str:
    if not isinstance(value, str) or not HEX32.fullmatch(value):
        raise ValueError("invalid transition identifier")
    return value


def _pointer(value: object) -> dict:
    if not isinstance(value, dict):
        raise TypeError("invalid expected parent pointer")
    return decode_pointer(search_snapshot.canonical(value))


def _evidence(value: object) -> None:
    obj = _exact(value, {"generation", "receipt_sha256"})
    _generation(obj["generation"])
    _digest(obj["receipt_sha256"])


def validate_head(raw: bytes) -> dict:
    value = _exact(_json(raw), {"version", "kind", "sequence", "record", "transition"})
    if (type(value["version"]) is not int or value["version"] != 1
            or value["kind"] != "search-transition-head" or type(value["sequence"]) is not int
            or value["sequence"] < 0):
        raise ValueError("invalid transition head")
    _digest(value["record"])
    _id(value["transition"])
    return value


def _validate_record_identity(value):
    if (type(value["version"]) is not int or value["version"] != 1
            or value["kind"] != "search-transition-record" or type(value["sequence"]) is not int
            or value["sequence"] < 0 or value["sequence"] > 1_000_000
            or not isinstance(value["state"], str) or value["state"] not in STATES):
        raise ValueError("invalid transition record")
    _id(value["transition"])
    _digest(value["prior"], optional=True)
    if value["prior_transition"] is not None:
        _id(value["prior_transition"])


def _validate_observation_map(value, allowed, error):
    evidence = _exact(value, {"pages", "space"})
    for site in SITES:
        _evidence(evidence[site])
        if evidence[site]["generation"] not in allowed:
            raise ValueError(error)
    return evidence


def _validate_pending_intent(pending, state):
    fields = {"site", "operation", "operation_id", "expected_revision", "created_at", "config_before"}
    # Pending operations written by older versions have no write_claim. They
    # remain readable/reconcilable, but cannot be newly claimed for writing.
    if isinstance(pending, dict) and "write_claim" in pending:
        fields.add("write_claim")
    pending = _exact(pending, fields)
    if "write_claim" in pending and pending["write_claim"] is not None:
        _id(pending["write_claim"])
    if (not isinstance(pending["site"], str) or pending["site"] not in SITES
            or not isinstance(pending["operation"], str)
            or pending["operation"] not in {"apply", "rollback", "set-default"}):
        raise ValueError("invalid pending site operation")
    expected_state = {"apply": "applying", "rollback": "rolling-back", "set-default": "pointer-observed"}
    if state != expected_state[pending["operation"]]:
        raise ValueError("pending operation does not match transition state")
    _id(pending["operation_id"])
    if not isinstance(pending["expected_revision"], str) or not re.fullmatch(r"[0-9a-f]{40}", pending["expected_revision"]):
        raise ValueError("invalid operation expected revision")
    _intent_timestamp(pending["created_at"])
    return pending


def _validate_pending_observations(pending, parent, candidate, observed, defaults):
    config = pending["config_before"]
    if pending["site"] == "space" and pending["operation"] in {"apply", "rollback"}:
        config = _exact(config, {"generation", "updated_at"})
        _generation(config["generation"])
        if config["generation"] != observed["space"]["generation"]:
            raise ValueError("Space configured generation differs from last observed generation")
        _intent_timestamp(config["updated_at"])
    elif config is not None:
        raise ValueError("unexpected operation configuration snapshot")
    target = parent if pending["operation"] == "rollback" else candidate
    evidence = defaults if pending["operation"] == "set-default" else observed
    if evidence[pending["site"]]["generation"] == target:
        raise ValueError("pending operation already observed its target")


def _all_generations(evidence, generation):
    return all(evidence[site]["generation"] == generation for site in SITES)


def _validate_record_state(state, observed, defaults, parent, candidate):
    if state == "prepared" and not (_all_generations(observed, parent) and _all_generations(defaults, parent)):
        raise ValueError("prepared transition must start from the parent")
    if state in {"verified", "publishing", "pointer-observed", "complete"} and not _all_generations(observed, candidate):
        raise ValueError("candidate is not observed by both consumers")
    if state == "rolled-back" and not _all_generations(observed, parent):
        raise ValueError("parent is not observed by both consumers")
    if state not in {"pointer-observed", "complete"} and not _all_generations(defaults, parent):
        raise ValueError("site defaults changed before pointer publication")
    if state == "complete" and not _all_generations(defaults, candidate):
        raise ValueError("candidate is not configured as both site defaults")


def validate_record(raw: bytes) -> dict:
    fields = {"version", "kind", "sequence", "transition", "prior", "prior_transition", "state", "parent_pointer",
              "candidate", "source_revisions_sha256", "observed", "defaults", "pending"}
    value = _exact(_json(raw), fields)
    _validate_record_identity(value)
    parent = _pointer(value["parent_pointer"])
    candidate = value["candidate"]
    _generation(candidate)
    if parent["desired"] == candidate:
        raise ValueError("transition candidate equals parent")
    if parent["transition"] == value["transition"]:
        raise ValueError("transition identity equals parent pointer identity")
    _digest(value["source_revisions_sha256"])
    allowed = {parent["desired"], candidate}
    observed = _validate_observation_map(value["observed"], allowed, "site observation is outside this transition")
    defaults = _validate_observation_map(value["defaults"], allowed, "default observation is outside this transition")
    if value["pending"] is not None:
        pending = _validate_pending_intent(value["pending"], value["state"])
        _validate_pending_observations(pending, parent["desired"], candidate, observed, defaults)
    _validate_record_state(value["state"], observed, defaults, parent["desired"], candidate)
    if ((value["sequence"] == 0) != (value["prior"] is None)
            or (value["prior"] is None) != (value["prior_transition"] is None)):
        raise ValueError("invalid transition predecessor")
    return value


def _record_key(transition: str, digest: str) -> str:
    return f"{RECORD_ROOT}{transition}/{digest}.json"


def record_key(value: dict, raw: bytes) -> str:
    return _record_key(value['transition'], hashlib.sha256(raw).hexdigest())


def _validate_next_transition(previous, value):
    expected = (previous["candidate"] if previous["state"] == "complete"
                else previous["parent_pointer"]["desired"])
    if (previous["state"] not in {"complete", "rolled-back"} or value["state"] != "prepared"
            or value["parent_pointer"]["desired"] != expected):
        raise ValueError("invalid next transition")
    if previous["state"] == "rolled-back" and value["parent_pointer"] != previous["parent_pointer"]:
        raise ValueError("rolled-back parent identity changed")
    if previous["state"] == "complete" and (
            value["parent_pointer"]["transition"] != previous["transition"]
            or value["parent_pointer"]["previous"] != previous["parent_pointer"]["desired"]):
        raise ValueError("completed parent identity changed")


def _validate_write_claim(previous, value, old_pending, new_pending):
    if ("write_claim" not in old_pending or old_pending["write_claim"] is not None
            or "write_claim" not in new_pending or new_pending["write_claim"] is None
            or {**old_pending, "write_claim": new_pending["write_claim"]} != new_pending
            or previous["state"] != value["state"] or previous["observed"] != value["observed"]
            or previous["defaults"] != value["defaults"]):
        raise ValueError("invalid site write claim")


def _validate_site_intent(previous, value, pending):
    allowed = {"apply": {"prepared", "applying"},
               "rollback": {"prepared", "applying", "verified", "rolling-back"},
               "set-default": {"pointer-observed"}}[pending["operation"]]
    if (previous["state"] not in allowed or previous["observed"] != value["observed"]
            or previous["defaults"] != value["defaults"]
            or ("write_claim" in pending and pending["write_claim"] is not None)):
        raise ValueError("invalid site-operation intent")


def _validate_default_observation(previous, value, site):
    if (value["state"] != "pointer-observed" or previous["observed"] != value["observed"]
            or value["defaults"][site]["generation"] != value["candidate"]
            or any(value["defaults"][s] != previous["defaults"][s] for s in SITES - {site})):
        raise ValueError("invalid default-configuration observation")


def _site_observation_states(operation, observed, target):
    all_observed = _all_generations(observed, target)
    if operation == "apply":
        return {"verified"} if all_observed else {"applying"}
    # Historical journals may have ended directly after the last rollback
    # observation. New operations require an explicit fresh two-site finish.
    return {"rolling-back", "rolled-back"} if all_observed else {"rolling-back"}


def _unchanged_apply_recovery(previous, value, site, operation):
    return (operation == "apply" and value["state"] == "rolling-back"
            and previous["observed"][site]["generation"] == value["parent_pointer"]["desired"]
            and value["observed"][site]["generation"] == value["parent_pointer"]["desired"])


def _validate_site_observation(previous, value, pending):
    site, operation = pending["site"], pending["operation"]
    if operation == "set-default":
        _validate_default_observation(previous, value, site)
        return
    target = value["candidate"] if operation == "apply" else value["parent_pointer"]["desired"]
    before, after = previous["observed"], value["observed"]
    expected_states = _site_observation_states(operation, after, target)
    unchanged_recovery = _unchanged_apply_recovery(previous, value, site, operation)
    if ((after[site]["generation"] != target or value["state"] not in expected_states) and not unchanged_recovery
            or any(after[s] != before[s] for s in SITES - {site}) or previous["defaults"] != value["defaults"]):
        raise ValueError("invalid site-operation observation")


def _retains_parent_observations(previous, value):
    parent = value["parent_pointer"]["desired"]
    return all(previous["observed"][s]["generation"] == value["observed"][s]["generation"] == parent
               and previous["defaults"][s]["generation"] == value["defaults"][s]["generation"] == parent
               for s in SITES)


def _validate_unpending_advance(previous, value):
    states = previous["state"], value["state"]
    before, after = previous["observed"], value["observed"]
    defaults_before, defaults_after = previous["defaults"], value["defaults"]
    if states == ("verified", "publishing") and defaults_before == defaults_after and all(
            after[s]["generation"] == before[s]["generation"] == value["candidate"] for s in SITES):
        return
    if (states in {("publishing", "pointer-observed"), ("pointer-observed", "complete"), ("publishing", "rolling-back")}
            and before == after and defaults_before == defaults_after):
        if states[1] != "complete" or _all_generations(defaults_after, value["candidate"]):
            return
    if states in {("prepared", "rolled-back"), ("rolling-back", "rolled-back")} and _retains_parent_observations(previous, value):
        # Final acceptance deliberately replaces old receipts with freshly
        # observed ones. Their hashes may differ while generation stays exact.
        return
    raise ValueError("invalid transition state change")


def validate_advance(previous: dict, value: dict, *, prior_digest: str) -> None:
    """Validate a successor independently of the command that proposed it."""
    if (value["sequence"] != previous["sequence"] + 1 or value["prior"] != prior_digest
            or value["prior_transition"] != previous["transition"]):
        raise ValueError("transition predecessor changed")
    if value["transition"] != previous["transition"]:
        _validate_next_transition(previous, value)
        return
    common = {"version", "kind", "transition", "parent_pointer", "candidate", "source_revisions_sha256"}
    if any(value[k] != previous[k] for k in common):
        raise ValueError("transition immutable fields changed")
    old_pending, new_pending = previous["pending"], value["pending"]
    if old_pending is not None and new_pending is not None:
        if (old_pending.get("site") == "pages" and old_pending.get("operation") == "set-default"
                and old_pending.get("write_claim", "missing") is None
                and new_pending.get("write_claim", "missing") is None):
            if (old_pending["expected_revision"] == new_pending["expected_revision"]
                    or value["state"] != previous["state"]
                    or value["observed"] != previous["observed"]
                    or value["defaults"] != previous["defaults"]
                    or {k: v for k, v in old_pending.items() if k != "expected_revision"}
                       != {k: v for k, v in new_pending.items() if k != "expected_revision"}):
                raise ValueError("invalid unclaimed default intent retarget")
            return
        if (old_pending.get("site") == "pages" and old_pending.get("operation") == "apply"
                and isinstance(old_pending.get("write_claim"), str)
                and "write_claim" in new_pending and new_pending["write_claim"] is None):
            changed = {"expected_revision", "write_claim", "operation_id", "created_at"}
            if (old_pending["expected_revision"] == new_pending["expected_revision"]
                    or old_pending["operation_id"] == new_pending["operation_id"]
                    or old_pending["created_at"] == new_pending["created_at"]
                    or value["state"] != previous["state"]
                    or value["observed"] != previous["observed"]
                    or value["defaults"] != previous["defaults"]
                    or {k: v for k, v in old_pending.items() if k not in changed}
                       != {k: v for k, v in new_pending.items() if k not in changed}):
                raise ValueError("invalid failed Pages apply retarget")
            return
        _validate_write_claim(previous, value, old_pending, new_pending)
    elif new_pending is not None:
        _validate_site_intent(previous, value, new_pending)
    elif old_pending is not None:
        _validate_site_observation(previous, value, old_pending)
    else:
        _validate_unpending_advance(previous, value)


def _store_receipt(store: TransitionStore, transition: str, receipt: bytes) -> str:
    if not isinstance(receipt, bytes) or not 0 < len(receipt) <= MAX_JSON:
        raise ValueError("invalid consumer receipt bytes")
    digest = hashlib.sha256(receipt).hexdigest()
    key = f"{RECORD_ROOT}{_id(transition)}/receipts/{digest}.json"
    previous = store.read_receipt(key)
    if previous is None:
        try:
            store.create_receipt(key, receipt)
        except Exception:
            previous = store.read_receipt(key)
            if previous != receipt:
                raise
        else:
            previous = store.read_receipt(key)
    if previous != receipt:
        raise ValueError("transition immutable receipt differs")
    return digest


def _observed(generation: str, digest: str) -> dict:
    _generation(generation)
    _digest(digest)
    return {"generation": generation, "receipt_sha256": digest}


def _check_default(raw: bytes, *, site: str, generation: str) -> None:
    value = _exact(_json(raw), {"version", "kind", "site", "generation", "observed_at", "details"})
    if (type(value["version"]) is not int or value["version"] != 1
            or value["kind"] != "search-default-observation" or value["site"] != site
            or value["generation"] != generation or not isinstance(value["observed_at"], str)
            or not value["observed_at"] or not isinstance(value["details"], dict)):
        raise ValueError("default receipt identity does not match the site and generation")


def _check_receipt(raw: bytes, *, site: str, generation: str) -> None:
    value = _exact(_json(raw), {"version", "kind", "site", "generation", "records", "observed_at", "details"})
    if (type(value["version"]) is not int or value["version"] != 1
            or value["kind"] != "search-consumer-observation" or value["site"] != site
            or value["generation"] != generation or type(value["records"]) is not int or value["records"] < 1
            or not isinstance(value["observed_at"], str) or not value["observed_at"]
            or not isinstance(value["details"], dict)):
        raise ValueError("consumer receipt identity does not match the site and generation")


@dataclass(frozen=True)
class Current:
    head: dict
    head_raw: bytes
    etag: str
    record: dict
    record_raw: bytes


def _read_record(store: TransitionStore, transition: str, digest: str, *, error: str) -> tuple[dict, bytes]:
    key = _record_key(transition, digest)
    cache = store._record_bytes if isinstance(store, CachedTransitionStore) else None
    raw = cache.get(key) if cache is not None else None
    if raw is not None:
        # Parse anew so callers cannot mutate a cached record through Current.
        return validate_record(raw), raw
    raw = store.read_record(key)
    if not isinstance(raw, bytes) or hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError(error)
    record = validate_record(raw)
    if cache is not None and record['transition'] == transition:
        cache[key] = raw
    return record, raw


def load(store: TransitionStore) -> Current | None:
    raw, etag = store.read_head()
    if raw is None:
        if etag is not None:
            raise ValueError("absent transition head has a validator")
        return None
    strong_etag(etag)
    head = validate_head(raw)
    record, record_raw = _read_record(store, head['transition'], head['record'],
                                      error="transition head points to a missing or altered record")
    if record["transition"] != head["transition"] or record["sequence"] != head["sequence"]:
        raise ValueError("transition head does not match its record")
    _verify_receipts(store, record, error="transition observation receipt is missing or altered")
    if record["prior"] is not None:
        prior, _ = _read_record(store, record['prior_transition'], record['prior'],
                                error="transition predecessor is missing or altered")
        validate_advance(prior, record, prior_digest=record["prior"])
    return Current(head, raw, etag, record, record_raw)


def _audit_history_records(store, record, *, audited, key, max_records):
    count = 0
    while True:
        # A verified tip includes its chain to sequence zero. The link into it
        # was checked before this shortcut, and its full length counts toward the cap.
        verified = audited is not None and key in audited
        count += record['sequence'] + 1 if verified else 1
        if count > max_records:
            raise ValueError("transition history exceeds audit limit")
        if verified:
            break
        _verify_receipts(store, record, error="transition history has a missing or altered receipt")
        if record["prior"] is None:
            if record["sequence"] != 0 or record["state"] != "prepared":
                raise ValueError("invalid first transition record")
            break
        key = _record_key(record['prior_transition'], record['prior'])
        previous, _ = _read_record(store, record['prior_transition'], record['prior'],
                                   error="transition history has a missing or altered record")
        validate_advance(previous, record, prior_digest=record["prior"])
        record = previous
    return count


def audit_history(store: TransitionStore, current: Current, *, max_records: int = 10_000) -> int:
    """Verify all linked records and receipts; a cap is never treated as complete."""
    if type(max_records) is not int or not 1 <= max_records <= 1_000_000:
        raise ValueError("invalid history audit limit")
    record = current.record
    audited = store._audited_tips if isinstance(store, CachedTransitionStore) else None
    # Use the record itself rather than trusting the caller's mutable head dict.
    tip = record_key(record, search_snapshot.canonical(record)) if audited is not None else None
    count = _audit_history_records(store, record, audited=audited, key=tip, max_records=max_records)
    if audited is not None:
        audited.add(tip)
    return count


def _verify_receipts(store: TransitionStore, record: dict, *, error: str) -> None:
    verified = store._verified_receipts if isinstance(store, CachedTransitionStore) else None
    for field, check in (("observed", _check_receipt), ("defaults", _check_default)):
        for site, evidence in record[field].items():
            key = f"{RECORD_ROOT}{record['transition']}/receipts/{evidence['receipt_sha256']}.json"
            identity = (key, field, site, evidence["generation"])
            if verified is not None and identity in verified:
                continue
            raw = store.read_receipt(key)
            if not isinstance(raw, bytes) or hashlib.sha256(raw).hexdigest() != evidence["receipt_sha256"]:
                raise ValueError(error)
            check(raw, site=site, generation=evidence["generation"])
            if verified is not None:
                verified.add(identity)


def _put_record(store: TransitionStore, raw: bytes) -> str:
    value = validate_record(raw)
    key = record_key(value, raw)
    old = store.read_record(key)
    if old is None:
        try:
            store.create_record(key, raw)
        except Exception:
            old = store.read_record(key)
            if old != raw:
                raise
        else:
            old = store.read_record(key)
    if old != raw:
        raise ValueError("transition immutable record differs")
    return hashlib.sha256(raw).hexdigest()


def _commit(store: TransitionStore, value: dict, current: Current | None, *,
            expected_pointer: bytes | None = None) -> Current:
    raw = search_snapshot.canonical(value)
    validate_record(raw)
    if current is None:
        if value["sequence"] != 0 or value["state"] != "prepared":
            raise ValueError("first transition must be prepared")
    else:
        validate_advance(current.record, value, prior_digest=current.head["record"])
    digest = _put_record(store, raw)
    head = {"version": 1, "kind": "search-transition-head", "sequence": value["sequence"],
            "transition": value["transition"], "record": digest}
    head_raw = search_snapshot.canonical(head)
    validate_head(head_raw)
    if expected_pointer is not None and store.read_pointer() != expected_pointer:
        raise ValueError('pointer changed while staging the transition; head was not written')
    try:
        store.write_head(head_raw, current.etag if current else None)
    except Exception:
        # Lost responses must be reconciled by exact bytes, never replayed.
        result = load(store)
        if result is not None and result.head_raw == head_raw:
            return result
        raise
    result = load(store)
    if result is None or result.head_raw != head_raw:
        raise RuntimeError("transition head readback differs")
    return result


def _begin_parent(store, previous, parent_pointer):
    if previous is not None and previous.record["state"] not in {"complete", "rolled-back"}:
        raise ValueError("transition journal has unfinished work; inspect before beginning")
    if previous is not None:
        audit_history(store, previous)
    parent = decode_pointer(parent_pointer)
    if store.read_pointer() != parent_pointer:
        raise ValueError("actual pointer differs from expected parent")
    if previous is None:
        return parent
    record = previous.record
    if record["state"] == "complete":
        if parent["desired"] != record["candidate"]:
            raise ValueError("parent differs from the preceding terminal transition")
        if parent["transition"] != record["transition"] or parent["previous"] != record["parent_pointer"]["desired"]:
            raise ValueError("completed transition pointer identity differs")
    else:
        if parent["desired"] != record["parent_pointer"]["desired"]:
            raise ValueError("parent differs from the preceding terminal transition")
        if parent != record["parent_pointer"]:
            raise ValueError("rolled-back transition parent pointer differs")
    return parent


def begin(store: TransitionStore, *, parent_pointer: bytes, candidate: str, source_revisions_sha256: str,
          pages_receipt: bytes, space_receipt: bytes, pages_default: bytes, space_default: bytes,
          transition: str | None = None) -> Current:
    previous = load(store)
    parent = _begin_parent(store, previous, parent_pointer)
    _generation(candidate)
    if candidate == parent["desired"]:
        raise ValueError("transition candidate equals parent")
    _digest(source_revisions_sha256)
    transition = _id(transition or uuid.uuid4().hex)
    if parent["transition"] == transition or (previous is not None and previous.record["transition"] == transition):
        raise ValueError("new transition must have a different identity")
    _check_receipt(pages_receipt, site="pages", generation=parent["desired"])
    _check_receipt(space_receipt, site="space", generation=parent["desired"])
    _check_default(pages_default, site="pages", generation=parent["desired"])
    _check_default(space_default, site="space", generation=parent["desired"])
    pages_digest = _store_receipt(store, transition, pages_receipt)
    space_digest = _store_receipt(store, transition, space_receipt)
    pages_default_digest = _store_receipt(store, transition, pages_default)
    space_default_digest = _store_receipt(store, transition, space_default)
    value = {"version": 1, "kind": "search-transition-record",
             "sequence": previous.record["sequence"] + 1 if previous else 0,
             "transition": transition,
             "prior": previous.head["record"] if previous else None,
             "prior_transition": previous.head["transition"] if previous else None, "state": "prepared",
             "parent_pointer": parent, "candidate": candidate, "source_revisions_sha256": source_revisions_sha256,
             "observed": {"pages": _observed(parent["desired"], pages_digest),
                          "space": _observed(parent["desired"], space_digest)},
             "defaults": {"pages": _observed(parent["desired"], pages_default_digest),
                          "space": _observed(parent["desired"], space_default_digest)}, "pending": None}
    return _commit(store, value, previous)


def _next(current: Current, **changes) -> dict:
    return {**current.record, **changes, "sequence": current.record["sequence"] + 1,
            "prior": current.head["record"], "prior_transition": current.head["transition"]}


def start_site(store: TransitionStore, current: Current, *, site: str, operation_id: str,
               expected_revision: str, created_at: str, config_before: dict | None = None,
               rollback: bool = False) -> Current:
    if site not in SITES:
        raise ValueError("invalid site")
    _id(operation_id)
    state = current.record["state"]
    allowed = {"prepared", "applying", "verified", "rolling-back"} if rollback else {"prepared", "applying"}
    if state not in allowed or current.record["pending"] is not None:
        raise ValueError("transition is not ready for a site operation")
    target = current.record["parent_pointer"]["desired"] if rollback else current.record["candidate"]
    if current.record["observed"][site]["generation"] == target:
        raise ValueError("site already has the requested observed generation")
    if store.read_pointer() != search_snapshot.canonical(current.record["parent_pointer"]):
        raise ValueError("actual pointer changed before site operation")
    pending = {"site": site, "operation": "rollback" if rollback else "apply", "operation_id": operation_id,
               "expected_revision": expected_revision, "created_at": created_at, "config_before": config_before,
               "write_claim": None}
    return _commit(store, _next(current, state="rolling-back" if rollback else "applying", pending=pending), current)


def _write_pointer(current: Current, pending: dict) -> bytes:
    if pending["operation"] == "set-default":
        return make_pointer(current.record["candidate"], current.record["parent_pointer"]["desired"],
                            current.record["transition"])
    return search_snapshot.canonical(current.record["parent_pointer"])


def retarget_failed_apply(store: TransitionStore, current: Current, *, expected_revision: str,
                          operation_id: str, created_at: str) -> Current:
    """Clear a consumed Pages apply claim and bind a fresh intent to a new revision.

    The caller must first establish an exact terminal failed run that never
    started its deploy action and freshly observe the parent on Pages and the
    candidate on Space. This journal transition only records the coordinated
    retarget; it cannot establish remote failure finality.
    """
    pending = current.record["pending"]
    if (current.record["state"] != "applying" or not isinstance(pending, dict)
            or pending.get("site") != "pages" or pending.get("operation") != "apply"
            or not isinstance(pending.get("write_claim"), str)
            or not isinstance(expected_revision, str)
            or not re.fullmatch(r"[0-9a-f]{40}", expected_revision)
            or expected_revision == pending["expected_revision"]):
        raise ValueError("no claimed Pages apply to retarget")
    _id(operation_id)
    _intent_timestamp(created_at)
    if operation_id == pending["operation_id"] or created_at == pending["created_at"]:
        raise ValueError("failed Pages apply retarget requires a fresh intent identity")
    if store.read_pointer() != search_snapshot.canonical(current.record["parent_pointer"]):
        raise ValueError("actual pointer changed before failed apply retarget")
    if current.record["observed"]["pages"]["generation"] != current.record["parent_pointer"]["desired"]:
        raise ValueError("last observed Pages site is not the parent")
    repinned = {**pending, "expected_revision": expected_revision, "operation_id": operation_id,
                "created_at": created_at, "write_claim": None}
    return _commit(store, _next(current, pending=repinned), current)


def claim_write(store: TransitionStore, current: Current, *, site: str, operation: str,
                operation_id: str) -> Current:
    """Durably consume one write opportunity before any non-CAS remote call.

    Each caller gets a distinct claim identity. A failed or interrupted caller
    must reconcile, never claim or send the same operation again. This CAS only
    coordinates participants using this journal; it is not an external fence.
    """
    pending = current.record["pending"]
    if (not isinstance(pending, dict) or pending.get("site") != site
            or pending.get("operation") != operation or pending.get("operation_id") != operation_id):
        raise ValueError("no exact pending write operation")
    if "write_claim" not in pending or pending["write_claim"] is not None:
        raise ValueError("write opportunity already claimed or legacy intent; reconcile instead")
    active = load(store)
    if active is None or active.head_raw != current.head_raw or active.etag != current.etag:
        raise ValueError("transition head changed before write claim")
    audit_history(store, current)
    if store.read_pointer() != _write_pointer(current, pending):
        raise ValueError("actual pointer changed before write claim")
    claimed = {**pending, "write_claim": uuid.uuid4().hex}
    return _commit(store, _next(current, pending=claimed), current)


def check_write_claim(store: TransitionStore, current: Current) -> None:
    """Recheck the exact claim and pointer immediately before the remote call."""
    pending = current.record["pending"]
    if not isinstance(pending, dict) or not isinstance(pending.get("write_claim"), str):
        raise ValueError("site write is not claimed")
    active = load(store)
    if active is None or active.head_raw != current.head_raw or active.etag != current.etag:
        raise ValueError("transition head changed after write claim")
    if store.read_pointer() != _write_pointer(current, pending):
        raise ValueError("actual pointer changed after write claim")


def observe_site(store: TransitionStore, current: Current, *, site: str, generation: str, receipt: bytes) -> Current:
    pending = current.record["pending"]
    if not isinstance(pending, dict) or pending["site"] != site or pending["operation"] not in {"apply", "rollback"}:
        raise ValueError("site has no matching pending operation")
    expected = current.record["candidate"] if pending["operation"] == "apply" else current.record["parent_pointer"]["desired"]
    if generation != expected:
        raise ValueError("actual site generation does not match pending operation")
    if store.read_pointer() != search_snapshot.canonical(current.record["parent_pointer"]):
        raise ValueError("actual pointer changed before site observation")
    _check_receipt(receipt, site=site, generation=generation)
    digest = _store_receipt(store, current.record["transition"], receipt)
    observed = {**current.record["observed"], site: _observed(generation, digest)}
    if pending["operation"] == "apply":
        state = "verified" if all(observed[s]["generation"] == expected for s in SITES) else "applying"
    else:
        state = "rolling-back"
    return _commit(store, _next(current, observed=observed, pending=None, state=state), current)


def observe_failed_apply(store: TransitionStore, current: Current, *, site: str, receipt: bytes) -> Current:
    """Record a freshly observed parent after externally established terminal failure.

    The caller must first verify an exact terminal failed run and ensure it and
    all re-runs are quiescent. This method cannot establish remote job finality.
    """
    pending = current.record['pending']
    if (not isinstance(pending, dict) or pending['site'] != site or pending['operation'] != 'apply'
            or current.record['state'] != 'applying'):
        raise ValueError('site has no matching pending apply operation')
    parent = current.record['parent_pointer']['desired']
    if current.record['observed'][site]['generation'] != parent:
        raise ValueError('last observed site is not the parent')
    if store.read_pointer() != search_snapshot.canonical(current.record['parent_pointer']):
        raise ValueError('actual pointer changed before failed apply observation')
    _check_receipt(receipt, site=site, generation=parent)
    digest = _store_receipt(store, current.record['transition'], receipt)
    observed = {**current.record['observed'], site: _observed(parent, digest)}
    return _commit(store, _next(current, observed=observed, pending=None, state='rolling-back'), current)


def _check_rollback_head(store, current, prepared_head):
    state = 'rolling-back' if prepared_head is None else 'prepared'
    if (current.record['state'] != state or current.record['pending'] is not None
            or (prepared_head is not None and current.head['record'] != prepared_head)):
        raise ValueError('transition is not ready for rollback completion')
    active = load(store)
    if active is None or active.head_raw != current.head_raw or active.etag != current.etag:
        raise ValueError('transition head changed before rollback completion')
    audit_history(store, current)
    parent_raw = search_snapshot.canonical(current.record['parent_pointer'])
    if store.read_pointer() != parent_raw:
        raise ValueError('actual pointer changed before rollback completion')
    return parent_raw


def finish_rollback(store: TransitionStore, current: Current, *, pages_receipt: bytes, space_receipt: bytes,
                    pages_default: bytes, space_default: bytes, prepared_head: str | None = None) -> Current:
    """Record both parents; an exact untouched prepared head needs no site write."""
    parent_raw = _check_rollback_head(store, current, prepared_head)
    parent = current.record['parent_pointer']['desired']
    for site, actual, configured in (('pages', pages_receipt, pages_default),
                                     ('space', space_receipt, space_default)):
        _check_receipt(actual, site=site, generation=parent)
        _check_default(configured, site=site, generation=parent)
        if (current.record['observed'][site]['generation'] != parent
                or current.record['defaults'][site]['generation'] != parent):
            raise ValueError('parent has not been durably observed by both sites')
    observed = {site: _observed(parent, _store_receipt(store, current.record['transition'], receipt))
                for site, receipt in (('pages', pages_receipt), ('space', space_receipt))}
    defaults = {site: _observed(parent, _store_receipt(store, current.record['transition'], receipt))
                for site, receipt in (('pages', pages_default), ('space', space_default))}
    result = _commit(store, _next(current, state='rolled-back', observed=observed, defaults=defaults), current,
                     expected_pointer=parent_raw if prepared_head is not None else None)
    if prepared_head is not None and store.read_pointer() != parent_raw:
        raise ValueError('pointer changed during prepared abort; inspect the committed head and do not replay')
    return result


def abort_publishing(store: TransitionStore, current: Current) -> Current:
    """Stop a pointer attempt before rollback only after observing its exact parent.

    The caller must first ensure no older publisher is still running. The head
    CAS rejects subsequent cooperating publishers, but is not a fence against an
    already in-flight request or external writers.
    """
    if current.record['state'] != 'publishing' or current.record['pending'] is not None:
        raise ValueError('transition is not awaiting pointer publication')
    active = load(store)
    if active is None or active.head_raw != current.head_raw or active.etag != current.etag:
        raise ValueError('transition head changed before publishing abort')
    audit_history(store, current)
    if store.read_pointer() != search_snapshot.canonical(current.record['parent_pointer']):
        raise ValueError('pointer is not the exact parent; reconcile publication instead')
    result = _commit(store, _next(current, state='rolling-back'), current)
    if store.read_pointer() != search_snapshot.canonical(current.record['parent_pointer']):
        raise ValueError('pointer changed while aborting publication; halt and inspect')
    return result


def mark_publishing(store: TransitionStore, current: Current, *, pages_receipt: bytes, space_receipt: bytes) -> Current:
    if current.record["state"] != "verified":
        raise ValueError("both sites must be verified before pointer publication")
    if store.read_pointer() != search_snapshot.canonical(current.record["parent_pointer"]):
        raise ValueError("actual pointer changed before pointer publication")
    candidate = current.record["candidate"]
    _check_receipt(pages_receipt, site="pages", generation=candidate)
    _check_receipt(space_receipt, site="space", generation=candidate)
    observed = {"pages": _observed(candidate, _store_receipt(store, current.record["transition"], pages_receipt)),
                "space": _observed(candidate, _store_receipt(store, current.record["transition"], space_receipt))}
    return _commit(store, _next(current, state="publishing", observed=observed), current)


def publish_pointer(store: TransitionStore, pointer_store, current: Current, *,
                    pages_receipt: bytes, space_receipt: bytes) -> Current:
    """Publish only after fresh observations; uncertain writes are read, never replayed."""
    if current.record["state"] != "publishing":
        raise ValueError("transition is not publishing")
    active = load(store)
    if active is None or active.head_raw != current.head_raw or active.etag != current.etag:
        raise ValueError("transition head changed before pointer publication")
    audit_history(store, current)
    candidate = current.record["candidate"]
    _check_receipt(pages_receipt, site="pages", generation=candidate)
    _check_receipt(space_receipt, site="space", generation=candidate)
    parent = search_snapshot.canonical(current.record["parent_pointer"])
    intended = make_pointer(candidate, current.record["parent_pointer"]["desired"], current.record["transition"])
    if store.read_pointer() != parent:
        raise ValueError("actual pointer differs from expected parent; inspect before resuming")
    apply_pointer(pointer_store, desired=candidate, expected=current.record["parent_pointer"]["desired"],
                  transition=current.record["transition"], expected_pointer=parent)
    return record_pointer(store, current, observed_pointer=intended,
                          pages_receipt=pages_receipt, space_receipt=space_receipt)


def record_pointer(store: TransitionStore, current: Current, *, observed_pointer: bytes,
                   pages_receipt: bytes, space_receipt: bytes) -> Current:
    if current.record["state"] != "publishing":
        raise ValueError("transition is not publishing")
    active = load(store)
    if active is None or active.head_raw != current.head_raw or active.etag != current.etag:
        raise ValueError("transition head changed before pointer observation")
    audit_history(store, current)
    _check_receipt(pages_receipt, site="pages", generation=current.record["candidate"])
    _check_receipt(space_receipt, site="space", generation=current.record["candidate"])
    if store.read_pointer() != observed_pointer:
        raise ValueError("observed pointer is not the current pointer")
    pointer = decode_pointer(observed_pointer)
    if (pointer["desired"] != current.record["candidate"]
            or pointer["previous"] != current.record["parent_pointer"]["desired"]
            or pointer["transition"] != current.record["transition"]):
        raise ValueError("actual pointer does not match publication intent")
    return _commit(store, _next(current, state="pointer-observed"), current)


def start_default(store: TransitionStore, current: Current, *, site: str, operation_id: str,
                  expected_revision: str, created_at: str) -> Current:
    if site not in SITES or current.record["state"] != "pointer-observed" or current.record["pending"] is not None:
        raise ValueError("transition is not ready for a default-configuration operation")
    _id(operation_id)
    if current.record["defaults"][site]["generation"] == current.record["candidate"]:
        raise ValueError("site already has the requested observed default")
    intended = make_pointer(current.record["candidate"], current.record["parent_pointer"]["desired"],
                            current.record["transition"])
    if store.read_pointer() != intended:
        raise ValueError("actual pointer changed before default-configuration operation")
    pending = {"site": site, "operation": "set-default", "operation_id": operation_id,
               "expected_revision": expected_revision, "created_at": created_at, "config_before": None,
               "write_claim": None}
    return _commit(store, _next(current, pending=pending), current)


def observe_default(store: TransitionStore, current: Current, *, site: str, receipt: bytes) -> Current:
    pending = current.record["pending"]
    if (current.record["state"] != "pointer-observed" or not isinstance(pending, dict)
            or pending["site"] != site or pending["operation"] != "set-default"):
        raise ValueError("site has no matching pending default-configuration operation")
    candidate = current.record["candidate"]
    intended = make_pointer(candidate, current.record["parent_pointer"]["desired"], current.record["transition"])
    if store.read_pointer() != intended:
        raise ValueError("actual pointer changed before default observation")
    _check_default(receipt, site=site, generation=candidate)
    digest = _store_receipt(store, current.record["transition"], receipt)
    defaults = {**current.record["defaults"], site: _observed(candidate, digest)}
    return _commit(store, _next(current, defaults=defaults, pending=None), current)


def retarget_default(store: TransitionStore, current: Current, *, expected_revision: str) -> Current:
    """Re-pin a never-claimed default intent after the bound site revision advanced.

    A missing write claim proves this protocol never attempted the one PATCH:
    claim_write commits before any remote mutation. Consumers, defaults and the
    published pointer must stay unchanged; only the bound revision is replaced.
    """
    pending = current.record["pending"]
    if (current.record["state"] != "pointer-observed" or not isinstance(pending, dict)
            or pending.get("site") != "pages" or pending.get("operation") != "set-default"
            or pending.get("write_claim", "missing") is not None):
        raise ValueError("no unclaimed Pages default intent")
    if not isinstance(expected_revision, str) or not re.fullmatch(r"[0-9a-f]{40}", expected_revision):
        raise ValueError("invalid default site revision")
    if expected_revision == pending["expected_revision"]:
        raise ValueError("default intent already targets this site revision")
    intended = make_pointer(current.record["candidate"], current.record["parent_pointer"]["desired"],
                            current.record["transition"])
    if store.read_pointer() != intended:
        raise ValueError("actual pointer changed before default intent retarget")
    repinned = {**pending, "expected_revision": expected_revision}
    return _commit(store, _next(current, pending=repinned), current)


def finish(store: TransitionStore, current: Current, *, pages_receipt: bytes, space_receipt: bytes,
           pages_default: bytes, space_default: bytes) -> Current:
    if current.record["state"] != "pointer-observed" or current.record["pending"] is not None:
        raise ValueError("transition is not ready for completion")
    audit_history(store, current)
    candidate = current.record["candidate"]
    intended = make_pointer(candidate, current.record["parent_pointer"]["desired"], current.record["transition"])
    if store.read_pointer() != intended:
        raise ValueError("actual pointer changed before completion")
    for site, actual, configured in (("pages", pages_receipt, pages_default),
                                     ("space", space_receipt, space_default)):
        _check_receipt(actual, site=site, generation=candidate)
        _check_default(configured, site=site, generation=candidate)
        if current.record["defaults"][site]["generation"] != candidate:
            raise ValueError("site default has not been durably observed")
    return _commit(store, _next(current, state="complete"), current)


class S3TransitionStore:
    """CAS adapter limited to the transition head and content-addressed records."""
    def __init__(self, store=None):
        if store is None:
            from botocore.config import Config
            store = S3BucketStore()
            store._config = store._config.merge(Config(
                retries={"total_max_attempts": 1}, request_checksum_calculation="when_required",
                response_checksum_validation="when_required"))
        self.store = store

    def _read(self, key: str) -> tuple[bytes | None, str | None]:
        try:
            return self.store.read_bounded_bytes(BUCKET, key, max_bytes=MAX_JSON)
        except S3NotFound:
            return None, None

    def read_pointer(self) -> bytes:
        raw, _ = self._read("published/current.json")
        if raw is None:
            raise ValueError("search publication pointer is missing")
        decode_pointer(raw)
        return raw

    def read_head(self) -> tuple[bytes | None, str | None]:
        raw, etag = self._read(HEAD_KEY)
        return (raw, strong_etag(etag)) if raw is not None else (None, None)

    def write_head(self, raw: bytes, etag: str | None) -> None:
        validate_head(raw)
        namespace, name = self.store._location(BUCKET)
        if (namespace, name) != ("vomebook", "search-data-v1"):
            raise ValueError("unexpected search bucket mapping")
        condition = {"IfNoneMatch": "*"} if etag is None else {"IfMatch": strong_etag(etag)}
        self.store._client(namespace).put_object(Bucket=name, Key=HEAD_KEY, Body=raw,
                                                  ContentType="application/json", **condition)

    @staticmethod
    def _check_record(key: str) -> None:
        if not re.fullmatch(r"published/transitions/[0-9a-f]{32}/[0-9a-f]{64}\.json", key):
            raise ValueError("invalid transition record key")

    def read_record(self, key: str) -> bytes | None:
        self._check_record(key)
        raw, _ = self._read(key)
        return raw

    def _create(self, key: str, raw: bytes) -> None:
        namespace, name = self.store._location(BUCKET)
        if (namespace, name) != ("vomebook", "search-data-v1"):
            raise ValueError("unexpected search bucket mapping")
        self.store._client(namespace).put_object(Bucket=name, Key=key, Body=raw,
                                                  ContentType="application/json", IfNoneMatch="*")

    def create_record(self, key: str, raw: bytes) -> None:
        self._check_record(key)
        value = validate_record(raw)
        if key != record_key(value, raw):
            raise ValueError("transition record key differs from bytes")
        self._create(key, raw)

    @staticmethod
    def _check_receipt(key: str) -> None:
        if not re.fullmatch(r"published/transitions/[0-9a-f]{32}/receipts/[0-9a-f]{64}\.json", key):
            raise ValueError("invalid transition receipt key")

    def read_receipt(self, key: str) -> bytes | None:
        self._check_receipt(key)
        raw, _ = self._read(key)
        return raw

    def create_receipt(self, key: str, raw: bytes) -> None:
        self._check_receipt(key)
        if not isinstance(raw, bytes) or not 0 < len(raw) <= MAX_JSON:
            raise ValueError("invalid transition receipt bytes")
        if hashlib.sha256(raw).hexdigest() != key.rsplit("/", 1)[-1].removesuffix(".json"):
            raise ValueError("transition receipt key differs from bytes")
        self._create(key, raw)
