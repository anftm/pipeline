"""Bounded CAS cleanup of stale rows in legacy v1 image shards.

The earlier small-image reclaim removed browser-native rows from the canonical
v1 image index and v2 indexes but left copies in the legacy v1 shards.  Those
shards are GC roots, so retained manifest rows keep old WebP conversions
protected.  This operation removes only the exact frozen set of stale keys and
never deletes content objects; ordinary Reader GC still proves deletion.
"""
from __future__ import annotations

import copy
import gzip
import hashlib
import json
import re

try:
    from . import publish_reader_v3 as publication
    from . import reader_stream_checkpoint_cas as checkpoints
except ImportError:
    import publish_reader_v3 as publication
    import reader_stream_checkpoint_cas as checkpoints

ASSETS = publication.ASSETS
PLAN = "reader-index/gc/image-reclaim/image-native-small-reclaim-20261220/plan.json.gz"
CANONICAL = "pages/image/index.json"
SHARDS = tuple(f"pages/image/index-{number:02d}.json" for number in range(8))
SHA64 = re.compile(r"[0-9a-f]{64}\Z")
MAX_WRITES = len(SHARDS)
OPTION_KEYS = {
    "expected_generation", "expected_plan_sha256", "expected_v1_index_sha256",
    "expected_removed_keys_sha256", "expected_removed_entries", "expected_kept_entries",
    "expected_shards",
}


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _keys_digest(keys: list[str]) -> str:
    return _sha("\n".join(keys).encode())


def _encode(value: dict) -> bytes:
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()


def _validate_options(options: dict) -> dict:
    if not isinstance(options, dict) or set(options) != OPTION_KEYS:
        raise ValueError("cleanup-image-v1-shards requires exact frozen shard options")
    for key in ("expected_generation", "expected_plan_sha256", "expected_v1_index_sha256",
                "expected_removed_keys_sha256"):
        if not isinstance(options.get(key), str) or not SHA64.fullmatch(options[key]):
            raise ValueError(f"invalid {key}")
    for key in ("expected_removed_entries", "expected_kept_entries"):
        if type(options.get(key)) is not int or options[key] <= 0:
            raise ValueError(f"invalid {key}")
    shards = options.get("expected_shards")
    if (not isinstance(shards, dict) or set(shards) != set(SHARDS)
            or any(not isinstance(path, str) or not SHA64.fullmatch(value)
                   for path, value in shards.items())):
        raise ValueError("expected_shards must bind every legacy image shard")
    return copy.deepcopy(options)


def _load_json(raw: bytes, path: str) -> dict:
    try:
        value = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(f"invalid legacy image shard JSON: {path}") from error
    if not isinstance(value, dict):
        raise ValueError(f"invalid legacy image shard structure: {path}")
    return value


def _load_plan(store, options: dict) -> tuple[dict, list[str]]:
    raw = store.read_bytes(ASSETS, PLAN)
    if _sha(raw) != options["expected_plan_sha256"]:
        raise ValueError("saved image reclaim plan differs from the frozen baseline")
    try:
        plan = json.loads(gzip.decompress(raw))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("saved image reclaim plan is corrupt") from error
    if (not isinstance(plan, dict) or plan.get("version") != 1
            or plan.get("kind") != "reader-image-native-reclaim-plan"):
        raise ValueError("saved image reclaim plan identity mismatch")
    selection = plan.get("selection")
    if not isinstance(selection, dict):
        raise ValueError("saved image reclaim plan lacks selection")
    keys = selection.get("v1_removed_keys")
    if (not isinstance(keys, list) or not keys or keys != sorted(set(keys))
            or any(not isinstance(key, str) or not key for key in keys)):
        raise ValueError("v1_removed_keys must be a sorted unique non-empty list")
    if selection.get("v1_removed_count") != len(keys):
        raise ValueError("v1_removed_count differs from the frozen plan")
    if selection.get("v1_removed_keys_sha256") != _keys_digest(keys):
        raise ValueError("v1_removed_keys digest differs from the frozen plan")
    if _keys_digest(keys) != options["expected_removed_keys_sha256"]:
        raise ValueError("v1_removed_keys digest differs from the frozen baseline")
    return plan, keys


def _load_index(raw: bytes, path: str) -> dict:
    payload = _load_json(raw, path)
    if (payload.get("version") != 1 or payload.get("kind") != "image-page-stream-index"
            or not isinstance(payload.get("files"), list)
            or not isinstance(payload.get("failures", []), list)):
        raise ValueError(f"invalid legacy image shard schema: {path}")
    for field in ("files", "failures"):
        rows = payload.get(field, [])
        keys = []
        for row in rows:
            if not isinstance(row, dict) or not isinstance(row.get("key"), str) or not row["key"]:
                raise ValueError(f"invalid legacy image shard row: {path}")
            keys.append(row["key"])
        if len(keys) != len(set(keys)):
            raise ValueError(f"duplicate legacy image shard key: {path}")
    return payload


def _plan(conditional_store, store, options: dict) -> dict:
    raw_canonical = store.read_bytes(ASSETS, CANONICAL)
    if _sha(raw_canonical) != options["expected_v1_index_sha256"]:
        raise ValueError("canonical v1 image index differs from the frozen baseline")
    canonical = _load_index(raw_canonical, CANONICAL)
    canonical_keys = {row["key"] for row in canonical["files"]}
    _plan_payload, removed_keys = _load_plan(store, options)
    removed_set = set(removed_keys)
    if canonical_keys & removed_set:
        raise ValueError("canonical v1 image index still contains a removed key")

    changes = []
    kept_keys = set()
    total_removed = 0
    total_kept = 0
    for path in SHARDS:
        snapshot = conditional_store.read(ASSETS, path)
        if snapshot.value is None or snapshot.raw is None:
            raise ValueError(f"legacy image shard is missing: {path}")
        if snapshot.raw_sha256 != options["expected_shards"][path]:
            raise ValueError(f"legacy image shard differs from the frozen baseline: {path}")
        payload = _load_index(snapshot.raw, path)
        kept = []
        removed_entries = 0
        for row in payload["files"]:
            if row["key"] in removed_set:
                removed_entries += 1
            else:
                kept.append(row)
                kept_keys.add(row["key"])
        if any(row["key"] in removed_set for row in payload.get("failures", [])):
            raise ValueError(f"removed key remains in legacy shard failures: {path}")
        if removed_entries == 0:
            raise ValueError(f"legacy image shard has no frozen removed entries: {path}")
        total_removed += removed_entries
        total_kept += len(kept)
        operation_id = hashlib.sha256(
            f"cleanup-image-v1-shards\0{path}\0{snapshot.raw_sha256}\0"
            f"{removed_entries}\0{len(kept)}".encode()
        ).hexdigest()[:32]
        updated = copy.deepcopy(payload)
        updated["files"] = kept
        updated["checkpoint_operation"] = operation_id
        encoded = _encode(updated)
        changes.append({
            "path": path,
            "removed_entries": removed_entries,
            "kept_entries": len(kept),
            "previous_sha256": snapshot.raw_sha256,
            "new_sha256": _sha(encoded),
            "operation_id": operation_id,
            "payload": updated,
            "etag": snapshot.etag,
        })
    if total_removed != options["expected_removed_entries"]:
        raise ValueError("removed shard entry count differs from the frozen baseline")
    if total_kept != options["expected_kept_entries"]:
        raise ValueError("kept shard entry count differs from the frozen baseline")
    if kept_keys != canonical_keys:
        raise ValueError("kept shard keys differ from the canonical v1 image index")
    return {
        "plan": _plan_payload,
        "removed_keys": len(removed_keys),
        "removed_entries": total_removed,
        "kept_entries": total_kept,
        "changes": changes,
    }


def _report(options: dict, plan: dict | None, writes: list, *, applied: bool,
            outcome: str, failure: dict | None = None) -> dict:
    report = {
        "version": 1, "kind": "reader-legacy-image-shard-cleanup",
        "applied": applied, "outcome": outcome,
        "expected_generation": options["expected_generation"],
        "plan_sha256": options["expected_plan_sha256"],
        "v1_removed_keys": plan["removed_keys"] if plan else None,
        "removed_entries": plan["removed_entries"] if plan else sum(
            item["removed_entries"] for item in writes),
        "kept_entries": plan["kept_entries"] if plan else sum(
            item["kept_entries"] for item in writes),
        "files_changed": len(writes),
        "max_writes": MAX_WRITES,
        "writes": writes,
        "objects_deleted": False, "deletion_authorized": False,
        "ordinary_gc_required": True, "graph_complete": False, "fully_unreferenced": False,
    }
    if failure is not None:
        report["failure"] = failure
    return report


def cleanup_image_v1_shards(store, options: dict, *, apply: bool = False,
                            conditional_store=None, s3=None) -> dict:
    """Remove exact frozen stale keys from the eight legacy v1 image shards."""
    options = _validate_options(options)
    if s3 is None:
        try:
            from .reader_bucket_store import S3BucketStore
        except ImportError:
            from reader_bucket_store import S3BucketStore
        s3 = S3BucketStore()
    conditional_store = conditional_store or checkpoints.ConditionalCheckpointStore(s3)
    pointer, _catalog = publication.current(store)
    if not pointer or pointer.get("generation") != options["expected_generation"]:
        raise ValueError("current Reader generation changed")
    plan = _plan(conditional_store, store, options)
    writes = [{key: item[key] for key in (
        "path", "removed_entries", "kept_entries", "previous_sha256", "new_sha256")
    } for item in plan["changes"]]
    if len(writes) > MAX_WRITES:
        raise ValueError("legacy image shard cleanup exceeds its bounded write limit")
    if not apply:
        return _report(options, plan, writes, applied=False, outcome="planned")
    publication.assert_writer(store)
    recorded = []
    outcome = "applied"
    failure = None
    for item in plan["changes"]:
        try:
            result = conditional_store.write_once(
                ASSETS, item["path"], item["payload"], item["etag"],
                operation_id=item["operation_id"],
                before_put=lambda: publication.assert_writer(store))
        except Exception as error:
            outcome = ("conflict" if "conflict" in str(error).lower() else
                       "unknown" if "inspect before recovery" in str(error)
                       or "unconfirmed" in str(error).lower() else "error")
            failure = {"path": item["path"], "error_type": type(error).__name__}
            recorded.append({
                "path": item["path"], "removed_entries": item["removed_entries"],
                "kept_entries": item["kept_entries"],
                "previous_sha256": item["previous_sha256"],
                "new_sha256": item["new_sha256"],
                "write_outcome": outcome,
            })
            break
        recorded.append({
            "path": item["path"], "removed_entries": item["removed_entries"],
            "kept_entries": item["kept_entries"],
            "previous_sha256": item["previous_sha256"],
            "new_sha256": item["new_sha256"],
            "write_outcome": result,
        })
    return _report(options, plan, recorded, applied=outcome == "applied",
                   outcome=outcome, failure=failure)
