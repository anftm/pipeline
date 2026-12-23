"""Bounded GC for old immutable objects in vomebook/search-static.

The bucket contains content-addressed public static shell assets and one
manifest per Space revision. GC retains the latest manifests, the live Space
manifest, every asset referenced by those manifests and every object inside a
one-day age grace period. Unknown or mutable keys are never deleted. Deletes are
conditional, one at a time, verified by readback and stop on any exception.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from typing import Any

try:
    from . import search_static_assets as assets
except ImportError:
    import search_static_assets as assets


BUCKET = assets.BUCKET
RETENTION_DAYS = 1
KEEP_MANIFESTS = 2
TITLE = "search-static-assets-gc"


def is_deletable_asset_key(key: str) -> bool:
    return isinstance(key, str) and key != "reader.html" and (
        assets.is_immutable_static_path(key) or
        (key.endswith(".gz") and assets.is_immutable_static_path(key[:-3]))
    )


def _load_manifests(store: Any, inventory: dict[str, dict]) -> dict[str, dict]:
    manifests: dict[str, dict] = {}
    for key, item in inventory.items():
        match = assets.MANIFEST_RE.fullmatch(key) if assets.is_manifest_key(key) else None
        if match is None:
            continue
        revision = match.group(1)
        if item["size"] > assets.MAX_MANIFEST_BYTES:
            raise ValueError("static manifest exceeds size limit: " + key)
        raw = store.read(key, item, max_bytes=assets.MAX_MANIFEST_BYTES)
        if raw is None:
            raise ValueError("listed static manifest disappeared: " + key)
        if assets.canonical(json.loads(raw.decode("utf-8"))) != raw:
            raise ValueError("static manifest is not canonical JSON: " + key)
        value = json.loads(raw.decode("utf-8"))
        assets.validate_manifest(value, revision)
        manifests[revision] = {"key": key, "meta": item, "manifest": value}
    return manifests


def build_plan(store: Any, observation: dict, now: int, *, retention_days: int = RETENTION_DAYS,
               keep_manifests: int = KEEP_MANIFESTS, expected_revision: str | None = None) -> dict:
    if not isinstance(now, int) or now < 0:
        raise ValueError("invalid GC timestamp")
    if type(retention_days) is not int or retention_days < 1 or retention_days > 365:
        raise ValueError("invalid static GC retention days")
    if type(keep_manifests) is not int or keep_manifests < 1 or keep_manifests > 5:
        raise ValueError("invalid static GC manifest retention")
    if not observation.get("ready"):
        raise ValueError("live Space is not ready: " + str(observation.get("reason")))
    live_revision = observation.get("revision")
    if not isinstance(live_revision, str) or not assets.SHA_RE.fullmatch(live_revision):
        raise ValueError("live Space revision is unavailable")
    if expected_revision is not None and live_revision != expected_revision:
        raise ValueError("live Space revision changed before static GC")
    inventory = assets._inventory_by_key(store)
    manifests = _load_manifests(store, inventory)
    if live_revision not in manifests:
        raise ValueError("live Space revision has no static manifest; refusing static GC")

    ordered = sorted(manifests.values(), key=lambda item: (item["meta"]["mtime"], item["key"]), reverse=True)
    retained = {item["key"]: item for item in ordered[:keep_manifests]}
    retained[manifests[live_revision]["key"]] = manifests[live_revision]

    roots: set[str] = set()
    for item in retained.values():
        for key, entry in item["manifest"]["assets"].items():
            observed = inventory.get(key)
            if key == "reader.html":
                # reader.html is the one mutable key: a later build overwrites
                # its bytes while older manifests keep historical digests.
                if observed is None:
                    raise ValueError("retained static root is incomplete: " + key)
                roots.add(key)
                continue
            if observed is None or observed["size"] != entry["bytes"]:
                raise ValueError("retained static root is incomplete: " + key)
            roots.add(key)

    cutoff = now - (retention_days * 86400 + 1)
    recent = []
    candidates = []
    unknown = []
    for key in sorted(inventory):
        item = inventory[key]
        if not is_deletable_asset_key(key):
            if not assets.is_manifest_key(key) and key != "reader.html":
                unknown.append(key)
            continue
        if key in roots:
            continue
        if item["mtime"] > cutoff:
            recent.append(key)
            continue
        candidates.append({"key": key, "etag": item["etag"], "size": item["size"], "mtime": item["mtime"]})
    return {
        "version": 1,
        "kind": TITLE + "-plan",
        "bucket": BUCKET,
        "now": now,
        "retention_days": retention_days,
        "keep_manifests": keep_manifests,
        "live_revision": live_revision,
        "retained_manifests": [
            {"key": item["key"], "space_revision": item["manifest"]["space_revision"],
             "mtime": item["meta"]["mtime"], "asset_count": len(item["manifest"]["assets"])}
            for item in sorted(retained.values(), key=lambda value: value["key"])
        ],
        "root_asset_count": len(roots),
        "protected_recent_count": len(recent),
        "candidate_count": len(candidates),
        "candidate_bytes": sum(item["size"] for item in candidates),
        "candidates": candidates,
        "untracked_keys": sorted(unknown),
    }


def apply_plan(store: Any, plan: dict) -> dict:
    if not isinstance(plan, dict) or plan.get("kind") != TITLE + "-plan":
        raise ValueError("invalid static GC plan")
    candidates = plan.get("candidates")
    if not isinstance(candidates, list):
        raise ValueError("invalid static GC candidates")
    deleted = []
    for candidate in candidates:
        if not isinstance(candidate, dict) or set(candidate) != {"key", "etag", "size", "mtime"}:
            raise ValueError("invalid static GC candidate")
        key = candidate["key"]
        if not is_deletable_asset_key(key):
            raise ValueError("static GC candidate is not deletable: " + repr(key))
        # Emit identity before a mutation so an uncertain response is inspectable.
        print(json.dumps({"phase": "before-delete", "key": key, "etag": candidate["etag"],
                          "size": candidate["size"], "mtime": candidate["mtime"]}, sort_keys=True), flush=True)
        store.delete(candidate)
        if store.head(key) is not None:
            raise RuntimeError("static object still exists after delete: " + key)
        deleted.append(candidate)
    return {
        "version": 1,
        "kind": TITLE + "-result",
        "bucket": BUCKET,
        "live_revision": plan["live_revision"],
        "retained_manifests": plan["retained_manifests"],
        "deleted_count": len(deleted),
        "freed_bytes": sum(item["size"] for item in deleted),
        "deleted": deleted,
    }


def _write_json(path: str | None, value: dict | None) -> None:
    if not path or value is None:
        return
    from pathlib import Path
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("preview", "apply"), required=True)
    parser.add_argument("--expected-revision")
    parser.add_argument("--receipt")
    args = parser.parse_args(argv)
    observation = assets.fetch_live_observation()
    store = assets.S3StaticAssetStore.from_env()
    plan = build_plan(store, observation, int(time.time()), expected_revision=args.expected_revision)
    if args.mode == "preview":
        if args.receipt:
            _write_json(args.receipt, plan)
        print(json.dumps(plan, ensure_ascii=False, sort_keys=True))
        return 0
    result = apply_plan(store, plan)
    _write_json(args.receipt, result)
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
