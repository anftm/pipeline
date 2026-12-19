#!/usr/bin/env python3
"""Temporary exact cleanup of locally reproduced ebook profile failures."""

from __future__ import annotations

import argparse
import hashlib
import json

try:
    from .reader_bucket_store import HubBucketStore, retry_read
    from .reader_chapter_profiles import ebook_profile_upgrade, ebook_upgrade_profile
except ImportError:
    from reader_bucket_store import HubBucketStore, retry_read
    from reader_chapter_profiles import ebook_profile_upgrade, ebook_upgrade_profile


BUCKET = "vomebook/reader-assets-v2"
VERIFIED = {'mobi': {'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/历史/历史/世界史/贾雷德·戴蒙德：枪炮、病菌与钢铁——人类社会的命运.mobi': 'e47bb97007c80d4b0d1ca5b22df647fe3eff570652ef07e515c33d5b2e98ef03'}}


def _digest(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _load(store: HubBucketStore, bucket: str, path: str):
    raw = retry_read(lambda: store.read_bytes(bucket, path))
    return raw, json.loads(raw)


def _rewrite(raw: bytes, removed_keys: set[str], label: str) -> bytes:
    value = json.loads(raw)
    if value.get("version") != 1 or value.get("kind") != "ebook-chapter-stream-index":
        raise ValueError("unexpected ebook index contract: " + label)
    failures = value.get("failures", [])
    kept = [failure for failure in failures if failure.get("key") not in removed_keys]
    if len(kept) == len(failures):
        return raw
    updated = {**value, "failures": kept}
    return (json.dumps(updated, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode("utf-8")


def _validate_canonical(extension: str, payload: dict) -> dict[str, dict]:
    target = ebook_upgrade_profile(extension)
    if target is None:
        raise ValueError("unsupported ebook extension")
    files = {entry["key"]: entry for entry in payload.get("files", [])}
    if len(files) != len(payload.get("files", [])):
        raise ValueError("duplicate file keys in canonical ebook index")
    failures = {failure["key"]: failure for failure in payload.get("failures", [])}
    if len(failures) != len(payload.get("failures", [])):
        raise ValueError("duplicate failure keys in canonical ebook index")
    verified = VERIFIED[extension]
    selected = {}
    for key, digest in verified.items():
        failure = failures.get(key)
        prior = files.get(key, {})
        if not (isinstance(failure, dict)
                and failure.get("source_extension") == extension
                and failure.get("profile") == target
                and failure.get("source_sha256") == digest
                and prior.get("source_sha256") == digest
                and ebook_profile_upgrade(extension, prior.get("profile")) == target
                and not prior.get("fallback") and not prior.get("object")):
            raise ValueError("verified failure checkpoint drifted: " + key)
        selected[key] = failure
    return selected


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", choices=("true", "false"), default="false")
    args = parser.parse_args()
    store = HubBucketStore()
    summary = {"kind": "reconcile-verified-ebook-failures", "apply": args.apply == "true", "extensions": {}}
    planned = []
    for extension in sorted(VERIFIED):
        canonical_path = f"chapters/ebook/{extension}/index.json"
        raw, payload = _load(store, BUCKET, canonical_path)
        selected = _validate_canonical(extension, payload)
        shard_count = 8
        shard_removed = 0
        shard_plans = []
        seen_shards = set()
        for shard_index in range(shard_count):
            shard_path = f"chapters/ebook/{extension}/index-{shard_index:02d}.json"
            shard_raw, shard_payload = _load(store, BUCKET, shard_path)
            if shard_payload.get("version") != 1 or shard_payload.get("kind") != "ebook-chapter-stream-index":
                raise ValueError("unexpected shard contract: " + shard_path)
            removed = set()
            for failure in shard_payload.get("failures", []):
                key = failure.get("key")
                if key in selected:
                    if (failure.get("source_sha256") != selected[key].get("source_sha256")
                            or failure.get("profile") != selected[key].get("profile")):
                        raise ValueError("shard failure identity differs: " + key)
                    if key in seen_shards:
                        raise ValueError("verified failure appears in multiple shards: " + key)
                    seen_shards.add(key)
                    removed.add(key)
            if removed:
                shard_removed += len(removed)
                shard_plans.append((shard_path, shard_raw, _rewrite(shard_raw, removed, shard_path), len(removed)))
        if seen_shards != set(selected):
            raise ValueError("verified failures do not match the eight shard indexes: " + extension)
        updated = _rewrite(raw, set(selected), canonical_path)
        summary["extensions"][extension] = {
            "canonical_path": canonical_path,
            "before_failures": len(payload.get("failures", [])),
            "removed_failures": len(selected),
            "after_failures": len(json.loads(updated).get("failures", [])),
            "shard_removed": shard_removed,
            "before_sha256": _digest(raw),
            "after_sha256": _digest(updated),
        }
        planned.append((extension, canonical_path, raw, updated, shard_plans))
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True), flush=True)
    if args.apply != "true":
        return 0
    for extension, canonical_path, before_raw, updated, shard_plans in planned:
        for shard_path, shard_raw, shard_updated, _count in shard_plans:
            current, _ = _load(store, BUCKET, shard_path)
            if _digest(current) != _digest(shard_raw):
                raise ValueError("shard index changed before repair write: " + shard_path)
            store.put_bytes(BUCKET, shard_path, shard_updated)
            readback_raw, readback = _load(store, BUCKET, shard_path)
            if _digest(readback_raw) != _digest(shard_updated) or readback != json.loads(shard_updated):
                raise ValueError("shard repair readback differs: " + shard_path)
        current, _ = _load(store, BUCKET, canonical_path)
        if _digest(current) != _digest(before_raw):
            raise ValueError("canonical index changed before repair write: " + canonical_path)
        store.put_bytes(BUCKET, canonical_path, updated)
        readback_raw, readback = _load(store, BUCKET, canonical_path)
        if _digest(readback_raw) != _digest(updated) or readback != json.loads(updated):
            raise ValueError("canonical repair readback differs: " + canonical_path)
    summary["verified"] = True
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
