#!/usr/bin/env python3
"""Remove cancelled forced-profile audio checkpoints from shard indexes.

The 2026-12-16 forced profile-upgrade runs were cancelled after they wrote
Opus/WebM checkpoints for sources that already had native media entries in the
canonical audio index.  This one-shot reconciliation drops only those dated
shard checkpoints with exact canonical source identity, using S3 conditional
writes and readback.  Canonical indexes, native entries and immutable objects
are left untouched for the ordinary Reader GC path.
"""

from __future__ import annotations

import argparse
import copy
import json
import os
import secrets
from pathlib import Path

ROOT = "media/audio"
INDEX = ROOT + "/index.json"
SHARD = ROOT + "/index-{number:02d}.json"
BUCKET = "vomebook/reader-assets-v2"
MODERN_PROFILES = {"ffmpeg-audio-opus-webm-v2", "ffmpeg-audio-opus-webm-v3"}
FORCED_PREFIX = "2026-12-16T"
NATIVE_EXTENSIONS = {"mp3", "mpga", "wav", "flac", "m4a"}
CANONICAL_REPLACEMENT_PROFILES = {"native-media-cdn-v1", "ffmpeg-audio-mp3-v1"}


def _key_rows(value, label):
    if not isinstance(value, dict) or not isinstance(value.get("files"), list):
        raise ValueError("invalid audio index: " + label)
    rows = {}
    for entry in value["files"]:
        if not isinstance(entry, dict) or not isinstance(entry.get("key"), str) or not entry["key"]:
            raise ValueError("invalid audio index row: " + label)
        if entry["key"] in rows:
            raise ValueError("duplicate audio index key: " + label)
        rows[entry["key"]] = entry
    return rows


def plan_cleanup(canonical, shards):
    """Return per-shard removal plans without mutating inputs."""
    canonical_rows = _key_rows(canonical, "canonical")
    plans = {}
    for number, snapshot in sorted(shards.items()):
        rows = snapshot["value"]
        _key_rows(rows, "shard-" + str(number))
        removed, kept = [], []
        for entry in rows["files"]:
            profile = entry.get("profile")
            forced = (profile in MODERN_PROFILES
                      and str(entry.get("checkpointed_at", "")).startswith(FORCED_PREFIX))
            if not forced:
                kept.append(entry)
                continue
            key = entry["key"]
            prior = canonical_rows.get(key)
            if prior is None:
                raise ValueError("forced shard entry lacks canonical row: " + key)
            if prior.get("profile") not in CANONICAL_REPLACEMENT_PROFILES:
                raise ValueError("canonical profile is not a native replacement: " + key)
            if prior.get("source_sha256") != entry.get("source_sha256"):
                raise ValueError("canonical source digest differs: " + key)
            if entry.get("extension") not in NATIVE_EXTENSIONS:
                raise ValueError("forced shard extension is not native-compatible: " + key)
            removed.append(entry)
        if removed:
            replacement = copy.deepcopy(rows)
            replacement["files"] = kept
            plans[number] = {"previous": snapshot, "value": replacement, "removed": removed}
    return plans


def summary(plans):
    removed = [entry for plan in plans.values() for entry in plan["removed"]]
    objects = sorted({entry["object"] for entry in removed if isinstance(entry.get("object"), str)})
    return {
        "kind": "reader-cancelled-audio-profile-reconcile",
        "version": 1,
        "shard_count": len(plans),
        "removed_entries": len(removed),
        "removed_bytes": sum(int(entry.get("bytes") or 0) for entry in removed),
        "removed_profiles": {profile: sum(1 for entry in removed if entry.get("profile") == profile)
                             for profile in sorted(MODERN_PROFILES)},
        "shards": {str(number): {
            "removed": len(plan["removed"]),
            "keys": sorted(entry["key"] for entry in plan["removed"]),
            "objects": sorted(entry["object"] for entry in plan["removed"] if entry.get("object")),
        } for number, plan in sorted(plans.items())},
        "unique_objects": objects,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        from .reader_stream_checkpoint_cas import ConditionalCheckpointStore
        from .reader_stream_index import validate_index
    except ImportError:
        from reader_stream_checkpoint_cas import ConditionalCheckpointStore
        from reader_stream_index import validate_index

    store = ConditionalCheckpointStore()
    canonical_snapshot = store.read(BUCKET, INDEX)
    if canonical_snapshot.value is None:
        raise ValueError("canonical audio index is missing")
    validate_index(canonical_snapshot.value, "canonical audio index")
    shards = {}
    for number in range(8):
        snapshot = store.read(BUCKET, SHARD.format(number=number))
        if snapshot.value is None:
            raise ValueError("audio shard is missing: " + str(number))
        validate_index(snapshot.value, "audio shard " + str(number))
        shards[number] = {"value": snapshot.value, "etag": snapshot.etag,
                          "raw_sha256": snapshot.raw_sha256}
    plans = plan_cleanup(canonical_snapshot.value, shards)
    report = summary(plans)
    report["apply"] = args.apply
    report["status"] = "planned"
    if args.apply:
        completed = []
        for number, plan in sorted(plans.items()):
            path = SHARD.format(number=number)
            operation_id = secrets.token_hex(16)
            value = copy.deepcopy(plan["value"])
            value["checkpoint_operation"] = operation_id
            result = store.write_once(BUCKET, path, value, plan["previous"]["etag"],
                                      operation_id=operation_id)
            observed = store.read(BUCKET, path)
            if observed.value != value or observed.value is None:
                raise RuntimeError("audio shard readback differs: " + path)
            completed.append({"shard": number, "result": result,
                              "etag": observed.etag, "raw_sha256": observed.raw_sha256})
        report["status"] = "applied"
        report["writes"] = completed
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
                           encoding="utf-8")
    print(json.dumps({k: report[k] for k in ("status", "removed_entries", "removed_bytes", "shards")},
                     ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
