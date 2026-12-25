#!/usr/bin/env python3
"""Temporary exact cleanup of one stale verified large-HTM hold notice."""

from __future__ import annotations

import argparse
import hashlib
import json
import secrets

from scripts.reader_stream_checkpoint_cas import ConditionalCheckpointStore

BUCKET = "vomebook/reader-assets-v2"
PATH = "documents/web/htm/index.json"
EXPECTED_PARENT_SHA256 = "ca6e7a9fc7957e35f8478cee6c5d50f3acbb7d4229df39c288ee497fc7a8f278"
EXPECTED_KIND = "web-document-stream-index"
EXPECTED_FAILURE = {
    "error": "old_web_readback_size",
    "extension": "htm",
    "key": "VoiceOfML/VOMEBOOK\0马列之声ebook小组第二批成果集成赞助部分/jiang/港澳左派斗争史料集成/反英抗暴/六七暴动：港英政府镇压左派工人运动_叙利亚战争吧_百度贴吧.htm",
    "path": "马列之声ebook小组第二批成果集成赞助部分/jiang/港澳左派斗争史料集成/反英抗暴/六七暴动：港英政府镇压左派工人运动_叙利亚战争吧_百度贴吧.htm",
    "profile": "web-utf8-typography-v4",
    "profile_upgrade_hold": True,
    "repo": "VoiceOfML/VOMEBOOK",
    "source_revision": "f0ddb6f6b71cb2b6cdab05e7729082cbb38e6f5b",
    "source_sha256": "7b96c71f55121b7694e43ccad63d66ae33b562f6d685d12ca222a632199591b8",
}
EXPECTED_ROUTE = {
    "bucket": BUCKET,
    "bytes": 10296371,
    "checkpointed_at": "2026-10-22T16:48:08.057017+00:00",
    "extension": "htm",
    "key": EXPECTED_FAILURE["key"],
    "manifest": "documents/web/htm/e7597ae96cff8e90a7cbcde546ba73c4654886e32482d00009c6c7171c5c924b/document-manifest.json",
    "mode": "document-stream",
    "object": "documents/web/htm/e7597ae96cff8e90a7cbcde546ba73c4654886e32482d00009c6c7171c5c924b/document.html",
    "path": EXPECTED_FAILURE["path"],
    "processing_roots": [
        "reader-index/processing/stream-upload-e657f13a8eeed33b7a6847349228e62b.json"
    ],
    "repo": "VoiceOfML/VOMEBOOK",
    "sha256": "41114af695f939fe98eaa18e09db29cb61fc55eb816e0e688515781a903c55be",
    "source_revision": "fd5bd9bfe8737abe4e2d68306b100bd33330d6be",
    "source_sha256": "7b96c71f55121b7694e43ccad63d66ae33b562f6d685d12ca222a632199591b8",
}
EXPECTED_MANIFEST = {
    "bytes": 10296371,
    "kind": "web-document-stream",
    "path": "document.html",
    "sha256": "41114af695f939fe98eaa18e09db29cb61fc55eb816e0e688515781a903c55be",
    "source_extension": "htm",
    "source_sha256": "7b96c71f55121b7694e43ccad63d66ae33b562f6d685d12ca222a632199591b8",
    "version": 1,
}


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _encoded(value: dict) -> bytes:
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False) + "\n").encode("utf-8")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", choices=("true", "false"), default="false")
    args = parser.parse_args()
    store = ConditionalCheckpointStore()
    snapshot = store.read(BUCKET, PATH)
    if snapshot.raw is None or snapshot.raw_sha256 is None or snapshot.etag is None:
        raise RuntimeError("HTM canonical index is missing")
    if snapshot.raw_sha256 != EXPECTED_PARENT_SHA256:
        raise RuntimeError("HTM canonical index parent SHA-256 differs; inspect before any cleanup")
    value = snapshot.value
    if value.get("version") != 1 or value.get("kind") != EXPECTED_KIND:
        raise RuntimeError("HTM canonical index contract differs")
    failures = value.get("failures")
    if failures != [EXPECTED_FAILURE]:
        raise RuntimeError("HTM canonical failure notice set differs")
    files = {entry.get("key"): entry for entry in value.get("files", []) if isinstance(entry, dict)}
    if len(files) != len(value.get("files", [])):
        raise RuntimeError("HTM canonical index has duplicate file keys")
    if files.get(EXPECTED_FAILURE["key"]) != EXPECTED_ROUTE:
        raise RuntimeError("HTM current target route differs from the verified v4 route")
    manifest_raw = store.store.read_bytes(BUCKET, EXPECTED_ROUTE["manifest"])
    if json.loads(manifest_raw) != EXPECTED_MANIFEST:
        raise RuntimeError("HTM target manifest differs from the verified route manifest")
    object_raw = store.store.read_bytes(BUCKET, EXPECTED_ROUTE["object"])
    if len(object_raw) != EXPECTED_ROUTE["bytes"] or _sha(object_raw) != EXPECTED_ROUTE["sha256"]:
        raise RuntimeError("HTM target document readback differs from the verified route")
    updated = {**value, "failures": [], "checkpoint_operation": secrets.token_hex(16)}
    target_raw = _encoded(updated)
    summary = {
        "kind": "reconcile-verified-htm-hold-notice",
        "apply": args.apply == "true",
        "path": PATH,
        "parent_sha256": snapshot.raw_sha256,
        "parent_checkpoint_operation": value.get("checkpoint_operation"),
        "target_checkpoint_operation": updated["checkpoint_operation"],
        "target_sha256": _sha(target_raw),
        "removed_failure": EXPECTED_FAILURE,
        "verified_route": {
            "key": EXPECTED_ROUTE["key"],
            "profile": EXPECTED_FAILURE["profile"],
            "object": EXPECTED_ROUTE["object"],
            "sha256": EXPECTED_ROUTE["sha256"],
            "bytes": EXPECTED_ROUTE["bytes"],
            "manifest": EXPECTED_ROUTE["manifest"],
        },
        "files": len(files),
        "failures_before": len(failures),
        "failures_after": 0,
    }
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True), flush=True)
    if args.apply != "true":
        return 0
    outcome = store.write_once(BUCKET, PATH, updated, snapshot.etag,
                               operation_id=updated["checkpoint_operation"])
    after = store.read(BUCKET, PATH)
    if after.raw is None or after.raw_sha256 != summary["target_sha256"] or after.value != updated:
        raise RuntimeError("HTM canonical cleanup readback differs")
    summary["outcome"] = outcome
    summary["verified"] = True
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
