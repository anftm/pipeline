#!/usr/bin/env python3
"""Remove only the exact, pre-conversion profile failure checkpoints from a failed batch."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from pathlib import Path

try:
    from .reader_bucket_store import HubBucketStore, retry_read
    from .reader_chapter_profiles import ebook_profile_upgrade, ebook_upgrade_profile
except ImportError:
    from reader_bucket_store import HubBucketStore, retry_read
    from reader_chapter_profiles import ebook_profile_upgrade, ebook_upgrade_profile


EXPECTED_ERROR = "ValueError: native EPUB candidate requires a pinned source"
BUCKET = "vomebook/reader-assets-v2"


def _digest(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _validate_and_rewrite(extension: str, proof_path: Path, expected: int, errors: set[str]):
    proof = json.loads(proof_path.read_text(encoding="utf-8"))
    keys = proof.get("profile_keys")
    if not isinstance(keys, dict) or not keys:
        raise ValueError("profile proof is missing profile_keys")
    target = ebook_upgrade_profile(extension)
    if target is None:
        raise ValueError("unsupported ebook extension")
    store = HubBucketStore()
    path = f"chapters/ebook/{extension}/index.json"
    before_raw = store.read_bytes(BUCKET, path)
    before = json.loads(before_raw)
    if before.get("version") != 1 or before.get("kind") != "ebook-chapter-stream-index":
        raise ValueError("unexpected ebook index contract")
    files = {entry["key"]: entry for entry in before.get("files", [])}
    if len(files) != len(before.get("files", [])):
        raise ValueError("duplicate file keys in ebook index")
    failures = before.get("failures", [])
    remove, keep = [], []
    seen = set()
    for failure in failures:
        key = failure.get("key")
        digest = keys.get(key)
        prior = files.get(key, {})
        exact = (
            failure.get("source_extension") == extension
            and failure.get("profile") == target
            and failure.get("error") in errors
            and isinstance(digest, str)
            and failure.get("source_sha256") == digest
            and isinstance(prior.get("source_sha256"), str)
            and prior.get("source_sha256") == digest
            and ebook_profile_upgrade(extension, prior.get("profile")) == target
            and not prior.get("fallback")
            and not prior.get("object")
        )
        if exact:
            if key in seen:
                raise ValueError("duplicate exact profile failure key")
            seen.add(key)
            remove.append(key)
        else:
            keep.append(failure)
    if len(remove) != expected:
        raise ValueError(f"expected {expected} exact failures, found {len(remove)}")
    if len(remove) != len(failures):
        raise ValueError("refusing to remove a subset of unexpected failure records")
    updated = {**before, "failures": keep}
    updated_raw = (json.dumps(updated, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()
    return store, path, before_raw, before, updated, updated_raw, remove


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--extension", required=True, choices=("epub", "mobi", "azw3", "fb2"))
    parser.add_argument("--proof", type=Path, required=True)
    parser.add_argument("--expect", type=int, default=200)
    parser.add_argument("--error", action="append", dest="errors")
    parser.add_argument("--apply", choices=("true", "false"), default="false")
    args = parser.parse_args()
    errors = set(args.errors or [EXPECTED_ERROR])
    store, path, before_raw, before, updated, updated_raw, removed = _validate_and_rewrite(
        args.extension, args.proof, args.expect, errors)
    result = {
        "kind": "reconcile-ebook-profile-failures",
        "extension": args.extension,
        "path": path,
        "before_files": len(before.get("files", [])),
        "before_failures": len(before.get("failures", [])),
        "removed_failures": len(removed),
        "errors": sorted(errors),
        "after_files": len(updated.get("files", [])),
        "after_failures": len(updated.get("failures", [])),
        "before_sha256": _digest(before_raw),
        "after_sha256": _digest(updated_raw),
        "apply": args.apply == "true",
    }
    if args.apply == "true":
        # Re-read immediately before the mutation; abort on any concurrent change.
        current = retry_read(lambda: store.read_bytes(BUCKET, path))
        if _digest(current) != result["before_sha256"]:
            raise ValueError("canonical ebook index changed before repair write")
        store.put_bytes(BUCKET, path, updated_raw)
        readback = retry_read(lambda: store.read_bytes(BUCKET, path))
        if _digest(readback) != result["after_sha256"]:
            raise ValueError("repaired ebook index readback differs")
        if json.loads(readback) != updated:
            raise ValueError("repaired ebook index payload differs")
        result["verified"] = True
    print(json.dumps(result, ensure_ascii=False, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
