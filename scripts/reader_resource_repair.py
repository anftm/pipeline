#!/usr/bin/env python3
"""Restore missing original-image bundles under the central writer lock."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
import uuid

try:
    from . import pilot_image_page_stream as images, reader_lifecycle as lifecycle
    from .reader_bucket_store import HubBucketStore, retry_read
    from .reader_producer_scope import load_config
except ImportError:
    import pilot_image_page_stream as images
    import reader_lifecycle as lifecycle
    from reader_bucket_store import HubBucketStore, retry_read
    from reader_producer_scope import load_config

ASSETS, PDF = lifecycle.READER_ASSETS_BUCKET, lifecycle.READER_ASSETS_BUCKET
SIDECAR = "reader-index/reader_assets.json.gz"
IMAGE_MANIFEST = re.compile(r"pages/image/(jpg|jpeg|png|bmp|webp|tif|tiff)/([0-9a-f]{64})/page-manifest\.json")


def assert_writer():
    repo = load_config()["publisher_repository"]
    if (os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("GITHUB_REPOSITORY") != repo
            or os.environ.get("GITHUB_WORKFLOW_REF") != repo + "/.github/workflows/reader-resource-repair.yml@refs/heads/main"
            or not os.environ.get("GITHUB_RUN_ID")):
        raise RuntimeError("resource repair requires the central serialized workflow")


def encode(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n").encode()


def report_artifact(run):
    if run.get("status") != "completed":
        raise ValueError("GC source report run is incomplete")
    allowed = {".github/workflows/reader-gc-collect.yml": ("reader-gc-collection", "collection.json"),
               ".github/workflows/reader-gc.yml": ("reader-gc-report", "reader-gc-report.json")}
    if run.get("path") not in allowed:
        raise ValueError("source report is not a central GC workflow")
    return allowed[run["path"]]


def missing_references(report):
    graph = report.get("graph") or report
    if graph.get("version") != 1 or not isinstance(graph.get("missing"), list):
        raise ValueError("repair requires a complete GC report artifact")
    refs = set()
    for value in graph["missing"]:
        if not isinstance(value, str) or ":" not in value:
            raise ValueError("invalid missing resource")
        bucket, path = value.split(":", 1)
        if bucket == ASSETS and IMAGE_MANIFEST.fullmatch(path):
            refs.add((bucket, path))
    return refs


def absent(store, bucket, path):
    try:
        retry_read(lambda: store.read_bytes(bucket, path))
    except FileNotFoundError:
        return True
    return False


def _validate_image_source_path(repo, path, match):
    if (not re.fullmatch(r"VoiceOfML/[A-Za-z0-9._-]+", repo)
            or any(part in {"", ".", ".."} for part in path.split("/"))
            or "\\" in path or any(ord(char) < 32 for char in path)
            or path.rsplit(".", 1)[-1].lower() != match[1]):
        raise ValueError("image repair source does not match sidecar")


def _image_source_identity(key, ref):
    match = IMAGE_MANIFEST.fullmatch(ref[1])
    if not match or not isinstance(key, str) or key.count("\0") != 1:
        raise ValueError("invalid source identity for image repair")
    repo, path = key.split("\0")
    _validate_image_source_path(repo, path, match)
    return repo, path, match


def _matching_image_rows(key, manifest_path, image_index):
    return [row for row in image_index.get('files', [])
            if isinstance(row, dict) and row.get('key') == key
            and row.get('manifest') == manifest_path]


def _image_source_digest(key, ref, match, image_index):
    # Legacy roots were named by source SHA; new immutable roots also bind
    # rendered bytes. Never mistake the latter's root digest for source SHA.
    digest = None
    if image_index is not None:
        rows = _matching_image_rows(key, ref[1], image_index)
        if len(rows) > 1:
            raise ValueError('duplicate image index owner')
        if rows:
            digest = rows[0].get('source_sha256')
    digest = digest or match[2]
    if not isinstance(digest, str) or not re.fullmatch(r'[0-9a-f]{64}', digest):
        raise ValueError('invalid image source checksum')
    return digest


def image_plan(sidecar, missing, image_index=None):
    result = {}
    for key, entry in sidecar["f"].items():
        ref = (entry.get("b"), entry.get("p"))
        if ref not in missing or entry.get("s") != 2 or entry.get("m") != "i":
            continue
        repo, path, match = _image_source_identity(key, ref)
        digest = _image_source_digest(key, ref, match, image_index)
        result.setdefault(ref, []).append({"key": key, "repo": repo, "path": path,
                                         "extension": match[1], "source_sha256": digest,
                                         "legacy_source_addressed": digest == match[2]})
    return result


def _pin_image_item(item, files, revision, pinned):
    info = files.get(item["path"])
    if info is None:
        raise FileNotFoundError("pinned original image source is missing")
    digest = getattr(getattr(info, "lfs", None), "sha256", None)
    if digest and digest != item["source_sha256"]:
        raise ValueError("current original image differs from referenced source checksum")
    pinned[item["key"]] = {**item, "revision": revision, "bytes": info.size}


def _pin_repository_images(api, plan, repo, pinned):
    revision = retry_read(lambda: api.repo_info(repo, repo_type="dataset").sha)
    if not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise ValueError("image repair source revision is not immutable")
    entries = [item for items in plan.values() for item in items if item["repo"] == repo]
    for offset in range(0, len(entries), 50):
        chunk = entries[offset:offset + 50]
        metadata = retry_read(lambda: api.get_paths_info(repo, [item["path"] for item in chunk],
                                                        repo_type="dataset", revision=revision))
        files = {entry.path: entry for entry in metadata if hasattr(entry, "size")}
        for item in chunk:
            _pin_image_item(item, files, revision, pinned)


def pin_image_sources(api, plan):
    pinned = {}
    repositories = sorted({item["repo"] for items in plan.values() for item in items})
    for repo in repositories:
        _pin_repository_images(api, plan, repo, pinned)
    return pinned


def publish_bundle(store, bucket, files, ref, *, apply):
    from huggingface_hub import batch_bucket_files
    changed = []
    for path, local in sorted(files.items()):
        try:
            old = retry_read(lambda: store.read_bytes(bucket, path))
        except FileNotFoundError:
            changed.append((str(local), path))
        else:
            if old != local.read_bytes():
                raise ValueError("immutable repair object conflicts with published bytes")
    if not apply:
        return {"new_objects": len(changed), "applied": False}
    assert_writer()
    root = ref["path"].rsplit("/", 1)[0]
    protection = lifecycle.processing_record([{"bucket": bucket, "root": root}], "reader-resource-repair",
        {"repository": os.environ.get("GITHUB_REPOSITORY"), "run_id": os.environ.get("GITHUB_RUN_ID")})
    protection_path = "reader-index/processing/repair-" + uuid.uuid4().hex + ".json"
    store.put_json(ASSETS, protection_path, protection)
    if changed:
        batch_bucket_files(bucket, add=changed, token=store.token(bucket))
    for path, local in sorted(files.items()):
        if retry_read(lambda: store.read_bytes(bucket, path)) != local.read_bytes():
            raise ValueError("repaired object readback mismatch")
    registry_path = "reader-index/resource_repairs.json"
    try:
        registry = json.loads(retry_read(lambda: store.read_bytes(ASSETS, registry_path)))
    except FileNotFoundError:
        registry = {"version": 1, "kind": "reader-resource-repairs", "files": {}}
    registry["files"][bucket + ":" + ref["path"]] = {"resources": [ref], "status": "ready"}
    store.put_json(ASSETS, registry_path, registry)
    sidecar = json.loads(gzip.decompress(retry_read(lambda: store.read_bytes(ASSETS, SIDECAR))))
    catalog = json.loads(retry_read(lambda: store.read_bytes(ASSETS, "reader-index/reader_catalog.json")))
    generation = catalog["current"]["generation"]
    sidecar_sha = hashlib.sha256(json.dumps(sidecar, ensure_ascii=False, sort_keys=True,
                                          separators=(",", ":")).encode()).hexdigest()
    if catalog["generations"][generation]["sidecar_sha256"] != sidecar_sha:
        raise ValueError("repair handoff catalog differs from current sidecar")
    lifecycle.validate_processing_handoff(protection, {"path": ref["path"]})
    store.put_json(ASSETS, protection_path, lifecycle.release_processing(protection, generation))
    return {"new_objects": len(changed), "applied": True, "generation": generation,
            "processing_root": protection_path}


def _read_image_index(store, missing):
    if not missing:
        return None
    try:
        image_index = json.loads(retry_read(lambda: store.read_bytes(ASSETS, 'pages/image/index-v2.json')))
    except FileNotFoundError:
        return None  # historical source-addressed routes only
    if image_index is not None and (not isinstance(image_index, dict)
                                    or not isinstance(image_index.get('files'), list)):
        raise ValueError('invalid canonical image index')
    return image_index


def _select_image_plan(sidecar, missing, image_index, limit):
    plan = image_plan(sidecar, missing, image_index)
    selected = [("image", bucket, path) for bucket, path in sorted(plan)]
    if limit:
        selected = selected[:limit]
    return plan, selected


def _repair_image(store, kind, bucket, path, plan, pinned, result, apply, selected_count):
    with tempfile.TemporaryDirectory(prefix="reader-resource-repair-") as directory:
        bundle = Path(directory)
        item = pinned[plan[(bucket, path)][0]["key"]]
        entry, files = images.build_one(item, bundle, store.token(ASSETS), ASSETS,
                                        legacy_source_addressed=item['legacy_source_addressed'])
        if entry.get("manifest") != path:
            raise ValueError("rebuilt image changed immutable path")
        manifest_raw = Path(files[path]).read_bytes()
        ref = {"bucket": bucket, "path": path, "bytes": len(manifest_raw),
               "sha256": hashlib.sha256(manifest_raw).hexdigest(), "role": "runtime"}
        files = {key: Path(local) for key, local in files.items()}
        pages = entry["page_count"]
        publication = publish_bundle(store, bucket, files, ref, apply=apply)
        result["restored"].append({"kind": kind, "resource": ref, "pages": pages, **publication})
        print(f"restored {kind}: {len(result['restored'])}/{selected_count}; {pages} pages", flush=True)


def _process_selected_item(store, kind, bucket, path, plan, pinned, result, apply,
                           save, selected_count):
    try:
        if not absent(store, bucket, path):
            result["already_present"].append({"bucket": bucket, "path": path})
            save()
            return
        _repair_image(store, kind, bucket, path, plan, pinned, result, apply, selected_count)
    except Exception as error:
        result["failed"].append({"kind": kind, "bucket": bucket, "path": path,
                                 "error_type": type(error).__name__,
                                 "http_status": getattr(getattr(error, "response", None), "status_code", None)})
        print(f"repair failed: {kind}: {path}: {type(error).__name__}", flush=True)
    save()


def run(store, report, output, *, apply=False, limit=0, mode="all"):
    if mode not in {'all', 'images'}:
        raise ValueError('detached document text recovery has been retired')
    if apply:
        assert_writer()
    missing = missing_references(report)
    sidecar = json.loads(gzip.decompress(retry_read(lambda: store.read_bytes(ASSETS, SIDECAR))))
    image_index = _read_image_index(store, missing)
    plan, selected = _select_image_plan(sidecar, missing, image_index, limit)
    selected_plan = {(bucket, path): plan[(bucket, path)] for _, bucket, path in selected}
    pinned = pin_image_sources(store.api, selected_plan) if selected else {}
    result = {"version": 1, "applied": apply, "selected": len(selected), "restored": [],
              "already_present": [], "failed": [], "started_at": lifecycle.now_iso()}
    output.parent.mkdir(parents=True, exist_ok=True)
    def save():
        output.write_bytes(encode(result))
        if apply:
            status = {"version": 1, "selected": result["selected"],
                      "restored": len(result["restored"]), "already_present": len(result["already_present"]),
                      "failed": len(result["failed"]), "updated_at": lifecycle.now_iso()}
            store.put_json(ASSETS, "reader-index/gc/repair-" + os.environ["GITHUB_RUN_ID"] + "/progress.json", status)
    save()
    for kind, bucket, path in selected:
        _process_selected_item(store, kind, bucket, path, plan, pinned, result, apply,
                               save, len(selected))
    result["finished_at"] = lifecycle.now_iso()
    result["complete"] = not result["failed"]
    save()
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--mode", choices=("all", "images"), default="all")
    args = parser.parse_args()
    if args.limit < 0:
        parser.error("limit must be non-negative")
    result = run(HubBucketStore(), json.loads(args.report.read_text()), args.output,
                 apply=args.apply, limit=args.limit, mode=args.mode)
    print(json.dumps({key: len(value) for key, value in result.items() if isinstance(value, list)}), flush=True)
    return 0 if result["complete"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
