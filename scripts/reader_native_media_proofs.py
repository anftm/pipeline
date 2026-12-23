"""Seed codec-verified direct media proofs from a read-only audit artifact.

A browser-native media extension is not proof that the container codec is
browser-native.  Direct playback is recorded only after ffprobe verified the
exact source revision and bytes; unproven or changed sources stay in the
format backlog so the media stream converter probes and transcodes them.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re
import zipfile

import requests
from huggingface_hub import HfApi

try:
    from . import publish_reader_v3 as publication
    from . import reader_assets, reader_format_backlog as backlog, reader_native_reclaim as reclaim
    from . import reader_stream_index, search_publication_pointer
    from .reader_bucket_store import HubBucketStore, retry_read
except ImportError:
    import publish_reader_v3 as publication
    import reader_assets
    import reader_format_backlog as backlog
    import reader_native_reclaim as reclaim
    import reader_stream_index
    import search_publication_pointer
    from reader_bucket_store import HubBucketStore, retry_read

ASSETS = reader_assets.READER_ASSETS_BUCKET
KINDS = ("audio", "video")
INDEX_PATHS = {kind: f"media/{kind}/index.json" for kind in KINDS}
REPORT_KIND = "reader-native-media-codec-audit"
PLAN_KIND = "reader-native-media-direct-proofs-plan"
RECEIPT_KIND = "reader-native-media-direct-proofs-receipt"
PREFIX = "reader-index/gc/native-media-direct-proofs/"
SHA = re.compile(r"[0-9a-f]{64}\Z")
REV = re.compile(r"[0-9a-f]{40}\Z")
SEED_ID = re.compile(r"[a-z0-9-]{8,80}\Z")
MAX_ARTIFACT_BYTES = 32 * 1024 * 1024
BATCH = 100


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _encode(value: dict) -> bytes:
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode("utf-8")


def _plan_path(seed_id: str) -> str:
    return PREFIX + seed_id + "/plan.json.gz"


def _receipt_path(seed_id: str) -> str:
    return PREFIX + seed_id + "/receipt.json"


def _validate_options(raw: str) -> dict:
    try:
        options = json.loads(raw)
    except (TypeError, json.JSONDecodeError) as error:
        raise ValueError("invalid native media proof options") from error
    if (not isinstance(options, dict) or set(options) != {"seed_id", "artifact_id"}
            or not isinstance(options["seed_id"], str) or not SEED_ID.fullmatch(options["seed_id"])
            or type(options["artifact_id"]) is not int or options["artifact_id"] <= 0):
        raise ValueError("native media proof options require seed_id and artifact_id")
    return options


def _fetch_artifact(artifact_id: int) -> dict:
    token = os.environ.get("GH_TOKEN")
    repository = os.environ.get("GITHUB_REPOSITORY")
    if not token or not repository:
        raise RuntimeError("native media proof seeding requires GH_TOKEN and GITHUB_REPOSITORY")
    response = requests.get(
        f"https://api.github.com/repos/{repository}/actions/artifacts/{artifact_id}/zip",
        headers={"Authorization": "Bearer " + token, "Accept": "application/vnd.github+json"},
        timeout=180)
    if response.status_code != 200:
        raise RuntimeError(f"native media audit artifact HTTP {response.status_code}")
    if len(response.content) > MAX_ARTIFACT_BYTES:
        raise ValueError("native media audit artifact is oversized")
    try:
        archive = zipfile.ZipFile(io.BytesIO(response.content))
    except zipfile.BadZipFile as error:
        raise ValueError("native media audit artifact is not a zip archive") from error
    names = [name for name in archive.namelist() if name.endswith("native-media-codecs.json")]
    if len(names) != 1:
        raise ValueError("native media audit artifact must contain one report")
    raw = archive.read(names[0])
    if len(raw) > MAX_ARTIFACT_BYTES:
        raise ValueError("native media audit report is oversized")
    try:
        report = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("native media audit report is not JSON") from error
    if (not isinstance(report, dict) or report.get("version") != 1
            or report.get("kind") != REPORT_KIND or report.get("remote_writes") != 0
            or report.get("publication_ready") is not False
            or not isinstance(report.get("results"), list)
            or not isinstance(report.get("search_generation"), str)
            or not SHA.fullmatch(report["search_generation"])):
        raise ValueError("native media audit report identity is invalid")
    return report


def _current_records(store) -> tuple[str, dict, set, str]:
    pointer_raw = store.read_bytes(backlog.SEARCH_BUCKET, backlog.CURRENT)
    generation = search_publication_pointer.decode_pointer(pointer_raw)["desired"]
    _, corpus, revisions = backlog.capture_generation(store, generation)
    records = backlog.source_records(corpus, revisions)
    pointer, catalog = publication.current(store)
    if not pointer or not catalog.get("base_sidecar"):
        raise ValueError("native media proof seeding requires a pinned Reader generation")
    base = publication.pinned_base(store, catalog, {})
    sidecar_raw = store.read_bytes(ASSETS, catalog["base_sidecar"]["path"])
    if _sha(sidecar_raw) != catalog["base_sidecar"]["sha256"]:
        raise ValueError("pinned Reader sidecar differs from the current catalog")
    if store.read_bytes(backlog.SEARCH_BUCKET, backlog.CURRENT) != pointer_raw:
        raise ValueError("search pointer changed during native media proof seeding")
    return generation, records, set(base.get("f", {})), _sha(sidecar_raw)


def _download_digest(item: dict, token: str | None) -> str | None:
    url = reader_assets.source_url(item["repo"], item["source_revision"], item["path"])
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    digest = hashlib.sha256()
    total = 0
    try:
        with requests.get(url, headers=headers, stream=True, timeout=180) as response:
            if response.status_code != 200:
                return None
            for chunk in response.iter_content(1024 * 1024):
                if not chunk:
                    continue
                total += len(chunk)
                if total > max(512 * 1024 * 1024, item["source_bytes"] + 1):
                    return None
                digest.update(chunk)
    except requests.RequestException:
        return None
    return digest.hexdigest() if total == item["source_bytes"] else None


def _source_digests(items: list[dict], token: str | None) -> dict[str, str]:
    api = HfApi(token=token)
    groups = defaultdict(list)
    for item in items:
        groups[(item["repo"], item["source_revision"])].append(item)
    result = {}
    for (repo, revision), rows in sorted(groups.items()):
        by_path = defaultdict(list)
        for item in rows:
            by_path[item["path"]].append(item)
        paths = sorted(by_path)
        for offset in range(0, len(paths), BATCH):
            batch = paths[offset:offset + BATCH]
            metadata = retry_read(lambda batch=batch, repo=repo, revision=revision:
                                  api.get_paths_info(repo, batch, revision=revision, repo_type="dataset"))
            found = {entry.path: entry for entry in metadata}
            for path in batch:
                values = by_path[path]
                entry = found.get(path)
                digest = None
                if entry is not None:
                    lfs = getattr(entry, "lfs", None)
                    if isinstance(lfs, dict):
                        digest = lfs.get("sha256")
                    elif lfs is not None:
                        digest = getattr(lfs, "sha256", None)
                if not isinstance(digest, str) or not SHA.fullmatch(digest):
                    digest = _download_digest(values[0], token)
                if isinstance(digest, str) and SHA.fullmatch(digest):
                    for item in values:
                        result[item["key"]] = digest
    return result


def _build_plan(store, options: dict) -> tuple[dict, bytes]:
    report = _fetch_artifact(options["artifact_id"])
    generation, records, routed, sidecar_sha = _current_records(store)
    raw_indexes = {}
    payloads = {}
    for kind, path in INDEX_PATHS.items():
        raw = store.read_bytes(ASSETS, path)
        if len(raw) > 32 * 1024 * 1024:
            raise ValueError("native media canonical index is oversized")
        try:
            payload = json.loads(raw)
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise ValueError(f"invalid media index JSON: {path}") from error
        reader_stream_index.validate_index(payload, path)
        raw_indexes[kind] = raw
        payloads[kind] = payload
    dedup = {}
    skipped = defaultdict(int)
    for row in report["results"]:
        if not isinstance(row, dict) or row.get("status") != "supported":
            continue
        key, extension = row.get("key"), row.get("extension")
        repo, path = row.get("repo"), row.get("path")
        revision, size, mode = row.get("source_revision"), row.get("source_bytes"), row.get("mode")
        if (not isinstance(key, str) or key.count("\0") != 1 or key != f"{repo}\0{path}"
                or not isinstance(extension, str)
                or extension.lower().lstrip(".") not in reader_assets.NATIVE_MEDIA_EXTENSIONS
                or not isinstance(revision, str) or not REV.fullmatch(revision)
                or type(size) is not int or size <= 0
                or mode not in {"audio", "video"}):
            skipped["malformed_report_rows"] += 1
            continue
        extension = extension.lower().lstrip(".")
        contract = reader_assets.BUCKET_NATIVE_MEDIA_EXTENSIONS[extension]
        if contract[1] != mode:
            skipped["malformed_report_rows"] += 1
            continue
        record = records.get(key)
        if record is None:
            skipped["not_in_current_generation"] += 1
            continue
        if (record["extension"] != extension or record["repo"] != repo or record["path"] != path
                or record["revision"] != revision or record["bytes"] != size):
            skipped["stale_generation_record"] += 1
            continue
        if not reader_assets.native_media_direct_allowed(extension, size):
            skipped["policy_large_media"] += 1
            continue
        if key in routed:
            skipped["existing_converted_route"] += 1
            continue
        if any(item.get("key") == key for item in payloads[mode].get("files", [])
               + payloads[mode].get("failures", [])):
            skipped["existing_index_route"] += 1
            continue
        value = {"key": key, "repo": repo, "path": path, "extension": extension,
                 "mode": mode, "source_revision": revision, "source_bytes": size}
        previous = dedup.get(key)
        if previous is not None and previous != value:
            raise ValueError(f"conflicting native media audit rows: {key}")
        dedup[key] = value
    token = os.environ.get("HF_TOKEN")
    digests = _source_digests(sorted(dedup.values(), key=lambda item: item["key"]), token)
    proofs = {kind: {} for kind in KINDS}
    for kind in KINDS:
        for entry in payloads[kind].get("native_direct", []):
            if not reader_assets.valid_native_media_direct_checkpoint(entry):
                raise ValueError("invalid existing native direct media checkpoint")
            proofs[kind][entry["key"]] = entry
    added = {kind: 0 for kind in KINDS}
    unchanged = {kind: 0 for kind in KINDS}
    for key, row in sorted(dedup.items()):
        digest = digests.get(key)
        if not isinstance(digest, str) or not SHA.fullmatch(digest):
            skipped["missing_source_digest"] += 1
            continue
        entry = {
            "key": key, "repo": row["repo"], "path": row["path"],
            "extension": row["extension"], "mode": row["mode"],
            "profile": reader_assets.NATIVE_MEDIA_PROFILE,
            "proof": "native-browser-media-codec-v1",
            "source_revision": row["source_revision"],
            "source_sha256": digest, "source_bytes": row["source_bytes"],
        }
        if not reader_assets.valid_native_media_direct_checkpoint(entry):
            raise ValueError(f"invalid generated native media proof: {key}")
        kind = row["mode"]
        if proofs[kind].get(key) == entry:
            unchanged[kind] += 1
            continue
        proofs[kind][key] = entry
        added[kind] += 1
    updates = []
    for kind in KINDS:
        payload = payloads[kind]
        direct = [proofs[kind][key] for key in sorted(proofs[kind])]
        next_payload = {"version": 1, "kind": "media-stream-index",
                        "files": payload.get("files", []), "failures": payload.get("failures", [])}
        if direct:
            next_payload["native_direct"] = direct
        if reader_stream_index.RETIRED_INDEX_FIELD in payload:
            next_payload[reader_stream_index.RETIRED_INDEX_FIELD] = payload[reader_stream_index.RETIRED_INDEX_FIELD]
        reader_stream_index.validate_index(next_payload, INDEX_PATHS[kind])
        new_raw = _encode(next_payload)
        if new_raw == raw_indexes[kind]:
            continue
        updates.append({
            "path": INDEX_PATHS[kind], "kind": kind,
            "previous_sha256": _sha(raw_indexes[kind]), "previous_bytes": len(raw_indexes[kind]),
            "new_sha256": _sha(new_raw), "new_bytes": len(new_raw),
            "added": added[kind], "unchanged_proofs": unchanged[kind],
        })
    plan = {
        "version": 1, "kind": PLAN_KIND,
        "seed_id": options["seed_id"], "options": options,
        "report_search_generation": report["search_generation"],
        "baseline": {
            "search_generation": generation,
            "sidecar_sha256": sidecar_sha,
            "media_indexes": {path: _sha(raw_indexes[kind]) for kind, path in INDEX_PATHS.items()},
        },
        "proof_counts": {kind: len(proofs[kind]) for kind in KINDS},
        "proofs": {kind: [proofs[kind][key] for key in sorted(proofs[kind])] for kind in KINDS},
        "added_proofs": added,
        "unchanged_proofs": unchanged,
        "skipped": dict(sorted(skipped.items())),
        "updates": updates,
        "objects_deleted": False,
        "publication_changed": False,
    }
    return plan, gzip.compress(_encode(plan), mtime=0)


def _summary(plan: dict, *, applied: bool, existing: bool = False) -> dict:
    return {
        "version": 1, "kind": RECEIPT_KIND,
        "seed_id": plan["seed_id"], "status": "applied" if applied else "planned",
        "applied": applied, "existing_plan": existing,
        "report_search_generation": plan["report_search_generation"],
        "baseline_search_generation": plan["baseline"]["search_generation"],
        "proof_counts": plan["proof_counts"], "added_proofs": plan["added_proofs"],
        "unchanged_proofs": plan["unchanged_proofs"], "skipped": plan["skipped"],
        "updated_indexes": [update["path"] for update in plan["updates"]],
        "objects_deleted": False, "publication_changed": False,
        "changed": bool(plan["updates"]) and applied and not existing,
    }


def _load_saved_plan(store, options: dict):
    try:
        raw = store.read_bytes(ASSETS, _plan_path(options["seed_id"]))
    except FileNotFoundError:
        return None, None
    try:
        plan = json.loads(gzip.decompress(raw))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("saved native media proof plan is corrupt") from error
    if (not isinstance(plan, dict) or plan.get("version") != 1
            or plan.get("kind") != PLAN_KIND or plan.get("seed_id") != options["seed_id"]
            or plan.get("options") != options):
        raise ValueError("saved native media proof plan identity differs")
    return plan, raw


def _receipt_matches(store, receipt: dict, plan: dict, plan_raw: bytes) -> bool:
    if receipt.get("plan_sha256") != _sha(plan_raw):
        raise ValueError("saved native media proof receipt names a different plan")
    for update in plan["updates"]:
        raw = store.read_bytes(ASSETS, update["path"])
        if _sha(raw) not in {update["previous_sha256"], update["new_sha256"]}:
            return False
        if _sha(raw) != update["new_sha256"]:
            return False
    return True


def run(*, store=None, raw_options: str, apply: bool = False) -> dict:
    options = _validate_options(raw_options)
    store = publication.CentralHubStore() if store is None else store
    if not apply:
        plan, plan_raw = _build_plan(store, options)
        return {**_summary(plan, applied=False), "plan_sha256": _sha(plan_raw)}
    publication.assert_writer(store)
    conflicts = reclaim._active_writer_conflicts()
    if conflicts:
        raise RuntimeError("active Reader writers: " + ", ".join(conflicts))
    plan, plan_raw = _load_saved_plan(store, options)
    if plan is None:
        plan, plan_raw = _build_plan(store, options)
    else:
        # Confirm the frozen baseline sidecar and search pointer are unchanged.
        pointer, catalog = publication.current(store)
        if not pointer or not catalog.get("base_sidecar"):
            raise ValueError("pinned Reader generation disappeared before proof apply")
        base_path = catalog["base_sidecar"]["path"]
        if _sha(store.read_bytes(ASSETS, base_path)) != plan["baseline"]["sidecar_sha256"]:
            raise ValueError("pinned Reader sidecar changed outside the frozen proof plan")
    try:
        receipt_raw = store.read_bytes(ASSETS, _receipt_path(options["seed_id"]))
    except FileNotFoundError:
        receipt_raw = None
    if receipt_raw is not None:
        receipt = json.loads(receipt_raw)
        if not isinstance(receipt, dict) or receipt.get("kind") != RECEIPT_KIND:
            raise ValueError("saved native media proof receipt is corrupt")
        if _receipt_matches(store, receipt, plan, plan_raw):
            return {**_summary(plan, applied=True, existing=True), "existing_receipt": True}
    publication.immutable_put(store, ASSETS, _plan_path(options["seed_id"]), plan_raw)
    for update in plan["updates"]:
        path = update["path"]
        current = store.read_bytes(ASSETS, path)
        digest = _sha(current)
        if digest == update["new_sha256"]:
            continue
        if digest != update["previous_sha256"]:
            raise ValueError(f"native media index changed outside the frozen proof plan: {path}")
        # Rebuild exact bytes from merged proof entries using the same immutable plan fields.
        new_raw = _planned_index_bytes(plan, update, current)
        if _sha(new_raw) != update["new_sha256"]:
            raise ValueError(f"native media proof index reconstruction mismatch: {path}")
        store.put_bytes(ASSETS, path, new_raw)
        if _sha(store.read_bytes(ASSETS, path)) != update["new_sha256"]:
            raise ValueError(f"native media proof index readback mismatch: {path}")
    receipt = {
        "version": 1, "kind": RECEIPT_KIND, "seed_id": options["seed_id"],
        "plan_sha256": _sha(plan_raw), "status": "applied",
        "proof_counts": plan["proof_counts"], "added_proofs": plan["added_proofs"],
        "unchanged_proofs": plan["unchanged_proofs"], "skipped": plan["skipped"],
        "updates": plan["updates"], "objects_deleted": False, "publication_changed": False,
    }
    receipt_path = _receipt_path(options["seed_id"])
    raw_receipt = _encode(receipt)
    publication.immutable_put(store, ASSETS, receipt_path, raw_receipt)
    if store.read_bytes(ASSETS, receipt_path) != raw_receipt:
        raise ValueError("native media proof receipt readback failed")
    return {**_summary(plan, applied=True), "plan_sha256": _sha(plan_raw)}


def _planned_index_bytes(plan, update, current):
    kind = update["kind"]
    try:
        payload = json.loads(current)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(f"native media index is not JSON: {update['path']}") from error
    if (not isinstance(payload, dict) or payload.get("version") != 1
            or payload.get("kind") != "media-stream-index"
            or not isinstance(payload.get("files"), list)
            or not isinstance(payload.get("failures", []), list)):
        raise ValueError(f"native media index structure differs: {update['path']}")
    direct = plan["proofs"][kind]
    if not isinstance(direct, list) or any(
            not reader_assets.valid_native_media_direct_checkpoint(entry) for entry in direct):
        raise ValueError("native media proof plan direct entries are invalid")
    next_payload = {"version": 1, "kind": "media-stream-index",
                    "files": payload.get("files", []), "failures": payload.get("failures", [])}
    if direct:
        next_payload["native_direct"] = direct
    if reader_stream_index.RETIRED_INDEX_FIELD in payload:
        next_payload[reader_stream_index.RETIRED_INDEX_FIELD] = payload[reader_stream_index.RETIRED_INDEX_FIELD]
    reader_stream_index.validate_index(next_payload, update["path"])
    return _encode(next_payload)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--resource-json", default="")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    report = run(raw_options=args.resource_json, apply=args.apply)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
                           encoding="utf-8")
    print(json.dumps({key: report.get(key) for key in (
        "seed_id", "status", "applied", "changed", "proof_counts", "added_proofs",
        "updated_indexes")}, ensure_ascii=False), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
