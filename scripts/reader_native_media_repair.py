#!/usr/bin/env python3
"""Restore derived media routes for audited non-native codecs behind native extensions.

A native extension is only allowed to be direct after codec verification.  Keys
whose extension is browser-native but whose actual codec is not (for example
WMA in an .mp3, ALAC in an .m4a, or non-H.264 video in an .mp4) must keep or
regain a converted route in the media indexes and canonical sidecar.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path

try:
    from . import pilot_media_stream, publish_reader_v3 as publication
    from . import reader_assets, reader_format_backlog as backlog
    from . import reader_native_media_audit as audit
    from . import reader_native_reclaim as reclaim
    from . import reader_stream_index
    from .reader_bucket_store import HubBucketStore
except ImportError:
    import pilot_media_stream
    import publish_reader_v3 as publication
    import reader_assets
    import reader_format_backlog as backlog
    import reader_native_media_audit as audit
    import reader_native_reclaim as reclaim
    import reader_stream_index
    from reader_bucket_store import HubBucketStore


ASSETS = reclaim.ASSETS
SIDECAR = reclaim.SIDECAR
PLAN_PREFIX = "reader-index/gc/native-media-repair/"
SHA = re.compile(r"[0-9a-f]{64}\Z")
REPAIR_ID = re.compile(r"[a-z0-9-]{8,80}\Z")
MEDIA_KINDS = ("audio", "video")
MEDIA_FILES = tuple(
    [f"media/{kind}/index.json" for kind in MEDIA_KINDS]
    + [f"media/{kind}/index-{number:02d}.json" for kind in MEDIA_KINDS for number in range(8)]
)
OPTION_KEYS = {"repair_id", "keys"}
MAX_KEYS = 20
CONVERTED_PROFILES = {
    reader_assets.AUDIO_OPUS_PROFILE: ("audio", "audio.webm"),
    reader_assets.VIDEO_AV1_PROFILE: ("video", "video.mp4"),
}
MEDIA_CONVERTED = re.compile(
    r"media/(audio|video)/([a-z0-9]+)/([0-9a-f]{64})/(audio\.webm|video\.mp4)\Z"
)


def _now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _plan_path(repair_id: str) -> str:
    return f"{PLAN_PREFIX}{repair_id}/plan.json.gz"


def _intent_path(repair_id: str) -> str:
    return f"{PLAN_PREFIX}{repair_id}/intent.json.gz"


def _receipt_path(repair_id: str) -> str:
    return f"{PLAN_PREFIX}{repair_id}/receipt.json"


def _staged_path(repair_id: str, path: str) -> str:
    return f"{PLAN_PREFIX}{repair_id}/next/{path}"


def _shard_for(key: str) -> int:
    return int.from_bytes(hashlib.sha256(key.encode()).digest()[:8], "big") % 8


def _validate_options(raw: str | None) -> dict:
    if raw is None or not str(raw).strip():
        raise ValueError("repair-native-media requires resource_json")
    value = json.loads(raw)
    if not isinstance(value, dict) or set(value) != OPTION_KEYS:
        raise ValueError("repair-native-media requires exact repair_id/keys options")
    repair_id = value.get("repair_id")
    keys = value.get("keys")
    if not isinstance(repair_id, str) or not REPAIR_ID.fullmatch(repair_id):
        raise ValueError("repair_id must be stable lowercase letters, digits and hyphens")
    if (not isinstance(keys, list) or not 1 <= len(keys) <= MAX_KEYS
            or any(not isinstance(key, str) or key.count("\0") != 1
                   or not all(key.split("\0", 1)) for key in keys)
            or keys != sorted(set(keys))):
        raise ValueError("keys must be a sorted unique list of 1-20 exact source keys")
    return {"repair_id": repair_id, "keys": keys}


def _source_records(store):
    pointer_raw = store.read_bytes(backlog.SEARCH_BUCKET, backlog.CURRENT)
    generation = backlog.search_publication_pointer.decode_pointer(pointer_raw)["desired"]
    manifest_raw, corpus, revisions = backlog.capture_generation(store, generation)
    records = backlog.source_records(corpus, revisions)
    return generation, pointer_raw, manifest_raw, records


def _read_media_indexes(store, kinds, baseline=None):
    raws = {}
    payloads = {}
    for kind in kinds:
        paths = [f"media/{kind}/index.json"] + [
            f"media/{kind}/index-{number:02d}.json" for number in range(8)
        ]
        for path in paths:
            raw = store.read_bytes(ASSETS, path)
            if baseline is not None and _sha(raw) != baseline[path]:
                raise ValueError(f"media index differs from the repair baseline: {path}")
            raws[path] = raw
            payloads[path] = reclaim._load_index(raw, path, "media-stream-index")
    return raws, payloads


def _build_plan(store, options: dict) -> tuple[dict, bytes]:
    search_generation, pointer_raw, manifest_raw, records = _source_records(store)
    raw_sidecar = store.read_bytes(ASSETS, SIDECAR)
    sidecar = reclaim._load_sidecar(raw_sidecar)
    pointer, catalog = publication.current(store)
    if not pointer or not catalog.get("base_sidecar"):
        raise ValueError("native media repair requires a current pinned Reader generation")
    base = catalog["base_sidecar"]
    if (base.get("sha256") != _sha(raw_sidecar)
            or base.get("path") != f"reader-index/snapshots/{_sha(raw_sidecar)}/reader_assets.json.gz"):
        raise ValueError("current v3 generation does not pin the audited sidecar")
    if catalog.get("derived_pdf_redirects"):
        raise ValueError("native media repair does not support active derived PDF redirects")

    targets = []
    supported = []
    supported_evidence = []
    kinds = set()
    for key in options["keys"]:
        record = records.get(key)
        if record is None:
            raise ValueError(f"repair key is not in the published search corpus: {key}")
        extension = str(record.get("extension") or "").lower().lstrip(".")
        if extension not in audit.NATIVE_EXTENSIONS:
            raise ValueError(f"repair key is not a browser-native media extension: {key}")
        mode = audit._mode_for(extension)
        if key in sidecar["f"]:
            raise ValueError(f"repair key already has a derived sidecar route: {key}")
        url = reader_assets.source_url(record["repo"], record["revision"], record["path"])
        verdict = audit.probe_remote(url, extension, mode, timeout=60)
        if verdict.get("supported"):
            # A remote ffprobe can stop after partial range reads. Confirm a
            # supported verdict independently before keeping a direct route.
            confirmed = audit.probe_remote(url, extension, mode, timeout=60)
            if confirmed.get("supported"):
                supported.append(key)
                supported_evidence.append({
                    "key": key, "reason": confirmed.get("reason", ""),
                    "format_names": confirmed.get("format_names", []),
                    "streams": confirmed.get("streams", []),
                })
                continue
            verdict = confirmed
        if str(verdict.get("reason", "")).startswith(
                ("ffprobe timeout", "ffprobe unavailable", "ffprobe failed")):
            raise ValueError(f"codec probe failed for {key}: {verdict.get('reason')}")
        targets.append({
            "key": key, "repo": record["repo"], "path": record["path"],
            "extension": extension, "mode": mode,
            "source_revision": record["revision"], "source_bytes": record["bytes"],
            "probe_reason": verdict.get("reason", ""),
            "probe_streams": verdict.get("streams", []),
        })
        kinds.add(mode)

    media_indexes = {}
    if kinds:
        raws, payloads = _read_media_indexes(store, sorted(kinds))
        for path, raw in raws.items():
            media_indexes[path] = _sha(raw)
        for target in targets:
            key = target["key"]
            for path, payload in payloads.items():
                if any(row.get("key") == key for row in payload.get("files", [])):
                    raise ValueError(f"repair key already has a media index entry: {key}")

    plan = {
        "version": 1, "kind": "reader-native-media-route-repair-plan",
        "repair_id": options["repair_id"], "created_at": _now(),
        "options": options,
        "baseline": {
            "v3_generation": pointer["generation"],
            "v3_base_sidecar": base,
            "sidecar_sha256": _sha(raw_sidecar),
            "media_indexes": media_indexes,
            "search_generation": search_generation,
        },
        "targets": targets,
        "supported_direct": supported,
        "supported_evidence": supported_evidence,
        "objects_deleted": False,
    }
    return plan, gzip.compress(publication.encode(plan), mtime=0)


def _summary(plan: dict, *, applied: bool, entries=None, skipped=None,
             generation=None, sidecar_sha256=None, media_indexes=None) -> dict:
    base = plan["baseline"]
    return {
        "version": 1, "kind": "reader-native-media-route-repair",
        "repair_id": plan["repair_id"],
        "status": "applied" if applied else "planned",
        "applied": applied,
        "changed": bool(entries) if entries is not None else False,
        "target_count": len(plan["targets"]),
        "target_keys": [target["key"] for target in plan["targets"]],
        "targets": plan["targets"],
        "supported_direct": list(plan.get("supported_direct", [])),
        "supported_evidence": list(plan.get("supported_evidence", [])),
        "converted_keys": [entry["key"] for entry in (entries or [])],
        "skipped_supported": list(skipped or []),
        "previous_generation": base["v3_generation"],
        "generation": generation if applied else None,
        "sidecar_previous_sha256": base["sidecar_sha256"],
        "sidecar_new_sha256": sidecar_sha256,
        "media_indexes": media_indexes or {},
        "objects_deleted": False,
        "remote_writes": 1 if applied else 0,
    }


def _load_saved_plan(store, options):
    try:
        raw = store.read_bytes(ASSETS, _plan_path(options["repair_id"]))
    except FileNotFoundError:
        return None, None
    try:
        plan = json.loads(gzip.decompress(raw))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("saved native media repair plan is corrupt") from error
    if (plan.get("version") != 1 or plan.get("kind") != "reader-native-media-route-repair-plan"
            or plan.get("repair_id") != options["repair_id"] or plan.get("options") != options):
        raise ValueError("saved native media repair plan identity or options mismatch")
    return plan, raw


def _validate_converted_entry(entry: dict, target: dict, uploads: dict) -> None:
    if not isinstance(entry, dict) or entry.get("key") != target["key"]:
        raise ValueError("converted entry key differs from repair target")
    if (entry.get("repo") != target["repo"] or entry.get("path") != target["path"]
            or entry.get("extension") != target["extension"]
            or entry.get("source_revision") != target["source_revision"]
            or entry.get("bucket") != ASSETS):
        raise ValueError("converted entry source identity differs from repair target")
    profile = entry.get("profile")
    expected = CONVERTED_PROFILES.get(profile)
    if expected is None:
        raise ValueError("repair conversion did not produce a converted media profile")
    kind, filename = expected
    if (kind != target["mode"] or entry.get("mode") != kind):
        raise ValueError("converted entry profile/mode differs from repair target")
    if (not SHA.fullmatch(str(entry.get("sha256", "")))
            or not SHA.fullmatch(str(entry.get("source_sha256", "")))
            or type(entry.get("bytes")) is not int or entry["bytes"] <= 0
            or type(entry.get("source_bytes")) is not int or entry["source_bytes"] <= 0):
        raise ValueError("converted entry lacks valid hashes or sizes")
    if entry.get("source_bytes") != target["source_bytes"]:
        raise ValueError("converted entry source size differs from repair target")
    object_path = entry.get("object")
    match = MEDIA_CONVERTED.fullmatch(object_path) if isinstance(object_path, str) else None
    if (not match or match.group(1) != kind or match.group(2) != target["extension"]
            or match.group(3) != entry["sha256"] or match.group(4) != filename):
        raise ValueError("converted entry has unexpected object path")
    if set(uploads or {}) != {object_path}:
        raise ValueError("converted upload does not match the entry object path")


def _load_saved_intent(store, plan, plan_raw):
    try:
        raw = store.read_bytes(ASSETS, _intent_path(plan["repair_id"]))
    except FileNotFoundError:
        return None
    try:
        intent = json.loads(gzip.decompress(raw))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("saved native media repair intent is corrupt") from error
    if (intent.get("version") != 1 or intent.get("kind") != "reader-native-media-repair-intent"
            or intent.get("repair_id") != plan["repair_id"]
            or intent.get("plan_sha256") != _sha(plan_raw)
            or intent.get("entries") is None or intent.get("skipped_supported") is None):
        raise ValueError("saved native media repair intent identity mismatch")
    return intent


def _convert_targets(store, plan: dict, plan_raw: bytes) -> dict:
    existing = _load_saved_intent(store, plan, plan_raw)
    if existing is not None:
        return existing
    token = os.environ.get("HF_TOKEN")
    entries, skipped = [], []
    for target in plan["targets"]:
        item = {
            "repo": target["repo"], "path": target["path"],
            "extension": target["extension"], "revision": target["source_revision"],
            "source_bytes": target["source_bytes"],
        }
        with tempfile.TemporaryDirectory(prefix="reader-native-media-repair-") as directory:
            work = Path(directory)
            entry, uploads = pilot_media_stream.build_one(item, work, ASSETS)
            if entry.get("profile") == reader_assets.NATIVE_MEDIA_PROFILE:
                if (entry.get("sha256") != entry.get("source_sha256")
                        or entry.get("bytes") != entry.get("source_bytes")):
                    raise ValueError("native profile output is not a byte-identical copy")
                skipped.append(target["key"])
                continue
            _validate_converted_entry(entry, target, uploads)
            reader_stream_index._upload_content(ASSETS, uploads, token)
            entries.append(entry)
    intent = {
        "version": 1, "kind": "reader-native-media-repair-intent",
        "repair_id": plan["repair_id"], "plan_sha256": _sha(plan_raw),
        "entries": entries, "skipped_supported": skipped,
    }
    raw = gzip.compress(publication.encode(intent), mtime=0)
    publication.immutable_put(store, ASSETS, _intent_path(plan["repair_id"]), raw)
    return intent


def _next_media_indexes(store, plan: dict, entries: list[dict]) -> list[dict]:
    kinds = sorted({entry["mode"] for entry in entries})
    raws, payloads = _read_media_indexes(store, kinds, plan["baseline"]["media_indexes"])
    entries_by_kind = {kind: [entry for entry in entries if entry["mode"] == kind] for kind in kinds}
    next_files = []
    for kind in kinds:
        relevant = entries_by_kind[kind]
        keys = {entry["key"] for entry in relevant}
        for path, payload in payloads.items():
            if not path.startswith(f"media/{kind}/"):
                continue
            if any(row.get("key") in keys for row in payload.get("files", [])):
                raise ValueError(f"repair entry already exists in media index: {path}")
        canonical = f"media/{kind}/index.json"
        for path, raw in raws.items():
            if not path.startswith(f"media/{kind}/"):
                continue
            payload = payloads[path]
            added = relevant if path == canonical else [
                entry for entry in relevant if _shard_for(entry["key"]) == int(path[-7:-5])
            ]
            files = list(payload.get("files", []))
            failures = [row for row in payload.get("failures", []) if row.get("key") not in keys]
            if not added and len(failures) == len(payload.get("failures", [])):
                new_raw = raw
            else:
                files.extend(added)
                files.sort(key=lambda row: row["key"])
                failures.sort(key=lambda row: row["key"])
                payload["files"] = files
                payload["failures"] = failures
                new_raw = reclaim._encode_index(payload)
            next_files.append({
                "path": path, "old_sha256": _sha(raw), "new_sha256": _sha(new_raw),
                "staged_path": _staged_path(plan["repair_id"], path), "raw": new_raw,
            })
    return next_files


def _next_sidecar(store, plan: dict, entries: list[dict]) -> dict:
    raw = store.read_bytes(ASSETS, SIDECAR)
    if _sha(raw) != plan["baseline"]["sidecar_sha256"]:
        raise ValueError("canonical sidecar differs from the repair baseline")
    sidecar = reclaim._load_sidecar(raw)
    for entry in entries:
        key = entry["key"]
        if key in sidecar["f"]:
            raise ValueError(f"repair key already has a sidecar route: {key}")
        sidecar["f"][key] = {
            "s": 2, "m": "a" if entry["mode"] == "audio" else "v",
            "p": entry["object"], "b": ASSETS,
        }
    new_raw = reclaim._encode_sidecar(sidecar)
    return {
        "path": SIDECAR, "old_sha256": _sha(raw), "new_sha256": _sha(new_raw),
        "staged_path": _staged_path(plan["repair_id"], SIDECAR), "raw": new_raw,
        "payload": sidecar,
    }


def _apply_controls(store, plan: dict, plan_raw: bytes, intent: dict) -> dict:
    entries = intent["entries"]
    if not entries:
        pointer, _catalog = publication.current(store)
        return {
            "generation": plan["baseline"]["v3_generation"],
            "sidecar_new_sha256": plan["baseline"]["sidecar_sha256"],
            "media_indexes": dict(plan["baseline"]["media_indexes"]),
            "pointer": pointer,
        }
    next_files = _next_media_indexes(store, plan, entries)
    next_sidecar = _next_sidecar(store, plan, entries)
    for item in next_files + [next_sidecar]:
        publication.immutable_put(store, ASSETS, item["staged_path"], item["raw"])
    for item in next_files:
        raw = store.read_bytes(ASSETS, item["path"])
        digest = _sha(raw)
        if digest == item["old_sha256"]:
            reclaim._write_exact(store, ASSETS, item["path"], item["raw"])
        elif digest == item["new_sha256"]:
            if raw != item["raw"]:
                raise ValueError(f"media index new bytes mismatch: {item['path']}")
        else:
            raise ValueError(f"media index changed outside the repair plan: {item['path']}")
    raw = store.read_bytes(ASSETS, SIDECAR)
    digest = _sha(raw)
    if digest == next_sidecar["old_sha256"]:
        reclaim._write_exact(store, ASSETS, SIDECAR, next_sidecar["raw"])
    elif digest == next_sidecar["new_sha256"]:
        if raw != next_sidecar["raw"]:
            raise ValueError("canonical sidecar new bytes mismatch")
    else:
        raise ValueError("canonical sidecar changed outside the repair plan")

    previous_catalog = reclaim._load_legacy_catalog(store)
    _catalog, legacy_generation = reclaim._publish_base_catalog(
        store, next_sidecar["payload"], previous_catalog)
    pointer, catalog = publication.current(store)
    if (catalog.get("base_sidecar") or {}).get("sha256") != next_sidecar["new_sha256"]:
        if pointer["generation"] != plan["baseline"]["v3_generation"]:
            raise ValueError("v3 generation changed outside the repair plan")
        publication.unify(store, apply=True)
        pointer, catalog = publication.current(store)
    if (catalog.get("base_sidecar") or {}).get("sha256") != next_sidecar["new_sha256"]:
        raise ValueError("v3 generation no longer pins the repaired sidecar")
    projected = publication.pinned_base(store, catalog, {}).get("f", {})
    for entry in entries:
        route = projected.get(entry["key"])
        if not route or route.get("p") != entry["object"]:
            raise ValueError(f"repaired route missing from projected sidecar: {entry['key']}")
    return {
        "generation": pointer["generation"],
        "legacy_generation": legacy_generation,
        "sidecar_new_sha256": next_sidecar["new_sha256"],
        "media_indexes": {item["path"]: item["new_sha256"] for item in next_files},
    }


def _save_receipt(store, plan: dict, plan_raw: bytes, intent: dict, result: dict) -> dict:
    receipt = {
        "version": 1, "kind": "reader-native-media-route-repair-receipt",
        "repair_id": plan["repair_id"], "status": "applied",
        "created_at": _now(), "plan_path": _plan_path(plan["repair_id"]),
        "plan_sha256": _sha(plan_raw),
        "previous_generation": plan["baseline"]["v3_generation"],
        "generation": result["generation"],
        "legacy_generation": result.get("legacy_generation"),
        "sidecar_previous_sha256": plan["baseline"]["sidecar_sha256"],
        "sidecar_new_sha256": result["sidecar_new_sha256"],
        "media_indexes": result["media_indexes"],
        "entries": intent["entries"],
        "skipped_supported": intent["skipped_supported"],
        "objects_deleted": False, "applied": True,
    }
    raw = publication.encode(receipt)
    reclaim._write_exact(store, ASSETS, _receipt_path(plan["repair_id"]), raw)
    return receipt


def _receipt_matches(store, receipt: dict, plan: dict, plan_raw: bytes) -> bool:
    if receipt.get("plan_sha256") != _sha(plan_raw):
        raise ValueError("saved native media repair receipt names a different plan")
    pointer, catalog = publication.current(store)
    if pointer is None or pointer["generation"] != receipt["generation"]:
        return False
    if (catalog.get("base_sidecar") or {}).get("sha256") != receipt["sidecar_new_sha256"]:
        return False
    if _sha(store.read_bytes(ASSETS, SIDECAR)) != receipt["sidecar_new_sha256"]:
        return False
    for path, digest in receipt.get("media_indexes", {}).items():
        if _sha(store.read_bytes(ASSETS, path)) != digest:
            return False
    return True


def run(*, store=None, raw_options: str, apply: bool = False) -> dict:
    options = _validate_options(raw_options)
    store = publication.CentralHubStore() if store is None else store
    if apply:
        publication.assert_writer(store)
        conflicts = reclaim._active_writer_conflicts()
        if conflicts:
            raise RuntimeError("active Reader writers: " + ", ".join(conflicts))
    plan, plan_raw = _load_saved_plan(store, options)
    if plan is None:
        plan, plan_raw = _build_plan(store, options)
    if not apply:
        return _summary(plan, applied=False)
    receipt_raw = None
    try:
        receipt_raw = store.read_bytes(ASSETS, _receipt_path(options["repair_id"]))
    except FileNotFoundError:
        pass
    if receipt_raw is not None:
        receipt = json.loads(receipt_raw)
        if _receipt_matches(store, receipt, plan, plan_raw):
            return {**_summary(plan, applied=True, entries=receipt.get("entries"),
                               skipped=receipt.get("skipped_supported"),
                               generation=receipt["generation"],
                               sidecar_sha256=receipt["sidecar_new_sha256"],
                               media_indexes=receipt.get("media_indexes")),
                    "existing_receipt": True}
    publication.immutable_put(store, ASSETS, _plan_path(plan["repair_id"]), plan_raw)
    if not plan["targets"]:
        return _summary(plan, applied=True, entries=[])
    intent = _convert_targets(store, plan, plan_raw)
    result = _apply_controls(store, plan, plan_raw, intent)
    receipt = _save_receipt(store, plan, plan_raw, intent, result)
    return {**_summary(plan, applied=True, entries=intent["entries"],
                       skipped=intent["skipped_supported"],
                       generation=receipt["generation"],
                       sidecar_sha256=receipt["sidecar_new_sha256"],
                       media_indexes=receipt.get("media_indexes"))}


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
        "repair_id", "status", "applied", "changed", "target_count", "converted_keys",
        "previous_generation", "generation", "sidecar_new_sha256")}, ensure_ascii=False), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
