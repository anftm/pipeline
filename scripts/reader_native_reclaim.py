#!/usr/bin/env python3
"""Retire browser-native text/media conversion routes and keep direct sources.

The operation removes only selected native text and native media routes from
their canonical/shard indexes and the canonical sidecar, advances the base and
v3 catalogs, and records bounded retirement hints.  It never deletes content
objects: ordinary Reader GC may collect them only after both consumers
acknowledge the new projection and the live reference graph proves the old
roots unreferenced.
"""
from __future__ import annotations

import copy
import gzip
import hashlib
import json
import os
import re
from datetime import datetime, timezone

try:
    from . import publish_reader_v3 as publication, reader_bucket, reader_gc_retirement as retirement
    from . import reader_assets, reader_lifecycle as lifecycle, shared
    from .pilot_text_stream import valid_utf8_checkpoint
except ImportError:
    import publish_reader_v3 as publication
    import reader_bucket
    import reader_gc_retirement as retirement
    import reader_assets
    import reader_lifecycle as lifecycle
    import shared
    from pilot_text_stream import valid_utf8_checkpoint

ASSETS = shared.READER_ASSETS_BUCKET
SIDECAR = "reader-index/reader_assets.json.gz"
CATALOG = "reader-index/reader_catalog.json"
TEXT_INDEX = "documents/text/index.json"
MEDIA_KINDS = ("audio", "video")
MEDIA_FILES = tuple(
    [f"media/{kind}/index.json" for kind in MEDIA_KINDS]
    + [f"media/{kind}/index-{number:02d}.json" for kind in MEDIA_KINDS for number in range(8)]
)
PLAN_PREFIX = "reader-index/gc/native-assets-reclaim/"
FAMILIES = ("media", "text")
MEDIA_MODE = {"audio": "a", "video": "v"}
SHA = re.compile(r"[0-9a-f]{64}\Z")
RECLAIM_ID = re.compile(r"[a-z0-9-]{8,80}\Z")
NATIVE_MEDIA_EXTENSIONS = set(reader_assets.NATIVE_MEDIA_EXTENSIONS)
TEXT_PROFILES = {
    "md": "strict-utf8-bom-v1-markdown-images-v1",
    "markdown": "strict-utf8-bom-v1-markdown-images-v1",
    "txt": "strict-utf8-bom-v1",
    "vcf": "strict-utf8-bom-v1",
    "ini": "strict-utf8-bom-v1",
}
TEXT_MODES = {"txt": "t", "md": "k", "markdown": "k", "vcf": "t", "ini": "t"}
TEXT_MANIFEST = re.compile(
    r"documents/text/(txt|md|markdown|vcf|ini)/([0-9a-f]{64})/[^/]+\.json\Z"
)
TEXT_OBJECT = re.compile(
    r"documents/text/(txt|md|markdown|vcf|ini)/([0-9a-f]{64})/document\.[a-z0-9]+\Z"
)
MEDIA_OBJECT = re.compile(
    r"media/(audio|video)/([a-z0-9]+)/([0-9a-f]{64})/(?:audio|video)\.[a-z0-9]+\Z"
)
BASE_OPTION_KEYS = {"reclaim_id", "families", "expected_sidecar_sha256"}
TEXT_OPTION_KEYS = {
    "expected_text_index_sha256", "expected_text_selected_count",
    "expected_text_selected_keys_sha256",
}
MEDIA_OPTION_KEYS = {
    "expected_media_indexes", "expected_audio_selected_count",
    "expected_audio_selected_keys_sha256", "expected_video_selected_count",
    "expected_video_selected_keys_sha256",
}


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _digest(payload: dict) -> bytes:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def _encode_index(payload: dict) -> bytes:
    return (json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()


def _encode_sidecar(payload: dict) -> bytes:
    return gzip.compress(_digest(payload), compresslevel=9, mtime=0)


def _canonical_digest(payload: dict) -> str:
    return _sha(_digest(payload))


def _now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _keys_digest(keys: list[str]) -> str:
    return _sha("\n".join(keys).encode())


def _route_for_text(row: dict) -> dict:
    return {"s": 2, "m": TEXT_MODES[row["extension"]], "p": row["object"], "b": ASSETS}


def _route_for_media(row: dict, kind: str) -> dict:
    return {"s": 2, "m": MEDIA_MODE[kind], "p": row["object"], "b": ASSETS}


def _load_index(raw: bytes, path: str, kind: str) -> dict:
    try:
        payload = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(f"invalid native reclaim index JSON: {path}") from error
    if (not isinstance(payload, dict) or payload.get("version") != 1
            or payload.get("kind") != kind or not isinstance(payload.get("files"), list)
            or not isinstance(payload.get("failures", []), list)
            or not all(isinstance(item, dict) and isinstance(item.get("key"), str) and item["key"]
                       for item in payload.get("files", []) + payload.get("failures", []))):
        raise ValueError(f"invalid native reclaim index structure: {path}")
    keys = [item["key"] for item in payload["files"]]
    if len(set(keys)) != len(keys):
        raise ValueError(f"duplicate keys in native reclaim index: {path}")
    if kind == "text-stream-index":
        direct = payload.get("native_direct", [])
        if not isinstance(direct, list) or any(not reader_assets.valid_native_direct_checkpoint(entry)
                                               for entry in direct):
            raise ValueError("invalid existing native direct text checkpoint")
        if len({entry["key"] for entry in direct}) != len(direct):
            raise ValueError("duplicate existing native direct text checkpoint")
        verified = payload.get("verified_utf8", [])
        if not isinstance(verified, list):
            raise ValueError("invalid text verified_utf8 checkpoint")
    return payload


def _load_sidecar(raw: bytes) -> dict:
    try:
        payload = json.loads(gzip.decompress(raw))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("invalid canonical sidecar") from error
    if payload.get("v") != 1 or not isinstance(payload.get("f"), dict):
        raise ValueError("invalid canonical sidecar")
    return payload


def _validate_options(options: dict) -> dict:
    if not isinstance(options, dict):
        raise ValueError("reclaim-native-assets requires exact frozen selection options")
    families = options.get("families")
    if (not isinstance(families, list) or not families
            or any(family not in FAMILIES for family in families)
            or families != sorted(set(families))):
        raise ValueError("families must be a sorted non-empty subset of media/text")
    expected = set(BASE_OPTION_KEYS)
    if "text" in families:
        expected |= TEXT_OPTION_KEYS
    if "media" in families:
        expected |= MEDIA_OPTION_KEYS
    if set(options) != expected:
        raise ValueError("reclaim-native-assets requires exact frozen selection options")
    if not isinstance(options.get("reclaim_id"), str) or not RECLAIM_ID.fullmatch(options["reclaim_id"]):
        raise ValueError("reclaim_id must be stable lowercase letters, digits and hyphens")
    if not SHA.fullmatch(str(options.get("expected_sidecar_sha256", ""))):
        raise ValueError("invalid expected_sidecar_sha256")
    for key in ("expected_text_index_sha256", "expected_text_selected_keys_sha256",
                "expected_audio_selected_keys_sha256", "expected_video_selected_keys_sha256"):
        if key in expected and not SHA.fullmatch(str(options.get(key, ""))):
            raise ValueError(f"invalid {key}")
    for key in ("expected_text_selected_count", "expected_audio_selected_count",
                "expected_video_selected_count"):
        if key in expected and (type(options.get(key)) is not int or options[key] < 1):
            raise ValueError(f"invalid {key}")
    if "media" in families:
        indexes = options.get("expected_media_indexes")
        if not isinstance(indexes, dict) or set(indexes) != set(MEDIA_FILES) or any(
                not isinstance(path, str) or not SHA.fullmatch(str(value))
                for path, value in indexes.items()):
            raise ValueError("expected_media_indexes must bind every current media index")
    return options


def _plan_path(reclaim_id: str) -> str:
    return f"{PLAN_PREFIX}{reclaim_id}/plan.json.gz"


def _receipt_path(reclaim_id: str) -> str:
    return f"{PLAN_PREFIX}{reclaim_id}/receipt.json"


def _read_receipt(store, reclaim_id: str) -> dict | None:
    path = _receipt_path(reclaim_id)
    try:
        raw = store.read_bytes(ASSETS, path)
    except FileNotFoundError:
        return None
    try:
        receipt = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("saved native reclaim receipt is corrupt") from error
    if (not isinstance(receipt, dict)
            or receipt.get("kind") != "reader-native-assets-reclaim-receipt"
            or receipt.get("reclaim_id") != reclaim_id):
        raise ValueError("saved native reclaim receipt identity mismatch")
    return receipt


def _validate_text_row(row: dict) -> dict:
    if not isinstance(row, dict) or not isinstance(row.get("key"), str) or not row["key"]:
        raise ValueError("invalid selected text row")
    extension = str(row.get("extension") or "").lower()
    if extension not in TEXT_PROFILES or row.get("mode") != "document-stream" \
            or row.get("bucket") != ASSETS:
        raise ValueError("selected text row is outside the native text scope")
    if row.get("key") != f"{row.get('repo')}\0{row.get('path')}":
        raise ValueError("selected text row key differs from its source identity")
    if not isinstance(row.get("object"), str) or not isinstance(row.get("manifest"), str):
        raise ValueError("selected text row lacks object or manifest path")
    if (not SHA.fullmatch(str(row.get("sha256", "")))
            or not SHA.fullmatch(str(row.get("source_sha256", "")))
            or not re.fullmatch(r"[0-9a-f]{40}", str(row.get("source_revision", "")))):
        raise ValueError("selected text row lacks source identity")
    if type(row.get("bytes")) is not int or row["bytes"] < 0:
        raise ValueError("selected text row lacks output size")
    object_match = TEXT_OBJECT.fullmatch(row["object"])
    manifest_match = TEXT_MANIFEST.fullmatch(row["manifest"])
    if (not object_match or not manifest_match
            or object_match.group(1) != extension or manifest_match.group(1) != extension
            or object_match.group(2) != row["sha256"] or manifest_match.group(2) != row["sha256"]):
        raise ValueError("selected text row has unexpected object or manifest path")
    return row


def _validate_media_row(row: dict, kind: str) -> dict:
    if not isinstance(row, dict) or not isinstance(row.get("key"), str) or not row["key"]:
        raise ValueError("invalid selected media row")
    extension = str(row.get("extension") or "").lower()
    if extension not in NATIVE_MEDIA_EXTENSIONS:
        raise ValueError("selected media row is not a native browser media extension")
    expected_kind = "audio" if extension in {"mp3", "wav", "m4a", "flac", "mpga"} else "video"
    if kind != expected_kind or row.get("mode") != kind or row.get("bucket") != ASSETS:
        raise ValueError("selected media row is outside the native media scope")
    if row.get("key") != f"{row.get('repo')}\0{row.get('path')}":
        raise ValueError("selected media row key differs from its source identity")
    path = row.get("path")
    if not isinstance(path, str) or not path.lower().endswith("." + extension):
        raise ValueError("selected media row extension differs from its source path")
    if (not SHA.fullmatch(str(row.get("sha256", "")))
            or not SHA.fullmatch(str(row.get("source_sha256", "")))
            or not re.fullmatch(r"[0-9a-f]{40}", str(row.get("source_revision", "")))):
        raise ValueError("selected media row lacks source identity")
    if type(row.get("bytes")) is not int or row["bytes"] <= 0:
        raise ValueError("selected media row lacks output size")
    if type(row.get("source_bytes")) is not int or row["source_bytes"] <= 0:
        raise ValueError("selected media row lacks source size")
    # Only an unchanged byte copy proven browser-native by the converter is a
    # direct candidate. A native extension with a converted profile (for
    # example ALAC m4a or non-H.264 mp4) must keep its derived route.
    if row.get("profile") != reader_assets.NATIVE_MEDIA_PROFILE:
        raise ValueError("selected media row is not a native media copy")
    if row["sha256"] != row["source_sha256"] or row["bytes"] != row["source_bytes"]:
        raise ValueError("selected media row differs from its source bytes")
    object_path = row.get("object")
    expected_name = ("audio." if kind == "audio" else "video.") + extension
    match = MEDIA_OBJECT.fullmatch(object_path) if isinstance(object_path, str) else None
    if (not match or match.group(1) != kind or match.group(2) != extension
            or match.group(3) != row["source_sha256"]
            or str(object_path).rsplit("/", 1)[-1] != expected_name):
        raise ValueError("selected media row has unexpected object path")
    return row


def _native_media_copy(row: dict, kind: str) -> bool:
    if not isinstance(row, dict):
        return False
    extension = str(row.get("extension") or "").lower()
    if extension not in NATIVE_MEDIA_EXTENSIONS:
        return False
    if row.get("profile") != reader_assets.NATIVE_MEDIA_PROFILE:
        return False
    name = ("audio." if kind == "audio" else "video.") + extension
    return (row.get("sha256") == row.get("source_sha256")
            and row.get("bytes") == row.get("source_bytes")
            and isinstance(row.get("object"), str)
            and row["object"].rsplit("/", 1)[-1] == name)


def _verify_utf8_object(store, row: dict) -> str:
    raw = store.read_bytes(ASSETS, row["object"])
    if (len(raw) != row["bytes"] or _sha(raw) != row["sha256"]
            or _sha(raw) != row["source_sha256"]):
        raise ValueError("raw text object differs from its recorded source identity")
    try:
        raw.decode("utf-8", errors="strict")
    except UnicodeDecodeError as error:
        raise ValueError("raw text object is not strict UTF-8") from error
    return "utf-8-sig" if raw.startswith(b"\xef\xbb\xbf") else "utf-8"


def _profile_direct_entry(row: dict) -> dict:
    extension = row["extension"]
    entry = {
        "key": row["key"], "extension": extension,
        "source_revision": row["source_revision"],
        "source_sha256": row["source_sha256"],
        "source_encoding": row["source_encoding"],
        "profile": TEXT_PROFILES[extension],
        "proof": "strict-utf8-profile-v1",
    }
    if "source_bytes" in row:
        source_bytes = row["source_bytes"]
        if type(source_bytes) is not int or not 0 <= source_bytes <= 512 * 1024 * 1024:
            raise ValueError("selected profile text row has invalid source_bytes")
        entry["source_bytes"] = source_bytes
    if not reader_assets.valid_native_direct_checkpoint(entry):
        raise ValueError("selected profile text row produced an invalid direct checkpoint")
    return entry


def _select_text_rows(store, payload: dict) -> tuple[dict, list[dict], dict]:
    rows = {}
    for row in payload["files"]:
        if row["key"] in rows:
            raise ValueError("text index has duplicate keys")
        rows[row["key"]] = row
    ledger = {}
    for entry in payload.get("verified_utf8", []):
        if not valid_utf8_checkpoint(entry):
            raise ValueError("text index has an invalid verified_utf8 checkpoint")
        if entry["key"] in ledger:
            raise ValueError("text index has a duplicate verified_utf8 checkpoint")
        ledger[entry["key"]] = entry
    selected, entries = {}, []
    proofs = {}
    for key, row in rows.items():
        extension = str(row.get("extension") or "").lower()
        profile = row.get("profile")
        entry = None
        if profile is None:
            if extension == "txt" and key in ledger:
                witness = ledger[key]
                if (witness.get("source_encoding") in {"utf-8", "utf-8-sig"}
                        and witness.get("source_sha256") == row.get("source_sha256")):
                    entry = {
                        "key": key, "extension": extension,
                        "source_revision": row.get("source_revision"),
                        "source_sha256": row.get("source_sha256"),
                        "source_bytes": witness["source_bytes"],
                        "source_encoding": witness["source_encoding"],
                        "profile": TEXT_PROFILES[extension],
                        "proof": "strict-utf8-ledger-v1",
                    }
                    if not reader_assets.valid_native_direct_checkpoint(entry):
                        raise ValueError("ledger text row produced an invalid direct checkpoint")
            elif extension in {"md", "markdown", "vcf", "ini"} and row.get("sha256") == row.get("source_sha256"):
                pass
            else:
                continue
            if entry is None:
                _validate_text_row(row)
                if row.get("sha256") != row.get("source_sha256"):
                    continue
                encoding = _verify_utf8_object(store, row)
                entry = {
                    "key": key, "extension": extension,
                    "source_revision": row["source_revision"],
                    "source_sha256": row["source_sha256"],
                    "source_bytes": row["bytes"],
                    "source_encoding": encoding,
                    "profile": TEXT_PROFILES[extension],
                    "proof": "strict-utf8-object-v1",
                }
                if not reader_assets.valid_native_direct_checkpoint(entry):
                    raise ValueError("object text row produced an invalid direct checkpoint")
        else:
            expected_profile = TEXT_PROFILES.get(extension)
            if (expected_profile is None or profile != expected_profile
                    or row.get("source_encoding") not in {"utf-8", "utf-8-sig"}
                    or {"reviewed_source_repair", "removed_prefix_byte", "preserved_controls"}.intersection(row)
                    or row.get("embedded_images")):
                continue
            _validate_text_row(row)
            entry = _profile_direct_entry(row)
        if entry is not None:
            _validate_text_row(row)
            selected[key] = row
            entries.append(entry)
            proofs[entry["proof"]] = proofs.get(entry["proof"], 0) + 1
    entries.sort(key=lambda item: item["key"])
    return selected, entries, proofs


def _select_media_rows(payloads: dict, paths: list[str]) -> tuple[dict, dict, dict]:
    selected: dict[str, dict] = {"audio": {}, "video": {}}
    selected_by_key: dict[str, dict] = {}
    kept_by_key: dict[str, dict] = {}
    seen: dict[str, dict] = {}
    for path in paths:
        kind = path.split("/")[1]
        payload = payloads[path]
        for row in payload["files"]:
            extension = str(row.get("extension") or "").lower()
            if extension not in NATIVE_MEDIA_EXTENSIONS:
                continue
            key = row.get("key") if isinstance(row, dict) else None
            if not isinstance(key, str) or not key:
                raise ValueError("invalid native media row key")
            if key in seen and seen[key] != row:
                raise ValueError(f"native media row differs between index files: {key}")
            seen[key] = row
            if not _native_media_copy(row, kind):
                # Preserve codec-converted rows even when the source extension
                # is in the browser-native family.
                kept_by_key[key] = row
                continue
            _validate_media_row(row, kind)
            selected_by_key[key] = row
            selected[kind][key] = row
    return selected, selected_by_key, kept_by_key


def _transform_text_index(raw: bytes, keys: set[str], entries: list[dict]) -> bytes:
    payload = _load_index(raw, TEXT_INDEX, "text-stream-index")
    rows = payload["files"]
    kept = [row for row in rows if row["key"] not in keys]
    if len(rows) - len(kept) != len(keys):
        raise ValueError("text index changed outside the frozen native selection")
    verified = [entry for entry in payload.get("verified_utf8", [])
                if not (isinstance(entry, dict) and entry.get("key") in keys)]
    direct = {}
    for entry in payload.get("native_direct", []):
        if not reader_assets.valid_native_direct_checkpoint(entry):
            raise ValueError("invalid existing native direct text checkpoint")
        direct[entry["key"]] = entry
    entry_keys = set()
    for entry in entries:
        if not reader_assets.valid_native_direct_checkpoint(entry):
            raise ValueError("invalid native direct text entry")
        if entry["key"] in entry_keys:
            raise ValueError("duplicate native direct text entry")
        entry_keys.add(entry["key"])
        direct[entry["key"]] = entry
    if entry_keys != keys:
        raise ValueError("native direct entries do not exactly cover selected text keys")
    result = {**payload, "files": kept}
    if direct or "native_direct" in payload:
        result["native_direct"] = [direct[key] for key in sorted(direct)]
    if verified or "verified_utf8" in payload:
        result["verified_utf8"] = verified
    return _encode_index(result)


def _media_direct_entry(row: dict) -> dict:
    extension = str(row["extension"]).lower()
    contract = reader_assets.BUCKET_NATIVE_MEDIA_EXTENSIONS.get(extension)
    if contract is None or not _native_media_copy(row, row["mode"]):
        raise ValueError(f"not a verified native media copy: {row.get('key')}")
    entry = {
        "key": row["key"], "repo": row["repo"], "path": row["path"],
        "extension": extension, "mode": contract[1], "profile": contract[0],
        "proof": "native-browser-media-codec-v1",
        "source_revision": row["source_revision"],
        "source_sha256": row["source_sha256"], "source_bytes": row["source_bytes"],
    }
    if not reader_assets.valid_native_media_direct_checkpoint(entry):
        raise ValueError(f"invalid native direct media proof: {row.get('key')}")
    return entry


def _transform_media_index(raw: bytes, keys: set[str], path: str,
                           entries: list[dict] | None = None) -> bytes:
    payload = _load_index(raw, path, "media-stream-index")
    rows = payload["files"]
    kept = [row for row in rows if row["key"] not in keys]
    direct = {}
    for entry in payload.get("native_direct", []):
        if not reader_assets.valid_native_media_direct_checkpoint(entry):
            raise ValueError("invalid existing native direct media checkpoint")
        if entry["key"] in keys:
            raise ValueError("selected media key already has a native direct checkpoint")
        direct[entry["key"]] = entry
    if entries is not None:
        expected = {row["key"] for row in rows if row["key"] in keys}
        entry_keys = set()
        for entry in entries:
            if not reader_assets.valid_native_media_direct_checkpoint(entry):
                raise ValueError("invalid native direct media entry")
            if entry["key"] in entry_keys:
                raise ValueError("duplicate native direct media entry")
            entry_keys.add(entry["key"])
            direct[entry["key"]] = entry
        if entry_keys != expected:
            raise ValueError("native direct media entries do not cover selected index rows")
    result = {**payload, "files": kept}
    if direct or "native_direct" in payload:
        result["native_direct"] = [direct[key] for key in sorted(direct)]
    return _encode_index(result)


def _build_plan(store, options: dict) -> tuple[dict, bytes]:
    families = set(options["families"])
    raw_sidecar = store.read_bytes(ASSETS, SIDECAR)
    if _sha(raw_sidecar) != options["expected_sidecar_sha256"]:
        raise ValueError("canonical sidecar differs from the frozen audit")
    sidecar = _load_sidecar(raw_sidecar)

    updates = []
    selected_text = {}
    text_entries = []
    text_proofs = {}
    selected_media = {"audio": {}, "video": {}}
    media_raw = {}
    media_paths = []
    media_entries = {kind: [] for kind in MEDIA_KINDS}

    if "text" in families:
        raw_text = store.read_bytes(ASSETS, TEXT_INDEX)
        if _sha(raw_text) != options["expected_text_index_sha256"]:
            raise ValueError("text index differs from the frozen audit")
        text_payload = _load_index(raw_text, TEXT_INDEX, "text-stream-index")
        selected_text, text_entries, text_proofs = _select_text_rows(store, text_payload)
        text_keys = sorted(selected_text)
        if len(text_keys) != options["expected_text_selected_count"]:
            raise ValueError("selected text count differs from the frozen audit")
        if _keys_digest(text_keys) != options["expected_text_selected_keys_sha256"]:
            raise ValueError("selected text keys differ from the frozen audit")
        for key in text_keys:
            route = _route_for_text(selected_text[key])
            if sidecar["f"].get(key) != route:
                raise ValueError(f"sidecar text route differs from the selected index row: {key}")
        new_text_raw = _transform_text_index(raw_text, set(text_keys), text_entries)
        updates.append({
            "path": TEXT_INDEX, "kind": "text-index",
            "previous_sha256": _sha(raw_text), "previous_bytes": len(raw_text),
            "new_sha256": _sha(new_text_raw), "new_bytes": len(new_text_raw),
            "removed_count": len(text_keys),
        })

    if "media" in families:
        media_paths = list(MEDIA_FILES)
        raw_media = {}
        media_payloads = {}
        for path in media_paths:
            raw = store.read_bytes(ASSETS, path)
            if _sha(raw) != options["expected_media_indexes"][path]:
                raise ValueError(f"media index differs from the frozen audit: {path}")
            raw_media[path] = raw
            media_payloads[path] = _load_index(raw, path, "media-stream-index")
        selected_media, rows_by_key, kept_native = _select_media_rows(media_payloads, media_paths)
        for kind in MEDIA_KINDS:
            keys = sorted(selected_media[kind])
            if len(keys) != options[f"expected_{kind}_selected_count"]:
                raise ValueError(f"selected {kind} count differs from the frozen audit")
            if _keys_digest(keys) != options[f"expected_{kind}_selected_keys_sha256"]:
                raise ValueError(f"selected {kind} keys differ from the frozen audit")
            for key in keys:
                route = _route_for_media(selected_media[kind][key], kind)
                if sidecar["f"].get(key) != route:
                    raise ValueError(f"sidecar {kind} route differs from the selected index row: {key}")
        for key, row in kept_native.items():
            if sidecar["f"].get(key) != _route_for_media(row, row["mode"]):
                raise ValueError(f"sidecar {row['mode']} route differs from the kept index row: {key}")
        selected_media_keys = set(rows_by_key)
        sidecar_native_media = {
            key for key, route in sidecar["f"].items()
            if isinstance(route, dict)
            and str(key.rsplit("\0", 1)[-1].rsplit(".", 1)[-1]).lower() in NATIVE_MEDIA_EXTENSIONS
        }
        if sidecar_native_media != selected_media_keys | set(kept_native):
            raise ValueError("canonical sidecar native media routes differ from the media index rows")
        media_entries = {
            kind: [_media_direct_entry(selected_media[kind][key]) for key in sorted(selected_media[kind])]
            for kind in MEDIA_KINDS
        }
        for path in media_paths:
            raw = raw_media[path]
            payload = media_payloads[path]
            kind = path.split("/")[1]
            new_raw = _transform_media_index(raw, selected_media_keys, path,
                                             media_entries[kind] if path == f"media/{kind}/index.json" else None)
            removed = sum(1 for row in payload["files"] if row["key"] in selected_media_keys)
            updates.append({
                "path": path, "kind": "media-index",
                "previous_sha256": _sha(raw), "previous_bytes": len(raw),
                "new_sha256": _sha(new_raw), "new_bytes": len(new_raw),
                "removed_count": removed,
            })
        media_raw = raw_media

    selected_keys = set(selected_text)
    for kind in MEDIA_KINDS:
        selected_keys.update(selected_media[kind])
    filtered_sidecar = copy.deepcopy(sidecar)
    for key in selected_keys:
        if key not in filtered_sidecar["f"]:
            raise ValueError(f"selected route missing from canonical sidecar: {key}")
        filtered_sidecar["f"].pop(key)
    new_sidecar_raw = _encode_sidecar(filtered_sidecar)
    if any(key in filtered_sidecar["f"] for key in selected_keys):
        raise ValueError("selected routes remain in canonical sidecar")

    pointer, catalog = publication.current(store)
    if not pointer or not catalog.get("base_sidecar"):
        raise ValueError("native reclaim requires a current pinned Reader generation")
    if catalog.get("derived_pdf_redirects"):
        raise ValueError("native reclaim does not support active derived PDF redirects")
    base = catalog["base_sidecar"]
    if (base.get("sha256") != _sha(raw_sidecar)
            or base.get("path") != f"reader-index/snapshots/{_sha(raw_sidecar)}/reader_assets.json.gz"):
        raise ValueError("current v3 generation does not pin the audited sidecar")
    if published_overrides := set(catalog.get("files", {})) & selected_keys:
        raise ValueError(f"selected routes have v3 overrides: {sorted(published_overrides)[:3]}")
    if suppressed := set(catalog.get("suppressed_sources", [])) & selected_keys:
        raise ValueError(f"selected routes are already suppressed: {sorted(suppressed)[:3]}")

    text_object_paths = sorted({row["object"] for row in selected_text.values()})
    text_manifest_paths = sorted({row["manifest"] for row in selected_text.values()})
    media_object_paths = sorted({row["object"] for kind in MEDIA_KINDS
                                 for row in selected_media[kind].values()})
    removed_object_paths = sorted(set(text_object_paths) | set(media_object_paths))
    object_bytes = {}
    rows_for_bytes = list(selected_text.values()) + [
        row for kind in MEDIA_KINDS for row in selected_media[kind].values()
    ]
    for row in rows_for_bytes:
        path = row["object"]
        previous = object_bytes.get(path)
        if previous is not None and previous != row["bytes"]:
            raise ValueError("conflicting output size for shared native object")
        object_bytes[path] = row["bytes"]
    hint_paths = removed_object_paths + text_manifest_paths
    roots = sorted({
        (bucket, retirement.bundle_root(path))
        for path in hint_paths for bucket in (ASSETS,)
    })
    if any(root is None for _, root in roots):
        raise ValueError("selected native route has an unbounded root")
    row_bytes = sum(row["bytes"] for row in rows_for_bytes)
    plan = {
        "version": 1, "kind": "reader-native-assets-reclaim-plan",
        "reclaim_id": options["reclaim_id"], "created_at": _now(),
        "options": copy.deepcopy(options),
        "baseline": {
            "v3_generation": pointer["generation"],
            "v3_parent_generation": catalog.get("parent_generation"),
            "v3_base_sidecar": copy.deepcopy(base),
            "sidecar_previous_sha256": _sha(raw_sidecar),
            "sidecar_previous_canonical_sha256": _canonical_digest(sidecar),
            "sidecar_new_sha256": _sha(new_sidecar_raw),
            "sidecar_new_canonical_sha256": _canonical_digest(filtered_sidecar),
        },
        "selection": {
            "families": options["families"],
            "text": {
                "selected_count": len(selected_text),
                "selected_keys_sha256": _keys_digest(sorted(selected_text)),
                "selected_keys": sorted(selected_text),
                "proof_counts": text_proofs,
            },
            "media": {
                "audio": {
                    "selected_count": len(selected_media["audio"]),
                    "selected_keys_sha256": _keys_digest(sorted(selected_media["audio"])),
                    "selected_keys": sorted(selected_media["audio"]),
                },
                "video": {
                    "selected_count": len(selected_media["video"]),
                    "selected_keys_sha256": _keys_digest(sorted(selected_media["video"])),
                    "selected_keys": sorted(selected_media["video"]),
                },
            },
            "selected_count": len(selected_keys),
            "distinct_objects": len(object_bytes),
            "distinct_object_bytes": sum(object_bytes.values()),
            "row_bytes": row_bytes,
            "removed_roots": [{"bucket": bucket, "root": root} for bucket, root in roots],
            "removed_object_paths": removed_object_paths,
            "text_manifest_paths": text_manifest_paths,
            "text_object_paths": text_object_paths,
            "media_object_paths": media_object_paths,
        },
        "native_direct_entries": text_entries,
        "media_native_direct_entries": media_entries,
        "index_updates": updates,
        "sidecar": {
            "path": SIDECAR, "previous_sha256": _sha(raw_sidecar),
            "previous_bytes": len(raw_sidecar), "new_sha256": _sha(new_sidecar_raw),
            "new_bytes": len(new_sidecar_raw), "removed_count": len(selected_keys),
        },
        "objects_deleted": False,
        "ordinary_gc_required": True,
    }
    return plan, gzip.compress(publication.encode(plan), mtime=0)


def _summary(plan: dict, *, applied: bool, existing: bool = False) -> dict:
    base = plan["baseline"]
    selection = plan["selection"]
    return {
        "version": 1, "kind": "reader-native-assets-reclaim",
        "reclaim_id": plan["reclaim_id"], "status": "applied" if applied else "planned",
        "applied": applied, "existing_plan": existing,
        "families": plan["options"]["families"],
        "previous_generation": base["v3_generation"],
        "generation": base.get("new_generation", base["v3_generation"]) if applied else None,
        "changed_keys": selection["selected_count"],
        "text_changed_keys": selection["text"]["selected_count"],
        "media_changed_keys": (selection["media"]["audio"]["selected_count"]
                               + selection["media"]["video"]["selected_count"]),
        "audio_changed_keys": selection["media"]["audio"]["selected_count"],
        "video_changed_keys": selection["media"]["video"]["selected_count"],
        "text_proofs": copy.deepcopy(selection["text"].get("proof_counts", {})),
        "distinct_objects": selection["distinct_objects"],
        "distinct_object_bytes": selection["distinct_object_bytes"],
        "row_bytes": selection["row_bytes"],
        "removed_roots": len(selection["removed_roots"]),
        "text_manifest_paths": len(selection["text_manifest_paths"]),
        "removed_objects_urls": 0,
        "objects_deleted": False,
        "ordinary_gc_required": True,
        "sidecar_previous_sha256": base["sidecar_previous_sha256"],
        "sidecar_new_sha256": base["sidecar_new_sha256"],
    }


def _write_exact(store, bucket: str, path: str, raw: bytes) -> None:
    store.put_bytes(bucket, path, raw)
    if store.read_bytes(bucket, path) != raw:
        raise ValueError(f"readback mismatch: {path}")


def _save_plan(store, plan: dict, raw: bytes) -> None:
    path = _plan_path(plan["reclaim_id"])
    publication.immutable_put(store, ASSETS, path, raw)
    if store.read_bytes(ASSETS, path) != raw:
        raise ValueError("native reclaim plan readback mismatch")


def _load_saved_plan(store, options: dict) -> tuple[dict | None, bytes | None]:
    path = _plan_path(options["reclaim_id"])
    try:
        raw = store.read_bytes(ASSETS, path)
    except FileNotFoundError:
        return None, None
    try:
        plan = json.loads(gzip.decompress(raw))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("saved native reclaim plan is corrupt") from error
    if (plan.get("version") != 1 or plan.get("kind") != "reader-native-assets-reclaim-plan"
            or plan.get("reclaim_id") != options["reclaim_id"] or plan.get("options") != options):
        raise ValueError("saved native reclaim plan identity or options mismatch")
    return plan, raw


def _load_legacy_catalog(store) -> dict:
    raw = store.read_bytes(ASSETS, CATALOG)
    if raw.startswith(b"\x1f\x8b"):
        raw = gzip.decompress(raw)
    try:
        payload = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("legacy Reader catalog is corrupt") from error
    if (not isinstance(payload, dict) or payload.get("version") != 1
            or payload.get("kind") != "reader-catalog"
            or not isinstance(payload.get("generations"), dict)
            or ((payload.get("current") or {}).get("generation") not in payload["generations"])):
        raise ValueError("legacy Reader catalog is invalid")
    if "redirect_sidecar_pending" in payload:
        raise RuntimeError("sidecar reconciliation is pending")
    if payload.get("derived_pdf_redirects"):
        raise ValueError("native reclaim does not support active derived PDF redirects")
    return payload


def _publish_base_catalog(store, sidecar: dict, previous: dict) -> tuple[dict, str]:
    catalog, generation = lifecycle.catalog_generation(
        sidecar, previous, references=lifecycle.sidecar_references(sidecar))
    old_id = (previous.get("current") or {}).get("generation")
    old_refs = previous["generations"].get(old_id, {}).get("references", []) if old_id else []
    new_refs = catalog["generations"][generation].get("references", [])
    hint = retirement.record(old_refs, new_refs, generation, "catalog-replacement")
    if hint:
        publication.immutable_put(store, ASSETS, hint[0], retirement.encode(hint[1]))
    snapshot = _digest(sidecar)
    compressed = gzip.compress(snapshot, mtime=0)
    snapshot_path = f"reader-index/generations/{generation}/reader_assets.json.gz"
    entry = catalog["generations"][generation]
    entry["snapshot"] = {
        "bucket": ASSETS, "path": snapshot_path,
        "sha256": _sha(compressed), "bytes": len(compressed),
    }
    if catalog == previous:
        try:
            if store.read_bytes(ASSETS, snapshot_path) == compressed:
                return catalog, generation
        except FileNotFoundError:
            pass
    publication.immutable_put(store, ASSETS, snapshot_path, compressed)
    raw_catalog = _encode_index(catalog)
    store.put_bytes(ASSETS, CATALOG, raw_catalog)
    expected = _sha(raw_catalog)
    if hasattr(store, "digest"):
        actual = store.digest(ASSETS, CATALOG, expected_bytes=len(raw_catalog))
    else:
        actual = _sha(store.read_bytes(ASSETS, CATALOG))
    if actual != expected:
        raise ValueError("legacy Reader catalog readback mismatch")
    return catalog, generation


def _verify_projected_sidecar(store, catalog: dict, selected_keys: set[str]) -> None:
    base = publication.pinned_base(store, catalog, {})["f"]
    remaining = selected_keys & set(base)
    if remaining:
        raise ValueError(f"selected routes remain in projected sidecar: {sorted(remaining)[:3]}")


def _catalog_change(store, plan: dict, plan_raw: bytes, *, apply: bool) -> dict:
    selection = plan["selection"]
    text_keys = set(selection["text"]["selected_keys"])
    media_keys = {
        key for kind in MEDIA_KINDS for key in selection["media"][kind]["selected_keys"]
    }
    selected = text_keys | media_keys
    entries = plan.get("native_direct_entries", [])
    updates = plan["index_updates"]
    sidecar_plan = plan["sidecar"]
    base = plan["baseline"]

    new_payloads = {}
    for update in updates:
        raw = store.read_bytes(ASSETS, update["path"])
        digest = _sha(raw)
        if digest == update["previous_sha256"]:
            if update["kind"] == "text-index":
                new_raw = _transform_text_index(raw, text_keys, entries)
            else:
                kind = update["path"].split("/")[1]
                media_map = plan.get("media_native_direct_entries")
                media_direct = (media_map.get(kind, []) if media_map is not None
                                and update["path"] == f"media/{kind}/index.json" else None)
                new_raw = _transform_media_index(raw, media_keys, update["path"], media_direct)
            if _sha(new_raw) != update["new_sha256"]:
                raise ValueError(f"native index transformation mismatch: {update['path']}")
        elif digest == update["new_sha256"]:
            new_raw = raw
        else:
            raise ValueError(f"native index changed outside the frozen plan: {update['path']}")
        new_payloads[update["path"]] = (raw, new_raw, digest)

    raw_sidecar = store.read_bytes(ASSETS, SIDECAR)
    side_digest = _sha(raw_sidecar)
    if side_digest == sidecar_plan["previous_sha256"]:
        sidecar = _load_sidecar(raw_sidecar)
        for key in sorted(selected):
            if key not in sidecar["f"]:
                raise ValueError(f"selected route missing from sidecar during apply: {key}")
            sidecar["f"].pop(key)
        new_sidecar_raw = _encode_sidecar(sidecar)
        if _sha(new_sidecar_raw) != sidecar_plan["new_sha256"]:
            raise ValueError("canonical sidecar transformation mismatch")
    elif side_digest == sidecar_plan["new_sha256"]:
        new_sidecar_raw = raw_sidecar
        sidecar = _load_sidecar(raw_sidecar)
    else:
        raise ValueError("canonical sidecar changed outside the frozen plan")

    pointer, catalog = publication.current(store)
    if not pointer:
        raise ValueError("no current Reader v3 generation")
    previous_generation = base["v3_generation"]
    new_sidecar_sha = base["sidecar_new_sha256"]
    already_unified = (pointer["generation"] != previous_generation
                       and (catalog.get("base_sidecar") or {}).get("sha256") == new_sidecar_sha)
    if pointer["generation"] != previous_generation and not already_unified:
        raise ValueError("v3 generation changed outside the frozen plan")
    if pointer["generation"] == previous_generation:
        if (catalog.get("base_sidecar") or {}).get("sha256") != base["sidecar_previous_sha256"]:
            raise ValueError("v3 baseline sidecar changed outside the frozen plan")
        if set(catalog.get("files", {})) & selected or set(catalog.get("suppressed_sources", [])) & selected:
            raise ValueError("selected native route has a v3 override or suppression")
    if not apply:
        return _summary(plan, applied=False)

    previous_catalog = _load_legacy_catalog(store)
    old_generation = previous_catalog["current"]["generation"]
    old_entry = previous_catalog["generations"][old_generation]
    old_bound = old_entry.get("sidecar_sha256")
    if old_bound not in {base["sidecar_previous_canonical_sha256"], base["sidecar_new_canonical_sha256"]}:
        raise ValueError("legacy catalog binds a different canonical sidecar")

    conflicts = _active_writer_conflicts()
    if conflicts:
        raise RuntimeError("active Reader writers: " + ", ".join(conflicts))
    for update in updates:
        raw, new_raw, digest = new_payloads[update["path"]]
        if digest == update["previous_sha256"]:
            _write_exact(store, ASSETS, update["path"], new_raw)
        elif store.read_bytes(ASSETS, update["path"]) != new_raw:
            raise ValueError(f"native index readback mismatch: {update['path']}")
    if side_digest == sidecar_plan["previous_sha256"]:
        _write_exact(store, ASSETS, SIDECAR, new_sidecar_raw)
    elif store.read_bytes(ASSETS, SIDECAR) != new_sidecar_raw:
        raise ValueError("canonical sidecar readback mismatch")

    if old_bound == base["sidecar_new_canonical_sha256"]:
        legacy_generation = old_generation
    else:
        _, legacy_generation = _publish_base_catalog(store, sidecar, previous_catalog)
    del previous_catalog

    hint_refs = [
        {"bucket": ASSETS, "path": path}
        for path in selection["removed_object_paths"] + selection["text_manifest_paths"]
    ]
    hint = retirement.record(hint_refs, [], legacy_generation, "catalog-replacement")
    if not hint:
        raise ValueError("selected native roots produced no retirement hint")
    publication.immutable_put(store, ASSETS, hint[0], retirement.encode(hint[1]))
    hint_path = hint[0]

    if pointer["generation"] == previous_generation:
        conflicts = _active_writer_conflicts()
        if conflicts:
            raise RuntimeError("active Reader writers: " + ", ".join(conflicts))
        result = publication.unify(store, apply=True)
        pointer, catalog = publication.current(store)
        if pointer["generation"] != result["generation"]:
            raise ValueError("v3 publication pointer did not advance to the unified generation")
    if (catalog.get("base_sidecar") or {}).get("sha256") != new_sidecar_sha:
        raise ValueError("v3 generation no longer pins the reclaimed sidecar")
    _verify_projected_sidecar(store, catalog, selected)
    if set(catalog.get("files", {})) & selected:
        raise ValueError("selected native key acquired a v3 override")
    report = _summary(plan, applied=True)
    report.update({
        "status": "applied", "generation": pointer["generation"],
        "previous_generation": previous_generation,
        "parent_generation": previous_generation,
        "legacy_generation": legacy_generation,
        "sidecar_sha256": new_sidecar_sha,
        "retirement_hints": [hint_path],
    })
    return report


def _active_writer_conflicts() -> list[str]:
    import requests
    token = os.environ.get("GH_TOKEN")
    repository = os.environ.get("GITHUB_REPOSITORY")
    if not token or not repository:
        if os.environ.get("GITHUB_ACTIONS") == "true":
            raise RuntimeError("active writer inventory requires GH_TOKEN and GITHUB_REPOSITORY")
        return []
    own = str(os.environ.get("GITHUB_RUN_ID", ""))
    writer_names = (
        "reader-image-stream.yml", "reader-media-stream.yml", "reader-ebook-stream.yml",
        "reader-chm-repair.yml", "reader-office-chapters.yml", "reader-spreadsheet-stream.yml",
        "reader-static-pdf-stream.yml", "reader-text-stream.yml", "reader-web-stream.yml",
        "reader-web-reconvert.yml", "reader-resource-repair.yml", "reader-unmapped-batches.yml",
        "reader-epub-batches.yml", "reader-epub-one-shadow.yml", "reader-chapter-search-repair.yml",
        "reader-format-daily.yml", "reader-v3-publish.yml", "reader-gc-collect.yml",
        "reader-maintenance.yml", "search-promotion-finalize.yml",
        "search-promotion-space.yml", "search-promotion-pages.yml",
    )
    found, page = [], 1
    while True:
        response = requests.get(
            "https://api.github.com/repos/" + repository + "/actions/runs",
            params={"status": "in_progress", "per_page": 100, "page": page},
            headers={"Authorization": "Bearer " + token, "Accept": "application/vnd.github+json"},
            timeout=30)
        response.raise_for_status()
        payload = response.json()
        runs = payload.get("workflow_runs")
        if not isinstance(runs, list):
            raise RuntimeError("incomplete active writer inventory")
        for run in runs:
            path = str(run.get("path") or "").split("@", 1)[0].rsplit("/", 1)[-1]
            if path in writer_names and str(run.get("id")) != own:
                found.append(f"{path}:{run.get('id')}")
        if len(runs) < 100:
            return sorted(set(found))
        page += 1
        if page > 10:
            raise RuntimeError("active writer inventory is too large")


def _save_receipt(store, plan: dict, plan_raw: bytes, report: dict) -> dict:
    receipt = {
        "version": 1, "kind": "reader-native-assets-reclaim-receipt",
        "reclaim_id": plan["reclaim_id"], "status": "applied",
        "created_at": _now(), "plan_path": _plan_path(plan["reclaim_id"]),
        "plan_sha256": _sha(plan_raw),
        "previous_generation": plan["baseline"]["v3_generation"],
        "generation": report["generation"],
        "legacy_generation": report["legacy_generation"],
        "sidecar_sha256": plan["baseline"]["sidecar_new_sha256"],
        "sidecar_previous_sha256": plan["baseline"]["sidecar_previous_sha256"],
        "families": plan["options"]["families"],
        "changed_keys": plan["selection"]["selected_count"],
        "text_changed_keys": plan["selection"]["text"]["selected_count"],
        "media_changed_keys": (plan["selection"]["media"]["audio"]["selected_count"]
                               + plan["selection"]["media"]["video"]["selected_count"]),
        "distinct_objects": plan["selection"]["distinct_objects"],
        "distinct_object_bytes": plan["selection"]["distinct_object_bytes"],
        "removed_roots": len(plan["selection"]["removed_roots"]),
        "retirement_hints": report.get("retirement_hints", []),
        "objects_deleted": False, "ordinary_gc_required": True,
        "applied": True,
    }
    path = _receipt_path(plan["reclaim_id"])
    raw = publication.encode(receipt)
    store.put_bytes(ASSETS, path, raw)
    if store.read_bytes(ASSETS, path) != raw:
        raise ValueError("native reclaim receipt readback mismatch")
    return receipt


def _resume_or_apply(store, plan: dict, plan_raw: bytes, options: dict, *, apply: bool) -> dict:
    if plan.get("options") != options:
        raise ValueError("saved native reclaim plan options changed")
    receipt = _read_receipt(store, options["reclaim_id"]) if apply else None
    if receipt:
        if receipt.get("plan_sha256") != _sha(plan_raw):
            raise ValueError("saved native reclaim receipt names a different plan")
        pointer, catalog = publication.current(store)
        if (not pointer or pointer["generation"] != receipt["generation"]
                or (catalog.get("base_sidecar") or {}).get("sha256") != plan["baseline"]["sidecar_new_sha256"]
                or _sha(store.read_bytes(ASSETS, SIDECAR)) != plan["baseline"]["sidecar_new_sha256"]):
            raise ValueError("completed native reclaim receipt no longer matches live roots")
        return {**receipt, "existing_receipt": True}
    report = _catalog_change(store, plan, plan_raw, apply=apply)
    if not apply:
        return report
    receipt = _save_receipt(store, plan, plan_raw, report)
    return receipt


def reclaim(store, options: dict, *, apply: bool = False) -> dict:
    options = _validate_options(options)
    if apply:
        publication.assert_writer(store)
        conflicts = _active_writer_conflicts()
        if conflicts:
            raise RuntimeError("active Reader writers: " + ", ".join(conflicts))
    existing_plan, existing_raw = _load_saved_plan(store, options)
    if existing_plan is not None:
        if not apply:
            return {**_summary(existing_plan, applied=False, existing=True)}
        return _resume_or_apply(store, existing_plan, existing_raw, options, apply=True)
    plan, plan_raw = _build_plan(store, options)
    if not apply:
        return _summary(plan, applied=False)
    _catalog_change(store, plan, plan_raw, apply=False)
    publication.assert_writer(store)
    _save_plan(store, plan, plan_raw)
    return _resume_or_apply(store, plan, plan_raw, options, apply=True)
