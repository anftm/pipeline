#!/usr/bin/env python3
"""Explicitly move small browser-native images back to their dataset sources.

The operation removes only selected legacy conversion routes from the image
indexes and canonical sidecar, advances the base and v3 catalogs, and records
bounded retirement hints. It never deletes content objects: ordinary Reader GC
may collect them only after both consumers acknowledge the new projection and
the live reference graph proves the old roots unreferenced.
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
    from . import reader_image_avif as avif, reader_lifecycle as lifecycle, shared
except ImportError:
    import publish_reader_v3 as publication
    import reader_bucket
    import reader_gc_retirement as retirement
    import reader_image_avif as avif
    import reader_lifecycle as lifecycle
    import shared

ASSETS = shared.READER_ASSETS_BUCKET
SIDECAR = "reader-index/reader_assets.json.gz"
CATALOG = "reader-index/reader_catalog.json"
CANONICAL = "pages/image/index-v2.json"
LEGACY_INDEX = "pages/image/index.json"
SHARDS = tuple(f"pages/image/index-v2-{number:02d}.json" for number in range(8))
PLAN_PREFIX = "reader-index/gc/image-reclaim/"
CATALOG_KINDS = {"reader-catalog", "reader-catalog-release-history"}
WEBP_COMPAT = re.compile(r"pages/image/([a-z0-9]+)/[0-9a-f]{64}/document\.webp\Z")
LEGACY_MANIFEST = re.compile(r"pages/image/([a-z0-9]+)/[0-9a-f]{64}/page-manifest\.json\Z")
SHA = re.compile(r"[0-9a-f]{64}\Z")
RECLAIM_ID = re.compile(r"[a-z0-9-]{8,80}\Z")
OPTION_KEYS = {
    "reclaim_id", "expected_selected_count", "expected_selected_keys_sha256",
    "expected_v1_removed_count", "expected_v1_removed_keys_sha256",
    "expected_sidecar_sha256", "expected_v2_canonical_sha256",
    "expected_v1_index_sha256", "expected_shards",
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


def _small_native(row: dict) -> bool:
    return avif.is_native_direct_image(row.get("extension"), row.get("source_bytes"))


def _keys_digest(keys: list[str]) -> str:
    return _sha("\n".join(keys).encode())


def _validate_v2_row(row: dict) -> dict:
    if not isinstance(row, dict) or not isinstance(row.get("key"), str) or not row["key"]:
        raise ValueError("invalid selected image row")
    extension = str(row.get("extension") or "").lower()
    if not _small_native(row) or row.get("mode") != "image" or row.get("page_count") != 1:
        raise ValueError("selected image row is not a single native browser image")
    if not avif.digest(row.get("source_sha256")):
        raise ValueError("selected image row lacks source identity")
    if type(row.get("bytes")) is not int or row["bytes"] <= 0:
        raise ValueError("selected image row lacks output size")
    if row.get("profile") == avif.PROFILE:
        avif.avif_route(row, ASSETS)
    elif row.get("profile") is None:
        path = row.get("path")
        match = WEBP_COMPAT.fullmatch(path) if isinstance(path, str) else None
        if not match or match.group(1) != extension:
            raise ValueError("legacy WebP row has unexpected path")
        if not avif.digest(row.get("sha256")):
            raise ValueError("legacy WebP row lacks digest")
    else:
        raise ValueError("selected image row has an unknown profile")
    return row


def _validate_legacy_row(row: dict) -> dict:
    if not isinstance(row, dict) or not isinstance(row.get("key"), str) or not row["key"]:
        raise ValueError("invalid legacy image row")
    extension = str(row.get("extension") or "").lower()
    manifest = row.get("manifest")
    match = LEGACY_MANIFEST.fullmatch(manifest) if isinstance(manifest, str) else None
    if (not _small_native(row) or row.get("mode") != "page-stream"
            or not match or match.group(1) != extension):
        raise ValueError("legacy image row is outside native-small page-stream scope")
    if not avif.digest(row.get("source_sha256")):
        raise ValueError("legacy image row lacks source identity")
    return row


def _route_for(row: dict) -> dict:
    if row.get("profile") == avif.PROFILE:
        return avif.avif_route(row, ASSETS)
    return {"s": 2, "m": "i", "p": row["path"], "b": ASSETS}


def _load_index(raw: bytes, path: str) -> dict:
    try:
        payload = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(f"invalid image index JSON: {path}") from error
    if (not isinstance(payload, dict) or not isinstance(payload.get("files"), list)
            or not isinstance(payload.get("failures", []), list)
            or not all(isinstance(item, dict) and isinstance(item.get("key"), str) and item["key"]
                       for item in payload.get("files", []) + payload.get("failures", []))):
        raise ValueError(f"invalid image index structure: {path}")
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
    if not isinstance(options, dict) or set(options) != OPTION_KEYS:
        raise ValueError("reclaim-native-images requires exact frozen selection options")
    if not isinstance(options.get("reclaim_id"), str) or not RECLAIM_ID.fullmatch(options["reclaim_id"]):
        raise ValueError("reclaim_id must be stable lowercase letters, digits and hyphens")
    for key in ("expected_selected_count", "expected_v1_removed_count"):
        if type(options.get(key)) is not int or options[key] < 1:
            raise ValueError(f"invalid {key}")
    for key in ("expected_selected_keys_sha256", "expected_v1_removed_keys_sha256",
                "expected_sidecar_sha256", "expected_v2_canonical_sha256", "expected_v1_index_sha256"):
        if not avif.digest(options.get(key)):
            raise ValueError(f"invalid {key}")
    shards = options.get("expected_shards")
    if not isinstance(shards, dict) or set(shards) != set(SHARDS) or any(
            not isinstance(path, str) or not avif.digest(value) for path, value in shards.items()):
        raise ValueError("expected_shards must bind every current image shard")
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
        raise ValueError("saved image reclaim receipt is corrupt") from error
    if not isinstance(receipt, dict) or receipt.get("kind") != "reader-image-native-reclaim-receipt" \
            or receipt.get("reclaim_id") != reclaim_id:
        raise ValueError("saved image reclaim receipt identity mismatch")
    return receipt


def _build_plan(store, options: dict) -> dict:
    raw_sidecar = store.read_bytes(ASSETS, SIDECAR)
    raw_canonical = store.read_bytes(ASSETS, CANONICAL)
    raw_legacy = store.read_bytes(ASSETS, LEGACY_INDEX)
    raw_shards = {path: store.read_bytes(ASSETS, path) for path in SHARDS}
    if _sha(raw_sidecar) != options["expected_sidecar_sha256"]:
        raise ValueError("canonical sidecar differs from the frozen audit")
    if _sha(raw_canonical) != options["expected_v2_canonical_sha256"]:
        raise ValueError("canonical image index differs from the frozen audit")
    if _sha(raw_legacy) != options["expected_v1_index_sha256"]:
        raise ValueError("legacy image index differs from the frozen audit")
    for path, raw in raw_shards.items():
        if _sha(raw) != options["expected_shards"][path]:
            raise ValueError(f"image shard differs from the frozen audit: {path}")

    canonical = _load_index(raw_canonical, CANONICAL)
    by_key = {}
    for row in canonical["files"]:
        if row["key"] in by_key:
            raise ValueError("canonical image index has duplicate keys")
        by_key[row["key"]] = row
    selected = {key: _validate_v2_row(row) for key, row in by_key.items() if _small_native(row)}
    selected_keys = sorted(selected)
    if len(selected_keys) != options["expected_selected_count"]:
        raise ValueError("selected image count differs from the frozen audit")
    if _keys_digest(selected_keys) != options["expected_selected_keys_sha256"]:
        raise ValueError("selected image keys differ from the frozen audit")

    legacy = _load_index(raw_legacy, LEGACY_INDEX)
    legacy_selected = {}
    for row in legacy["files"]:
        if row["key"] in legacy_selected:
            raise ValueError("legacy image index has duplicate keys")
        if _small_native(row):
            legacy_selected[row["key"]] = _validate_legacy_row(row)
    legacy_keys = sorted(legacy_selected)
    if len(legacy_keys) != options["expected_v1_removed_count"]:
        raise ValueError("legacy image removal count differs from the frozen audit")
    if _keys_digest(legacy_keys) != options["expected_v1_removed_keys_sha256"]:
        raise ValueError("legacy image removal keys differ from the frozen audit")

    sidecar = _load_sidecar(raw_sidecar)
    routes = {}
    for key in selected_keys:
        route = _route_for(selected[key])
        expected_route = sidecar["f"].get(key)
        if expected_route != route:
            raise ValueError(f"sidecar image route differs from the selected index row: {key}")
        routes[key] = route
    selected_set, legacy_set = set(selected_keys), set(legacy_keys)

    updates = []

    def add_update(path: str, kind: str, raw: bytes, payload: dict, removed: set[str], expected_removed: int):
        old_rows = payload["files"]
        kept = [row for row in old_rows if row["key"] not in removed]
        if len(old_rows) - len(kept) != expected_removed:
            raise ValueError(f"index removal count mismatch: {path}")
        if any(row["key"] in removed for row in kept):
            raise ValueError(f"selected route survived filtering: {path}")
        filtered = {**payload, "files": kept}
        encoded = _encode_index(filtered)
        updates.append({
            "path": path, "kind": kind, "previous_sha256": _sha(raw),
            "previous_bytes": len(raw), "new_sha256": _sha(encoded),
            "new_bytes": len(encoded), "removed_count": expected_removed,
        })
        return filtered

    filtered_legacy = add_update(LEGACY_INDEX, "legacy-image-index", raw_legacy,
                                 legacy, legacy_set, len(legacy_keys))
    shard_payloads = {path: _load_index(raw_shards[path], path) for path in SHARDS}
    canonical_payload = _load_index(raw_canonical, CANONICAL)
    filtered_shards = {}
    for path in SHARDS:
        payload = shard_payloads[path]
        removed = 0
        for row in payload["files"]:
            if row["key"] in selected_set:
                if row != selected[row["key"]]:
                    raise ValueError(f"shard route differs from canonical row: {path}")
                removed += 1
            elif _small_native(row):
                raise ValueError(f"unselected native-small row remains in shard: {path}")
        filtered_shards[path] = add_update(path, "image-shard", raw_shards[path],
                                           payload, selected_set, removed)
    for row in canonical_payload["files"]:
        if row["key"] not in selected_set and _small_native(row):
            raise ValueError("unselected native-small row remains in canonical index")
    filtered_canonical = add_update(CANONICAL, "image-canonical-index", raw_canonical,
                                    canonical_payload, selected_set, len(selected_keys))

    filtered_sidecar = copy.deepcopy(sidecar)
    for key in selected_keys:
        filtered_sidecar["f"].pop(key)
    new_sidecar_raw = _encode_sidecar(filtered_sidecar)
    if any(key in filtered_sidecar["f"] for key in selected_keys):
        raise ValueError("selected routes remain in sidecar")
    new_indexes = {LEGACY_INDEX: filtered_legacy, CANONICAL: filtered_canonical, **filtered_shards}

    pointer, catalog = publication.current(store)
    if not pointer or not catalog.get("base_sidecar"):
        raise ValueError("image reclaim requires a current pinned Reader generation")
    if catalog.get("derived_pdf_redirects"):
        raise ValueError("image reclaim does not support active derived PDF redirects")
    base = catalog["base_sidecar"]
    if base.get("sha256") != _sha(raw_sidecar) or base.get("path") != f"reader-index/snapshots/{_sha(raw_sidecar)}/reader_assets.json.gz":
        raise ValueError("current v3 generation does not pin the audited sidecar")
    if published_overrides := set(catalog.get("files", {})) & selected_set:
        raise ValueError(f"selected routes have v3 overrides: {sorted(published_overrides)[:3]}")
    if suppressed := set(catalog.get("suppressed_sources", [])) & selected_set:
        raise ValueError(f"selected routes are already suppressed: {sorted(suppressed)[:3]}")

    removed_paths = sorted({_route_for(selected[key])["p"] for key in selected_keys})
    legacy_manifest_paths = sorted({legacy_selected[key]["manifest"] for key in legacy_keys})
    roots = sorted({
        (bucket, retirement.bundle_root(path))
        for path in (removed_paths + legacy_manifest_paths)
        for bucket in (ASSETS,) if retirement.bundle_root(path)
    })
    if any(root is None for _, root in roots):
        raise ValueError("selected image route has an unbounded root")
    row_bytes = sum(row["bytes"] for row in selected.values())
    distinct_bytes = {}
    for row in selected.values():
        path = _route_for(row)["p"]
        previous = distinct_bytes.get(path)
        if previous is not None and previous != row["bytes"]:
            raise ValueError("conflicting output size for shared image object")
        distinct_bytes[path] = row["bytes"]
    plan = {
        "version": 1, "kind": "reader-image-native-reclaim-plan",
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
            "selected_count": len(selected_keys),
            "selected_keys_sha256": _keys_digest(selected_keys),
            "v1_removed_count": len(legacy_keys),
            "v1_removed_keys_sha256": _keys_digest(legacy_keys),
            "legacy_webp": sum(1 for row in selected.values() if row.get("profile") is None),
            "avif": sum(1 for row in selected.values() if row.get("profile") == avif.PROFILE),
            "distinct_objects": len(distinct_bytes),
            "distinct_object_bytes": sum(distinct_bytes.values()),
            "row_bytes": row_bytes,
            "removed_roots": [{"bucket": bucket, "root": root} for bucket, root in roots],
            "removed_object_paths": removed_paths,
            "v1_manifest_paths": legacy_manifest_paths,
            "selected_keys": selected_keys,
            "v1_removed_keys": legacy_keys,
        },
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
        "version": 1, "kind": "reader-image-native-reclaim",
        "reclaim_id": plan["reclaim_id"], "status": "applied" if applied else "planned",
        "applied": applied, "existing_plan": existing,
        "previous_generation": base["v3_generation"],
        "generation": base.get("new_generation", base["v3_generation"]) if applied else None,
        "changed_keys": selection["selected_count"],
        "legacy_webp": selection["legacy_webp"], "avif": selection["avif"],
        "v1_removed_keys": selection["v1_removed_count"],
        "distinct_objects": selection["distinct_objects"],
        "distinct_object_bytes": selection["distinct_object_bytes"],
        "row_bytes": selection["row_bytes"],
        "removed_roots": len(selection["removed_roots"]),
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
        raise ValueError("image reclaim plan readback mismatch")


def _load_saved_plan(store, options: dict) -> tuple[dict | None, bytes | None]:
    path = _plan_path(options["reclaim_id"])
    try:
        raw = store.read_bytes(ASSETS, path)
    except FileNotFoundError:
        return None, None
    try:
        plan = json.loads(gzip.decompress(raw))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("saved image reclaim plan is corrupt") from error
    if (plan.get("version") != 1 or plan.get("kind") != "reader-image-native-reclaim-plan"
            or plan.get("reclaim_id") != options["reclaim_id"] or plan.get("options") != options):
        raise ValueError("saved image reclaim plan identity or options mismatch")
    return plan, raw


def _filter_index_payload(raw: bytes, path: str, keys: set[str], expected_removed: int) -> bytes:
    payload = _load_index(raw, path)
    old_count = len(payload["files"])
    kept = [row for row in payload["files"] if row["key"] not in keys]
    if old_count - len(kept) != expected_removed:
        raise ValueError(f"image index changed outside the frozen plan: {path}")
    return _encode_index({**payload, "files": kept})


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
        raise ValueError("image reclaim does not support active derived PDF redirects")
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
        raise ValueError(f"selected image routes remain in projected sidecar: {sorted(remaining)[:3]}")


def _catalog_change(store, plan: dict, plan_raw: bytes, *, apply: bool) -> dict:
    selection = plan["selection"]
    selected = set(selection["selected_keys"])
    legacy = set(selection["v1_removed_keys"])
    updates = plan["index_updates"]
    sidecar_plan = plan["sidecar"]
    base = plan["baseline"]

    # Read every mutable input and compute the exact replacement bytes before
    # the first remote write.
    new_payloads = {}
    for update in updates:
        raw = store.read_bytes(ASSETS, update["path"])
        digest = _sha(raw)
        if digest == update["previous_sha256"]:
            keys = legacy if update["kind"] == "legacy-image-index" else selected
            new_raw = _filter_index_payload(raw, update["path"], keys, update["removed_count"])
            if _sha(new_raw) != update["new_sha256"]:
                raise ValueError(f"image index transformation mismatch: {update['path']}")
        elif digest == update["new_sha256"]:
            new_raw = raw
        else:
            raise ValueError(f"image index changed outside the frozen plan: {update['path']}")
        new_payloads[update["path"]] = (raw, new_raw, digest)

    raw_sidecar = store.read_bytes(ASSETS, SIDECAR)
    side_digest = _sha(raw_sidecar)
    if side_digest == sidecar_plan["previous_sha256"]:
        sidecar = _load_sidecar(raw_sidecar)
        for key in selected:
            sidecar["f"].pop(key, None)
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
            raise ValueError("selected image route has a v3 override or suppression")
    if not apply:
        return _summary(plan, applied=False)

    previous_catalog = _load_legacy_catalog(store)
    old_generation = previous_catalog["current"]["generation"]
    old_entry = previous_catalog["generations"][old_generation]
    old_bound = old_entry.get("sidecar_sha256")
    if old_bound not in {base["sidecar_previous_canonical_sha256"], base["sidecar_new_canonical_sha256"]}:
        raise ValueError("legacy catalog binds a different canonical sidecar")

    # Re-check live writers after the expensive validation scan and before
    # the first mutation; the workflow also holds the serialized concurrency.
    conflicts = _active_writer_conflicts()
    if conflicts:
        raise RuntimeError("active Reader writers: " + ", ".join(conflicts))
    # Write the indexes only when still at the frozen baseline. Read back each
    # mutable root before touching the sidecar/catalog.
    for update in updates:
        raw, new_raw, digest = new_payloads[update["path"]]
        if digest == update["previous_sha256"]:
            _write_exact(store, ASSETS, update["path"], new_raw)
        elif store.read_bytes(ASSETS, update["path"]) != new_raw:
            raise ValueError(f"image index readback mismatch: {update['path']}")
    if side_digest == sidecar_plan["previous_sha256"]:
        _write_exact(store, ASSETS, SIDECAR, new_sidecar_raw)
    elif store.read_bytes(ASSETS, SIDECAR) != new_sidecar_raw:
        raise ValueError("canonical sidecar readback mismatch")

    if old_bound == base["sidecar_new_canonical_sha256"]:
        legacy_generation = old_generation
    else:
        _, legacy_generation = _publish_base_catalog(store, sidecar, previous_catalog)
    del previous_catalog

    # A bounded retirement hint covers both the v2 image objects and legacy
    # page-stream roots; it never authorizes deletion by itself.
    hint_refs = [
        {"bucket": ASSETS, "path": path}
        for path in selection["removed_object_paths"] + selection["v1_manifest_paths"]
    ]
    hint = retirement.record(hint_refs, [], legacy_generation, "catalog-replacement")
    if not hint:
        raise ValueError("selected image roots produced no retirement hint")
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
        raise ValueError("selected image key acquired a v3 override")
    report = _summary(plan, applied=True)
    report.update({
        "status": "withdrawn", "generation": pointer["generation"],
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
            f"https://api.github.com/repos/{repository}/actions/runs",
            params={"status": "in_progress", "per_page": 100, "page": page},
            headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json"},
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
        "version": 1, "kind": "reader-image-native-reclaim-receipt",
        "reclaim_id": plan["reclaim_id"], "status": "withdrawn",
        "created_at": _now(), "plan_path": _plan_path(plan["reclaim_id"]),
        "plan_sha256": _sha(plan_raw),
        "previous_generation": plan["baseline"]["v3_generation"],
        "generation": report["generation"],
        "legacy_generation": report["legacy_generation"],
        "sidecar_sha256": plan["baseline"]["sidecar_new_sha256"],
        "sidecar_previous_sha256": plan["baseline"]["sidecar_previous_sha256"],
        "changed_keys": plan["selection"]["selected_count"],
        "v1_removed_keys": plan["selection"]["v1_removed_count"],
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
        raise ValueError("image reclaim receipt readback mismatch")
    return receipt


def _resume_or_apply(store, plan: dict, plan_raw: bytes, options: dict, *, apply: bool) -> dict:
    if plan.get("options") != options:
        raise ValueError("saved image reclaim plan options changed")
    receipt = _read_receipt(store, options["reclaim_id"]) if apply else None
    if receipt:
        if receipt.get("plan_sha256") != _sha(plan_raw):
            raise ValueError("saved image reclaim receipt names a different plan")
        pointer, catalog = publication.current(store)
        if not pointer or pointer["generation"] != receipt["generation"] \
                or (catalog.get("base_sidecar") or {}).get("sha256") != plan["baseline"]["sidecar_new_sha256"] \
                or _sha(store.read_bytes(ASSETS, SIDECAR)) != plan["baseline"]["sidecar_new_sha256"]:
            raise ValueError("completed image reclaim receipt no longer matches live roots")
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
    # Validate every mutable baseline before saving an immutable plan.
    _catalog_change(store, plan, plan_raw, apply=False)
    publication.assert_writer(store)
    _save_plan(store, plan, plan_raw)
    return _resume_or_apply(store, plan, plan_raw, options, apply=True)
