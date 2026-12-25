#!/usr/bin/env python3
"""Publish explicitly pinned optimized CAJ/KDH PDF derivatives."""

from __future__ import annotations

import copy
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re

try:
    from . import convert_reader_assets, publish_reader_v3 as publication, reader_assets, reader_lifecycle, shared
    from .reader_bucket import publish_catalog
except ImportError:
    import convert_reader_assets, publish_reader_v3 as publication, reader_assets, reader_lifecycle, shared
    from reader_bucket import publish_catalog

DERIVED = "reader-index/derived_pdf_manifest.json"
SIDECAR = "reader-index/reader_assets.json.gz"
OLD_PROFILES = {"caj-family-pdf-v1", "manual-pdf-v1"}
NEW_PROFILE = reader_assets.CONVERTIBLE_EXTENSIONS["caj"][0]
PUBLIC_OBJECT = re.compile(r"objects/[0-9a-f]{2}/[0-9a-f]{64}/[0-9a-f]{16}/document\.pdf\Z")


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def _validate_source_identity(value):
    key = value.get("source_key")
    if not isinstance(key, str) or key.count("\0") != 1:
        raise ValueError("optimization requires an exact source key")
    repo, path = key.split("\0")
    if (not repo or not path or any(p in {"", ".", ".."} for p in path.split("/"))
            or "\\" in path or any(ord(c) < 32 for c in path)
            or not re.fullmatch(r"[0-9a-f]{40}", str(value.get("source_revision", "")))):
        raise ValueError("optimization requires a pinned source identity")


def _validate_previous_pdf(previous):
    publication.v3.resource(previous)
    if (previous["bucket"] != shared.READER_ASSETS_BUCKET or previous["role"] != "runtime"
            or not PUBLIC_OBJECT.fullmatch(previous["path"])
            or previous["bytes"] > 1024 * 1024 * 1024):
        raise ValueError("optimization requires an exact existing derived PDF")


def source_spec(value):
    if not isinstance(value, dict):
        raise ValueError("invalid optimization source spec")
    _validate_source_identity(value)
    publication.text.sha(value.get("source_sha256"))
    _validate_previous_pdf(value.get("previous_pdf"))
    if "page_count" in value and (type(value.get("page_count")) is not int or value["page_count"] < 1):
        raise ValueError("optimization requires exact page bounds")
    expected = ("optimized_sha256" in value, "optimized_bytes" in value)
    if any(expected) and not all(expected):
        raise ValueError("optimization candidate identity requires both hash and bytes")
    if all(expected):
        publication.text.sha(value.get("optimized_sha256"))
        if type(value.get("optimized_bytes")) is not int or not 1 <= value["optimized_bytes"] <= 512 * 1024 * 1024:
            raise ValueError("optimization requires exact byte and page bounds")
    return value


def object_root(spec, optimized_sha256):
    recipe = digest(publication.encode({"source_key": spec["source_key"],
        "source_revision": spec["source_revision"], "profile": NEW_PROFILE,
        "optimized_sha256": optimized_sha256}))[:16]
    source = spec["source_sha256"]
    return f"objects/{source[:2]}/{source}/{recipe}"


def mapping(path):
    return {"s": 2, "m": "p", "p": path, "b": shared.READER_ASSETS_BUCKET}


def _load_inputs(store):
    pointer, catalog = publication.current(store)
    if catalog.get("derived_pdf_redirects"):
        raise ValueError("CAJ optimization requires an audited base refresh while derived PDF redirects are active")
    derived_raw = store.read_bytes(shared.READER_ASSETS_BUCKET, DERIVED)
    derived = json.loads(derived_raw)
    if (derived.get("version") != 1 or derived.get("kind") != "pdf-derived-source-index"
            or not isinstance(derived.get("files"), list)):
        raise ValueError("invalid current derived source index")
    entries = {entry["key"]: entry for entry in derived["files"]}
    if len(entries) != len(derived["files"]):
        raise ValueError("duplicate current derived source keys")
    sidecar_raw = store.read_bytes(publication.ASSETS, SIDECAR)
    sidecar = json.loads(gzip.decompress(sidecar_raw))
    if sidecar.get("v") != 1 or not isinstance(sidecar.get("f"), dict):
        raise ValueError("invalid current Reader sidecar")
    pinned = publication.pinned_base(store, catalog, sidecar)
    return pointer, catalog, derived_raw, derived, entries, sidecar_raw, sidecar, pinned


def _verify_entry(spec, entry, catalog, sidecar, pinned):
    key, previous = spec["source_key"], spec["previous_pdf"]
    if key in catalog["files"]:
        raise ValueError("optimization must not replace a published v3 book or accepted text")
    if not entry:
        raise ValueError("optimization source is not in the derived PDF index")
    if (entry.get("source_revision") != spec["source_revision"]
            or entry.get("source_sha256") != spec["source_sha256"]
            or entry.get("source_extension") not in {"caj", "kdh"}):
        raise ValueError("CAJ source identity changed since optimization was planned")
    old = (entry.get("profile") in OLD_PROFILES
           and (entry.get("new_path") == previous["path"] or entry.get("path") == previous["path"])
           and entry.get("derived_sha256") == previous["sha256"]
           and entry.get("derived_bytes") == previous["bytes"])
    recorded = entry.get("previous_pdf") or {}
    already = (entry.get("profile") == NEW_PROFILE
               and recorded.get("path") == previous["path"]
               and recorded.get("sha256") == previous["sha256"]
               and recorded.get("bytes") == previous["bytes"])
    if not (old or already):
        raise ValueError("derived source changed since optimization was planned")
    return key, old, already


def build(spec, raw, workspace, optimize=None):
    if len(raw) != spec["previous_pdf"]["bytes"] or digest(raw) != spec["previous_pdf"]["sha256"]:
        raise ValueError("optimization previous PDF checksum mismatch")
    if optimize is None:
        optimize = _default_optimize
    optimized, verification = optimize(raw, workspace)
    if len(optimized) >= len(raw) or len(optimized) > 512 * 1024 * 1024:
        raise ValueError("optimization did not reduce PDF size within bounds")
    if "optimized_sha256" in spec and (
            len(optimized) != spec["optimized_bytes"] or digest(optimized) != spec["optimized_sha256"]):
        raise ValueError("rebuilt optimization differs from the accepted candidate")
    from pypdf import PdfReader
    before_pages = len(PdfReader(io.BytesIO(raw)).pages)
    after_pages = len(PdfReader(io.BytesIO(optimized)).pages)
    if before_pages != after_pages:
        raise ValueError("optimization changed page count")
    if "page_count" in spec and after_pages != spec["page_count"]:
        raise ValueError("optimization previous PDF page count changed")
    return optimized, verification


def _default_optimize(raw, workspace):
    workspace.mkdir(parents=True, exist_ok=True)
    source, target = workspace / "source.pdf", workspace / "document.pdf"
    source.write_bytes(raw)
    target.write_bytes(raw)
    convert_reader_assets.optimize_caj_pdf(target, workspace)
    optimized = target.read_bytes()
    from pypdf import PdfReader
    before = len(PdfReader(io.BytesIO(raw)).pages)
    after = len(PdfReader(io.BytesIO(optimized)).pages)
    if before != after:
        raise ValueError("optimization changed page count")
    return optimized, {"algorithm": "ghostscript-ebook-v1", "page_count": after,
                       "source_bytes": len(raw), "optimized_bytes": len(optimized)}


def _prepare_book(store, spec, number, entry, catalog, sidecar, pinned, workspace, optimize):
    key, old_profile, was_optimized = _verify_entry(spec, entry, catalog, sidecar, pinned)
    previous = spec["previous_pdf"]
    optimized, verification = build(spec, store.read_bytes(previous["bucket"], previous["path"]),
                                   workspace / str(number), optimize)
    root = object_root(spec, digest(optimized))
    path = root + "/document.pdf"
    manifest_path = root + "/derived-manifest.json"
    resource = publication.metadata(shared.READER_ASSETS_BUCKET, path, optimized)
    if was_optimized:
        if entry.get("new_path") != path or entry.get("derived_sha256") != resource["sha256"]:
            raise ValueError("optimized source identity changed since publication")
    elif not old_profile:
        raise ValueError("derived source changed since optimization was planned")
    allowed = [mapping(path), mapping(previous["path"])]
    for base in (sidecar, pinned):
        if base["f"].get(key) not in allowed:
            raise ValueError("optimized source has changed routing or separately published text")
    updated = {**entry, "key": key, "profile": NEW_PROFILE, "generation": NEW_PROFILE,
               "derived_sha256": resource["sha256"], "derived_bytes": resource["bytes"],
               "path": path, "new_path": path, "manifest_path": manifest_path,
               "bucket": shared.READER_ASSETS_BUCKET, "previous_pdf": {**previous, "role": "provenance"},
               "verification": verification}
    manifest = publication.encode({**updated, "version": 1, "kind": "pdf-derived-source"})
    return {"key": key, "root": root, "resource": resource, "bytes": optimized,
            "manifest_path": manifest_path, "manifest_bytes": manifest, "entry": updated}


def _report(apply, prepared):
    return {"applied": apply, "books": [{"source_key": book["key"], "pdf": book["resource"],
        "verification": book["entry"]["verification"]} for book in prepared]}


def _assert_inputs_unchanged(store, derived_raw, sidecar_raw, pointer):
    if (store.read_bytes(shared.READER_ASSETS_BUCKET, DERIVED) != derived_raw
            or store.read_bytes(publication.ASSETS, SIDECAR) != sidecar_raw
            or publication.current(store)[0] != pointer):
        raise ValueError("optimization publication inputs changed during verification")


def _ensure_protection(store, specs, prepared):
    identity = digest(publication.encode(specs))[:32]
    path = f"reader-index/processing/caj-optimize-{identity}.json"
    resources = [{"bucket": shared.READER_ASSETS_BUCKET, "root": book["root"]} for book in prepared]
    try:
        record = json.loads(store.read_bytes(publication.ASSETS, path))
        if record.get("resources") != resources or record.get("operation") != "caj-pdf-optimize":
            raise ValueError("optimization protection root identity mismatch")
    except FileNotFoundError:
        record = reader_lifecycle.processing_record(resources, "caj-pdf-optimize", {
            "repository": os.environ.get("GITHUB_REPOSITORY", ""),
            "run_id": os.environ.get("GITHUB_RUN_ID", "")})
        store.put_bytes(publication.ASSETS, path, publication.encode(record))
    return path, record


def _write_prepared_objects(store, prepared):
    for book in prepared:
        publication.immutable_put(store, shared.READER_ASSETS_BUCKET, book["resource"]["path"], book["bytes"])
        publication.immutable_put(store, shared.READER_ASSETS_BUCKET, book["manifest_path"], book["manifest_bytes"])


def _updated_indexes(derived, sidecar, prepared):
    updated_derived, updated_sidecar = copy.deepcopy(derived), copy.deepcopy(sidecar)
    replacements = {book["key"]: book["entry"] for book in prepared}
    updated_derived["files"] = [replacements.get(entry["key"], entry) for entry in derived["files"]]
    for book in prepared:
        updated_sidecar["f"][book["key"]] = mapping(book["resource"]["path"])
    return updated_derived, updated_sidecar


def _write_indexes(store, derived, sidecar, derived_raw, sidecar_raw):
    new_derived = publication.encode(derived)
    new_sidecar = gzip.compress(publication.encode(sidecar), mtime=0)
    for bucket, path, raw, prior in ((shared.READER_ASSETS_BUCKET, DERIVED, new_derived, derived_raw),
            (publication.ASSETS, SIDECAR, new_sidecar, sidecar_raw)):
        if raw != prior:
            store.put_bytes(bucket, path, raw)
        if store.read_bytes(bucket, path) != raw:
            raise ValueError("optimized index readback mismatch")


def _apply_prepared(store, specs, prepared, report, pointer, catalog, derived_raw, derived, sidecar_raw, sidecar):
    _assert_inputs_unchanged(store, derived_raw, sidecar_raw, pointer)
    protection_path, record = _ensure_protection(store, specs, prepared)
    _write_prepared_objects(store, prepared)
    updated_derived, updated_sidecar = _updated_indexes(derived, sidecar, prepared)
    _write_indexes(store, updated_derived, updated_sidecar, derived_raw, sidecar_raw)
    generation = publish_catalog(updated_sidecar, os.environ.get("HF_TOKEN"))
    unified = publication.unify(store, apply=True)
    if record.get("status") != "released":
        store.put_bytes(publication.ASSETS, protection_path, publication.encode(
            reader_lifecycle.release_processing(record, generation)))
    return {**report, "generation": unified["generation"], "v2_generation": generation,
            "processing_root": protection_path}


def run(store, options, workspace, *, apply=False, optimize=None):
    sources = options.get("sources")
    if not isinstance(sources, list) or not 1 <= len(sources) <= 32:
        raise ValueError("explicit bounded optimization sources required")
    specs = [source_spec(value) for value in sources]
    if len({spec["source_key"] for spec in specs}) != len(specs):
        raise ValueError("duplicate optimization source")
    if apply:
        publication.assert_writer(store)
    pointer, catalog, derived_raw, derived, entries, sidecar_raw, sidecar, pinned = _load_inputs(store)
    prepared = []
    for number, spec in enumerate(specs):
        prepared.append(_prepare_book(store, spec, number, entries.get(spec["source_key"], {}), catalog,
                                      sidecar, pinned, workspace, optimize or _default_optimize))
    report = _report(apply, prepared)
    if not apply:
        return report
    return _apply_prepared(store, specs, prepared, report, pointer, catalog, derived_raw, derived,
                           sidecar_raw, sidecar)
