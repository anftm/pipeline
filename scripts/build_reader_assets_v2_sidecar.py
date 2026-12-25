#!/usr/bin/env python3
"""Build the new-only compact Reader sidecar from v2 canonical indexes."""

from __future__ import annotations

import argparse
import concurrent.futures
import gzip
import io
import json
import os
import tempfile
from pathlib import Path

from huggingface_hub import HfFileSystem, batch_bucket_files

try:
    from . import shared
    from . import reader_image_avif, reader_lifecycle
    from .reader_bucket import publish_catalog, read_json as read_bucket_json
except ImportError:
    import shared
    import reader_image_avif, reader_lifecycle
    from reader_bucket import publish_catalog, read_json as read_bucket_json


ASSETS_BUCKET = "vomebook/reader-assets-v2"
# Legacy derived PDFs now live in the canonical Reader bucket.
PDF_BUCKET = ASSETS_BUCKET
SIDECAR_PATH = "reader-index/reader_assets.json.gz"
EBOOK_EXTENSIONS = ("epub", "mobi", "azw3", "fb2", "chm")


def arguments():
    parser = argparse.ArgumentParser()
    parser.add_argument("--assets-bucket", default=ASSETS_BUCKET)
    parser.add_argument("--pdf-bucket", default=PDF_BUCKET)
    parser.add_argument("--derived-manifest", default="reader-index/derived_pdf_manifest.json")
    parser.add_argument("--render-manifest", default="reader-index/pdf_render_manifest.json")
    parser.add_argument("--ocr-manifest", default="reader-index/pdf_ocr_manifest.json")
    parser.add_argument("--output", type=Path, default=Path("output/reader_assets_v2.json.gz"))
    parser.add_argument("--apply", action="store_true")
    return parser.parse_args()


class _BucketStoreFS:
    """Read bucket objects through S3 when its credentials are present."""

    def __init__(self, store):
        self._store = store

    @classmethod
    def from_environment(cls):
        if not (os.environ.get("HF_S3_ACCESS_KEY_ID")
                and os.environ.get("HF_S3_SECRET_ACCESS_KEY")):
            return None
        try:
            from .reader_bucket_store import S3BucketStore
        except ImportError:
            from reader_bucket_store import S3BucketStore
        return cls(S3BucketStore())

    def open(self, url, mode="rb"):
        if mode != "rb" or not isinstance(url, str) or not url.startswith("hf://buckets/"):
            raise ValueError("invalid bucket URL")
        parts = url[len("hf://buckets/"):].split("/", 2)
        if len(parts) != 3 or not all(parts):
            raise ValueError("invalid bucket URL")
        bucket = f"{parts[0]}/{parts[1]}"
        return io.BytesIO(self._store.read_bytes(bucket, parts[2]))

    def read_bucket_json(self, bucket, path):
        return json.loads(self._store.read_bytes(bucket, path).decode("utf-8"))


def read_json(fs, bucket: str, path: str) -> dict:
    with fs.open(f"hf://buckets/{bucket}/{path}", "rb") as stream:
        value = json.loads(stream.read().decode("utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"invalid index: {bucket}/{path}")
    return value


def add_index(files: dict, payload: dict, mode_for: dict[str, str], bucket: str,
              *, chapters: bool = False) -> None:
    for entry in payload.get("files", []):
        if not isinstance(entry, dict) or not entry.get("key"):
            continue
        extension = str(entry.get("extension") or entry.get("source_extension") or "").lower()
        mode = mode_for.get(extension)
        if not mode:
            continue
        path = entry.get("manifest") if chapters else entry.get("object")
        if not isinstance(path, str):
            continue
        files[entry["key"]] = _compact_asset(entry, mode, path, bucket, chapters)


def _compact_asset(entry, mode, path, bucket, chapters):
    if mode == "d" and path.endswith("/document.html"):
        mode = "h"
    compact = {"s": 2, "m": mode, "p": path, "b": bucket}
    if chapters:
        compact.update({"c": path, "cb": bucket})
        if entry.get("fallback"):
            compact["f"] = entry["fallback"]
    return compact


def add_pdf_streams(files: dict, payload: dict, bucket: str) -> None:
    # Document images are historical; the v3 primary-document projection is
    # built separately. Never re-advertise a stale document image route.
    return None


RELEASE_PUBLISH_WORKERS = 32
RELEASE_PUBLISH_WORKERS_MAX = 64


def _release_publish_workers() -> int:
    raw = os.environ.get("READER_SIDECAR_RELEASE_WORKERS", str(RELEASE_PUBLISH_WORKERS))
    try:
        workers = int(raw)
    except (TypeError, ValueError):
        raise ValueError("READER_SIDECAR_RELEASE_WORKERS must be an integer") from None
    if not 1 <= workers <= RELEASE_PUBLISH_WORKERS_MAX:
        raise ValueError("READER_SIDECAR_RELEASE_WORKERS must be between 1 and 64")
    return workers


def _publish_handoff_updates(updates: dict, publish) -> None:
    """Write independent CAS-protected handoffs concurrently within a bounded pool."""
    items = list(updates.items())
    if not items:
        return
    workers = min(_release_publish_workers(), len(items))
    if workers == 1:
        for path, record in items:
            publish(path, record)
        return
    pool = concurrent.futures.ThreadPoolExecutor(
        max_workers=workers, thread_name_prefix="reader-handoff")
    try:
        futures = [pool.submit(publish, path, record) for path, record in items]
        for future in concurrent.futures.as_completed(futures):
            future.result()
    except BaseException:
        pool.shutdown(wait=True, cancel_futures=True)
        raise
    else:
        pool.shutdown(wait=True)


def release_processing_roots(indexes: list[dict], generation: str, read, publish, retired=None,
                             absent=frozenset(), retired_many=None) -> int:
    """Release only newly handed-off roots; retained released roots are read-only."""
    results = [entry for payload in indexes for entry in payload.get("files", [])
               if isinstance(entry, dict)]
    updates = reader_lifecycle.processing_handoffs(results, generation, read, retired=retired,
                                                   absent=absent, retired_many=retired_many,
                                                   workers=8)
    _publish_handoff_updates(updates, publish)
    return sum(path.startswith('reader-index/processing/') for path in updates)


def historical_processing_guard(indexes, new_sidecar, store, client):
    """Prove recorded retirements and both live consumer projections, read-only.

    Fresh listings and old collector evidence classify potential missing records.
    A path that appears on the handoff recheck must be read normally. Only an
    exact collector receipt can explain an absence. Nothing is recreated, deleted
    or changed in the original indexes or historical processing records.
    """
    try:
        from . import publish_reader_v3 as publication, reader_retired_processing as history
    except ImportError:
        import publish_reader_v3 as publication
        import reader_retired_processing as history
    owners = _processing_owners(indexes)
    # S3 is the authoritative current-bucket object view used by the collector.
    present = store.list_files(ASSETS_BUCKET, ('reader-index/processing/',))
    missing = set(owners) - present
    if not missing:
        return None, {'missing': 0, 'verified_retirements': 0}, set()
    proofs = _retirement_receipts(store, history, missing)
    pointer, before = _accepted_processing_projection(store, client, publication)
    counts, overrides = _verify_missing_processing(history, owners, proofs, missing, before, new_sidecar)

    def recovered_record(path, current_owners):
        if path not in missing or current_owners != owners[path]:
            raise FileNotFoundError('unverified or newly missing processing root: ' + path)
        for entry in current_owners:
            if path in overrides:
                history.verify_owner_identity(path, entry, proofs[path].rows[path], overrides[path]['resources'])
                reader_lifecycle.validate_processing_handoff(overrides[path], entry)
            else:
                proofs[path].verify_owner(path, entry, before, new_sidecar)
        return overrides.get(path)

    return recovered_record, {'missing': len(missing), 'verified_retirements': len(missing) - len(overrides),
                             'evidence': counts, 'v3_generation': pointer['generation']}, missing


def _processing_owners(indexes):
    owners = {}
    for payload in indexes:
        for entry in payload.get('files', []):
            if not isinstance(entry, dict):
                continue
            paths = entry.get('processing_roots', [])
            if not isinstance(paths, list):
                raise ValueError('invalid processing root list')
            for path in paths:
                _validate_processing_root_path(path)
                owners.setdefault(path, []).append(entry)
    return owners


def _validate_processing_root_path(path):
    if (not isinstance(path, str) or not path.startswith('reader-index/processing/')
            or any(part in {'', '.', '..'} for part in path.split('/'))):
        raise ValueError('invalid processing root path')


def _retirement_receipts(store, history, missing):
    proofs = {}
    # Deterministic names can be reused by later uploads. Prefer the latest
    # explicitly registered deletion; never retry an older proof on failure.
    for identity in reversed(history.RECEIPT_REGISTRY):
        receipt = history.VerifiedReceipt(store.read_bytes(ASSETS_BUCKET, identity.path), identity)
        for path in (missing - proofs.keys()) & receipt.rows.keys():
            proofs[path] = receipt
        if missing <= proofs.keys():
            break
    if not missing <= proofs.keys():
        raise ValueError('missing processing roots lack exact historical retirement evidence')
    return proofs


def _accepted_processing_projection(store, client, publication):
    pointer, catalog = publication.current(store)
    if not pointer or not catalog.get('base_sidecar'):
        raise ValueError('historical processing proof requires a pinned Reader generation')
    before = publication.project_sidecar(publication.pinned_base(store, catalog, {}), catalog)
    reports = {site: publication.observe_consumer(store, site, client) for site in ('hf', 'pages')}
    if any(report.get('generation') != pointer.get('generation')
           or report.get('projection_verified') is not True for report in reports.values()):
        raise ValueError('historical processing proof needs both deployed Reader projections')
    if publication.current(store)[0] != pointer:
        raise ValueError('Reader generation changed while checking historical processing')
    return pointer, before


def _verify_missing_processing(history, owners, proofs, missing, before, new_sidecar):
    counts = {}
    overrides = {}
    for path in sorted(missing):
        proof = proofs[path]
        for entry in owners[path]:
            try:
                evidence = proof.verify_owner(path, entry, before, new_sidecar)
            except ValueError:
                if not proof.identity.legacy:
                    raise
                record = _archived_processing_owner(history, proof, path, entry)
                if path in overrides and overrides[path] != record:
                    raise ValueError('conflicting historical processing original records')
                overrides[path] = record
                evidence = 'archived-protection-preserved'
            counts[evidence] = counts.get(evidence, 0) + 1
    return counts, overrides


def _archived_processing_owner(history, proof, path, entry):
    # A producer may have protected a resource now absent from the projection.
    # Keep the verified original record as virtual protection for this handoff.
    import base64
    row = proof.rows[path]
    try:
        raw = base64.b64decode(row['supersession']['original_record_base64'], validate=True)
        record = json.loads(raw)
    except (KeyError, TypeError, ValueError):
        raise ValueError('missing processing owner has no original record for safe handoff') from None
    proof.validate_archived_record(path, record, raw)
    history.verify_owner_identity(path, entry, row, record['resources'])
    reader_lifecycle.validate_processing_handoff(record, entry)
    return record


def ebook_chapter_indexes(assets_bucket: str) -> list[tuple[str, str]]:
    """Return every canonical ebook chapter index that can own upload roots."""
    return [(assets_bucket, f"chapters/ebook/{extension}/index.json")
            for extension in EBOOK_EXTENSIONS]


def stream_processing_indexes(assets_bucket: str) -> list[tuple[str, str]]:
    return [(assets_bucket, f"documents/{family}/{extension}/index.json")
            for family, extensions in (("web", ("html", "htm", "mht", "mhtml")),
                                       ("spreadsheet", ("xls", "xlsx", "csv", "ods")))
            for extension in extensions] + [(assets_bucket, f"media/{kind}/index.json")
                                           for kind in ("audio", "video", "swf")] + [
                                               (assets_bucket, 'pages/image/index-v2.json')]


def static_pdf_processing_indexes(assets_bucket: str) -> list[tuple[str, str]]:
    """Canonical source indexes whose conversion uploads have protected roots."""
    return [(assets_bucket, f"documents/pdf/{extension}/index.json")
            for extension in ("ppt", "pptx", "pps", "wps", "ps", "caj", "kdh", "nh", "pdz")]


def _add_text_indexes(files, fs, assets_bucket):
    for extension, mode in (("txt", "t"), ("md", "k"), ("markdown", "k"), ("vcf", "t"), ("ini", "t")):
        payload = read_json(fs, assets_bucket, "documents/text/index.json")
        if extension == "md":
            selected = [x for x in payload.get("files", []) if x.get("extension") in {"md", "markdown"}]
            add_index(files, {"files": selected}, {"md": mode, "markdown": mode}, assets_bucket)
        else:
            selected = [x for x in payload.get("files", []) if x.get("extension") == extension]
            add_index(files, {"files": selected}, {extension: mode}, assets_bucket)


def _add_format_indexes(files, fs, bucket, prefix, modes, *, optional=False, chapters=False):
    for extension, mode in modes.items():
        try:
            payload = read_json(fs, bucket, f"{prefix}/{extension}/index.json")
        except FileNotFoundError:
            if not optional:
                raise
            continue
        add_index(files, payload, {extension: mode}, bucket, chapters=chapters)


def _read_image_indexes(fs, assets_bucket):
    old_image_payload = None
    try:
        old_image_payload = read_json(fs, assets_bucket, "pages/image/index.json")
    except FileNotFoundError:
        pass
    try:
        image_payload = read_json(fs, assets_bucket, "pages/image/index-v2.json")
    except FileNotFoundError:
        # Transitional only: the v2 index is built by a full image rebuild. Until
        # it exists, keep serving the old page-stream index so other format
        # publishes do not remove every image from the sidecar.
        if old_image_payload is None:
            raise
        image_payload = old_image_payload
    return image_payload, old_image_payload


def _add_image_index(files, image_payload, assets_bucket):
    for entry in image_payload.get("files", []):
        if not isinstance(entry, dict) or not entry.get("key"):
            continue
        if reader_image_avif.is_avif_entry(entry):
            files[entry['key']] = reader_image_avif.avif_route(entry, assets_bucket)
            continue
        path = entry.get("path") if entry.get("mode") == "image" else None
        if not isinstance(path, str):
            path = entry.get("manifest")
        if isinstance(path, str):
            files[entry["key"]] = {"s": 2, "m": "i", "p": path, "b": assets_bucket}


def _add_legacy_tiff_index(files, old_image_payload, assets_bucket):
    # Legacy TIF/TIFF PDF conversions are still indexed until the image rebuild
    # replaces every one of them with a single image or an image-page-stream.
    # Image entries are written above, so they always win for the same key.
    if old_image_payload is not None:
        for entry in old_image_payload.get("files", []):
            if not isinstance(entry, dict) or not entry.get("key") or entry["key"] in files:
                continue
            if str(entry.get("extension") or "").lower() not in {"tif", "tiff"}:
                continue
            manifest = entry.get("manifest")
            if isinstance(manifest, str):
                files[entry["key"]] = {"s": 2, "m": "i", "p": manifest, "b": assets_bucket}


def _add_media_indexes(files, fs, assets_bucket):
    for kind, mode in (("audio", "a"), ("video", "v"), ("swf", "f")):
        payload = read_json(fs, assets_bucket, f"media/{kind}/index.json")
        for entry in payload.get("files", []):
            if not isinstance(entry, dict) or not entry.get("key"):
                continue
            object_path = entry.get("object")
            if isinstance(object_path, str):
                actual_mode = {"audio": "a", "video": "v", "swf": "f"}.get(entry.get("mode"), mode)
                files[entry["key"]] = {"s": 2, "m": actual_mode, "p": object_path, "b": assets_bucket}

def _add_derived_index(files, derived, pdf_bucket):
    for entry in derived.get("files", []):
        if not isinstance(entry, dict) or not entry.get("key") or not entry.get("new_path"):
            continue
        if entry["key"] not in files:
            files[entry["key"]] = {"s": 2, "m": "p", "p": entry["new_path"], "b": pdf_bucket}


def build(fs: HfFileSystem, assets_bucket: str, pdf_bucket: str, derived_path: str,
          render_path: str, ocr_path: str) -> dict:
    files = {}
    _add_text_indexes(files, fs, assets_bucket)
    _add_format_indexes(files, fs, assets_bucket, "documents/web",
                        dict.fromkeys(("html", "htm", "mht", "mhtml"), "h"), optional=True)
    _add_format_indexes(files, fs, assets_bucket, "documents/office",
                        {"doc": "d", "docx": "d", "odt": "h", "rtf": "h"})
    _add_format_indexes(files, fs, assets_bucket, "documents/spreadsheet",
                        dict.fromkeys(("xls", "xlsx", "csv", "ods"), "h"), optional=True)
    _add_format_indexes(files, fs, assets_bucket, "documents/pdf",
                        dict.fromkeys(("ppt", "pptx", "pps", "wps", "ps", "caj", "kdh", "nh", "pdz",
                                       "tif", "tiff"), "p"), optional=True)
    _add_format_indexes(files, fs, assets_bucket, "chapters/ebook",
                        dict.fromkeys(EBOOK_EXTENSIONS, "e"), chapters=True)
    image_payload, old_image_payload = _read_image_indexes(fs, assets_bucket)
    _add_image_index(files, image_payload, assets_bucket)
    _add_legacy_tiff_index(files, old_image_payload, assets_bucket)
    _add_media_indexes(files, fs, assets_bucket)
    _add_derived_index(files, read_json(fs, pdf_bucket, derived_path), pdf_bucket)
    return {"v": 1, "f": dict(sorted(files.items()))}


def main() -> int:
    args = arguments()
    token = os.environ.get("HF_TOKEN")
    if not token:
        raise RuntimeError("HF_TOKEN is required")
    fs = _BucketStoreFS.from_environment() or HfFileSystem(token=token)
    index = build(fs, args.assets_bucket, args.pdf_bucket, args.derived_manifest,
                  args.render_manifest, args.ocr_manifest)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    payload = gzip.compress(json.dumps(index, ensure_ascii=False, sort_keys=True,
                                      separators=(",", ":")).encode(), compresslevel=9, mtime=0)
    args.output.write_bytes(payload)
    print(f"mappings={len(index['f'])} bytes={len(payload)} output={args.output}")
    if args.apply:
        _publish_sidecar(args, fs, token, index)
    else:
        print("report-only; pass --apply to publish")
    return 0


def _verify_redirect_handoff(token):
    # Audit the existing copies before changing the sidecar; the central
    # publisher re-audits the exact redirect targets before promotion.
    try:
        from . import publish_reader_v3 as publication
        from .reader_bucket_store import HubBucketStore
    except ImportError:
        import publish_reader_v3 as publication
        from reader_bucket_store import HubBucketStore
    hub_store = HubBucketStore()
    try:
        from .reader_gc_stream import catalog_identity
    except ImportError:
        from reader_gc_stream import catalog_identity
    identity, _ = hub_store.read_graph_json(ASSETS_BUCKET, 'reader-index/reader_catalog.json', parser=catalog_identity)
    if identity.get('redirect_sidecar_pending'):
        raise RuntimeError('sidecar reconciliation is pending; sidecar handoff is blocked')
    _, current_catalog = publication.current(hub_store)
    if current_catalog.get('derived_pdf_redirects'):
        try:
            from . import reader_page_refresh as refresh
        except ImportError:
            import reader_page_refresh as refresh
        from huggingface_hub import HfApi
        refresh.prepare(hub_store, HfApi(token=token))


def _stable_processing_indexes(args, fs, token, index):
    indexes = []
    index_inputs = {}
    controls = [(args.pdf_bucket, args.derived_manifest),
                (args.assets_bucket, "documents/text/index.json"),
                *stream_processing_indexes(args.assets_bucket),
                *static_pdf_processing_indexes(args.assets_bucket),
                *ebook_chapter_indexes(args.assets_bucket)]
    def read_control(bucket, path):
        if isinstance(fs, _BucketStoreFS):
            return fs.read_bucket_json(bucket, path)
        return read_bucket_json(path, token, bucket=bucket)

    for bucket, path in controls:
        try:
            payload = read_control(bucket, path)
        except FileNotFoundError:
            continue
        indexes.append(payload)
        index_inputs[(bucket, path)] = payload
    # Never release a newer owner against an older sidecar snapshot. Even
    # under the shared writer lock, the independent readback fails on drift.
    rebuilt = build(fs, args.assets_bucket, args.pdf_bucket, args.derived_manifest,
                    args.render_manifest, args.ocr_manifest)
    if rebuilt != index:
        raise RuntimeError('canonical indexes changed while preparing sidecar handoff')
    for (bucket, path), original in index_inputs.items():
        if read_control(bucket, path) != original:
            raise RuntimeError('processing owner index changed while preparing sidecar handoff')
    return indexes


def _publish_sidecar(args, fs, token, index):
    _verify_redirect_handoff(token)
    import httpx
    try:
        from .reader_bucket_store import S3BucketStore
        from .reader_processing_cas import ProcessingWriter
    except ImportError:
        from reader_bucket_store import S3BucketStore
        from reader_processing_cas import ProcessingWriter
    if args.assets_bucket != ASSETS_BUCKET:
        raise ValueError('historical processing handoff requires the canonical Reader bucket')
    indexes = _stable_processing_indexes(args, fs, token, index)
    store = S3BucketStore()
    with httpx.Client(timeout=120, follow_redirects=True) as client:
        retired, evidence, previously_missing = historical_processing_guard(indexes, index, store, client)
    print('historical_processing=' + json.dumps(evidence, sort_keys=True), flush=True)
    batch_bucket_files(args.assets_bucket, add=[(str(args.output), SIDECAR_PATH)], token=token)
    generation = publish_catalog(index, token)
    # The canonical sidecar/catalog handoff must precede any root release.
    released = _release_published_roots(store, indexes, generation, retired, previously_missing, ProcessingWriter)
    print(f"published={args.assets_bucket}/{SIDECAR_PATH} catalog={generation} released_roots={released}")


def _release_published_roots(store, indexes, generation, retired, previously_missing, writer_factory):
    # Any root recreated since preflight is read and validated normally.
    present = store.list_files(ASSETS_BUCKET, ('reader-index/processing/',))
    absent = previously_missing - present
    writer = writer_factory(store)

    def recheck_absent(paths, owners):
        if not paths:
            return {}
        current = store.list_files(ASSETS_BUCKET, ('reader-index/processing/',))
        if paths & current:
            raise RuntimeError('historically absent processing root appeared during handoff')
        recovered = {}
        for path in sorted(paths):
            record = retired(path, owners[path])
            if record is not None:
                recovered[path] = record
        return recovered

    return release_processing_roots(
        indexes, generation, writer.read, writer.publish, retired=retired, absent=absent,
        retired_many=recheck_absent)


if __name__ == "__main__":
    raise SystemExit(main())
