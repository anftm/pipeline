#!/usr/bin/env python3
"""Build a deterministic queue for changed files requiring reader conversion."""

import argparse
import json
import os
from pathlib import Path

from huggingface_hub import HfApi
from huggingface_hub.errors import RepositoryNotFoundError

try:
    from .reader_assets import (
        EPUB_CHAPTER_PROFILE, MANIFEST_NAME, READER_ASSETS_BUCKET, READER_ASSETS_REPO,
        asset_key, bucket_conversion_contract, canonical_json,
        conversion_dependencies, decode_search_payload,
        empty_manifest, load_json, needs_epub_chapters, relative_path, reusable_object_key,
        source_conversion_contract, source_url, validate_manifest,
    )
    from .reader_bucket import INDEX_FILES, read_json as read_bucket_json
    from .reader_gc_graph import S3BucketStore
except ImportError:
    from reader_assets import (
        EPUB_CHAPTER_PROFILE, MANIFEST_NAME, READER_ASSETS_BUCKET, READER_ASSETS_REPO,
        asset_key, bucket_conversion_contract, canonical_json,
        conversion_dependencies, decode_search_payload,
        empty_manifest, load_json, needs_epub_chapters, relative_path, reusable_object_key,
        source_conversion_contract, source_url, validate_manifest,
    )
    from reader_bucket import INDEX_FILES, read_json as read_bucket_json
    from reader_gc_graph import S3BucketStore

try:
    from . import shared
except ImportError:
    import shared


def remote_manifest(api: HfApi, repo_id: str) -> dict:
    if type(api).__name__ == "HfApi":
        try:
            return validate_manifest(read_bucket_json(INDEX_FILES["manifest"], os.environ.get("HF_TOKEN")))
        except (FileNotFoundError, OSError, ValueError) as error:
            raise RuntimeError("Reader bucket manifest is unavailable; refusing to scan against a stale dataset manifest") from error
    try:
        if not api.file_exists(repo_id=repo_id, repo_type="dataset", filename=MANIFEST_NAME):
            return empty_manifest()
    except RepositoryNotFoundError:
        return empty_manifest()
    path = api.hf_hub_download(repo_id=repo_id, repo_type="dataset", filename=MANIFEST_NAME)
    return validate_manifest(load_json(Path(path)))


def shard_for_key(key: str, shard_count: int) -> int:
    return shared.hash_for_key(key, shard_count)


def _html_resource_path(extension, path):
    return extension in {"htm", "html"} and any(
        part.lower().endswith((".files", "_files")) for part in path.split("/")
    )


def _matches_source(repo, extension, source_repo, source_extension):
    return not ((repo and source_repo != repo) or (extension and source_extension != extension))


def _record_contract(record, source_repo, path, extension, bucket_migrate):
    contract = bucket_conversion_contract if bucket_migrate else source_conversion_contract
    return contract(source_repo, path, extension, int(record.get("Size") or 0))


def bucket_paths_to_check(records, manifest, *, repo="", extension="", exact_path="") -> set[str]:
    """Collect existing mappings that would otherwise be skipped as ready."""
    paths = set()
    files = manifest.get("files", {})
    extension = extension.lower().lstrip(".")
    for record in records:
        source_repo = str(record.get("Repo") or "")
        ext = str(record.get("Extension") or "").lower().lstrip(".")
        if not _matches_source(repo, extension, source_repo, ext):
            continue
        path = relative_path(record)
        if exact_path and path != exact_path:
            continue
        if _html_resource_path(ext, path):
            continue
        if bucket_conversion_contract(source_repo, path, ext, int(record.get("Size") or 0)) is None:
            continue
        existing = files.get(asset_key(source_repo, path), {})
        if (existing.get("status") != "ready" or existing.get("bucket") != READER_ASSETS_BUCKET):
            continue
        paths.update(_mapping_paths(existing))
    return paths


def _mapping_paths(existing):
    return [existing[field] for field in ("path", "chapter_manifest")
            if isinstance(existing.get(field), str)]


def _bucket_mapping_present(existing, bucket_objects):
    chapter_path = existing.get("chapter_manifest") if isinstance(existing, dict) else None
    chapter_bucket_path_missing_prefix = (
        existing.get("chapter_bucket") == READER_ASSETS_BUCKET
        and isinstance(chapter_path, str)
        and not chapter_path.startswith("ebook-chapters/")
    )
    object_present = bucket_objects is None or existing.get("path") in bucket_objects
    chapter_manifest_present = (
        not existing.get("chapter_manifest") or bucket_objects is None
        or existing.get("chapter_manifest") in bucket_objects
    )
    return object_present and chapter_manifest_present and not chapter_bucket_path_missing_prefix


def _ready_dataset_mapping_reusable(existing, record, extension, contract, revision, retry_failed):
    profile, reader_mode, _ = contract
    # Source revisions are repository-wide and the metadata feed has no file digest.
    retryable_update = (retry_failed and existing.get("failed_source_revision") == revision
                        and existing.get("failed_profile") == profile)
    missing_chapters = (
        needs_epub_chapters(extension, reader_mode, int(record.get("Size") or 0))
        and (existing.get("chapter_bundle_profile") != EPUB_CHAPTER_PROFILE
             or not existing.get("chapter_manifest") or existing.get("chapter_bundle_error"))
    )
    return not retryable_update and not missing_chapters


def _ready_mapping_reusable(existing, record, extension, contract, revision, *,
                            bucket_migrate, bucket_present, retry_failed, force):
    profile, reader_mode, output_name = contract
    if bucket_migrate and not force and _ready_bucket_mapping(existing, profile, bucket_present):
        return True
    manual = str(existing.get("profile") or "").startswith("manual-")
    if force or existing.get("status") != "ready":
        return False
    if manual:
        return True
    if existing.get("profile") != profile:
        return False
    if not bucket_migrate:
        return _ready_dataset_mapping_reusable(existing, record, extension, contract, revision, retry_failed)
    return _legacy_pdf_mapping(existing, reader_mode, output_name)


def _ready_bucket_mapping(existing, profile, bucket_present):
    return (existing.get("status") == "ready" and existing.get("bucket") == READER_ASSETS_BUCKET
            and existing.get("profile") == profile and bucket_present)


def _legacy_pdf_mapping(existing, reader_mode, output_name):
    return (reader_mode == "pdf" and output_name != "page-manifest.json"
            and existing.get("bucket") in {None, ""})


def _failed_mapping_skipped(existing, profile, revision, *, bucket_migrate, force, retry_failed):
    if (not bucket_migrate and not force and existing.get("status") == "failed"
            and existing.get("profile") == profile and not retry_failed):
        return True
    failed_current = (existing.get("failed_source_revision") == revision
                      and existing.get("failed_profile") == profile)
    return not bucket_migrate and not force and failed_current and not retry_failed


def _conversion_source(record, revisions, *, repo, extension, exact_path, bucket_migrate):
    source_repo = str(record.get("Repo") or "")
    ext = str(record.get("Extension") or "").lower().lstrip(".")
    if not _matches_source(repo, extension, source_repo, ext):
        return None
    # PDF page/OCR assets have a separate page-stream publisher.
    if bucket_migrate and ext == "pdf":
        return None
    path = relative_path(record)
    if _html_resource_path(ext, path):
        return None
    contract = _record_contract(record, source_repo, path, ext, bucket_migrate)
    if contract is None:
        return None
    revision = str(revisions.get(source_repo) or "")
    if not revision:
        return None
    if exact_path and path != exact_path:
        return None
    return source_repo, ext, path, contract, revision


def build_queue(records, revisions, manifest, *, repo="", extension="", exact_path="", limit=0,
                  retry_failed=False, force=False, bucket_migrate=False,
                  bucket_objects=None, shard_count=1, shard_index=0) -> list[dict]:
    if shard_count < 1 or not 0 <= shard_index < shard_count:
        raise ValueError("invalid reader asset shard")
    selected = []
    extension = extension.lower().lstrip(".")
    files = manifest.get("files", {})
    for record in records:
        source = _conversion_source(record, revisions, repo=repo, extension=extension,
                                    exact_path=exact_path, bucket_migrate=bucket_migrate)
        if source is None:
            continue
        source_repo, ext, path, contract, revision = source
        key = asset_key(source_repo, path)
        if shard_for_key(key, shard_count) != shard_index:
            continue
        profile, reader_mode, output_name = contract
        existing = files.get(key, {})
        bucket_present = _bucket_mapping_present(existing, bucket_objects)
        if _ready_mapping_reusable(existing, record, ext, contract, revision,
                                   bucket_migrate=bucket_migrate, bucket_present=bucket_present,
                                   retry_failed=retry_failed, force=force):
            continue
        if _failed_mapping_skipped(existing, profile, revision, bucket_migrate=bucket_migrate,
                                   force=force, retry_failed=retry_failed):
            continue
        item = {
            "key": key, "repo": source_repo, "path": path, "extension": ext,
            "source_revision": revision, "source_bytes": record.get("Size") or 0,
            "source_url": source_url(source_repo, revision, path), "profile": profile,
            "reader_mode": reader_mode, "output_name": output_name,
            "conversion_dependencies": conversion_dependencies(ext, reader_mode),
        }
        selected.append(item)
    priority = {"pdf": 9, "tif": 0, "tiff": 0, "epub": 1, "mobi": 1, "azw3": 1, "fb2": 1, "odt": 1, "rtf": 1, "chm": 1,
                  "doc": 3, "docx": 3, "htm": 3, "html": 3, "txt": 3, "md": 3, "markdown": 3,
                   "jpg": 3, "jpeg": 3, "png": 3, "bmp": 3, "webp": 3,
                   "vcf": 3, "ini": 3, "caj": 3, "kdh": 3, "nh": 3, "pdz": 3,
                 "ppt": 3, "pptx": 3, "pps": 3, "odp": 3, "xls": 3, "xlsx": 3, "csv": 3, "ods": 3, "wps": 3,
                 "mht": 3, "mhtml": 3, "ps": 3,
                  "ape": 3, "wma": 3, "amr": 3, "aac": 3, "asx": 4, "asf": 4,
                  "mp3": 3, "wav": 3, "m4a": 3, "flac": 3, "mpga": 3,
                  "flv": 4, "f4v": 4, "rm": 4, "rmvb": 4, "mkv": 4, "avi": 4,
                  "mpg": 4, "mpeg": 4, "mts": 4, "ts": 4, "wmv": 4, "mp4": 4, "mov": 4, "swf": 4}
    selected.sort(key=lambda item: (priority[item["extension"]], item["repo"], item["path"]))
    return selected[:limit] if limit > 0 else selected


def active_keys(records, *, bucket_migrate=False) -> list[str]:
    keys = []
    for record in records:
        repo = str(record.get("Repo") or "")
        extension = str(record.get("Extension") or "").lower().lstrip(".")
        path = relative_path(record)
        if _html_resource_path(extension, path):
            continue
        contract = _record_contract(record, repo, path, extension, bucket_migrate)
        # Retiring the DjVu converter must not retire still-active legacy
        # mappings during an authoritative generic publication. Native
        # replacement and reference-safe retirement are separate operations.
        if contract is not None or extension == "djvu":
            keys.append(asset_key(repo, path))
    return sorted(set(keys))


def _has_reusable_object(entry):
    return (entry.get("status", "ready") == "ready" and entry.get("source_sha256")
            and entry.get("path") and entry.get("sha256")
            and isinstance(entry.get("bytes"), int) and entry["bytes"] > 0
            and entry.get("reader_mode"))


def reusable_objects(manifest: dict) -> dict:
    objects = {}
    entries = list(manifest.get("files", {}).items())
    entries.extend(("", entry) for entry in manifest.get("orphans", {}).values())
    for key, entry in entries:
        if not _has_reusable_object(entry):
            continue
        extension = entry.get("source_extension", "")
        if not key and extension in {"htm", "html"}:
            continue
        identity = reusable_object_key(
            entry["source_sha256"], entry.get("profile", ""), extension=extension,
            source_revision=entry.get("source_revision", ""), key=key,
        )
        objects[identity] = {
            field: entry[field]
            for field in ("path", "bytes", "sha256", "reader_mode") if field in entry
        }
    return dict(sorted(objects.items()))


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--search-data", type=Path, default=Path("output/search_data.json"))
    parser.add_argument("--revisions", type=Path, default=Path("state/commits.json"))
    parser.add_argument("--output", type=Path, default=Path("output/reader-assets/queue.json"))
    parser.add_argument("--repo", default="")
    parser.add_argument("--extension", default="")
    parser.add_argument("--path", default="")
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--retry-failed", action="store_true")
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--bucket-migrate", action="store_true")
    parser.add_argument("--clean-rebuild", action="store_true",
                        help="rebuild the complete non-PDF snapshot and publish it authoritatively")
    parser.add_argument("--shard-count", type=int, default=1)
    parser.add_argument("--shard-index", type=int, default=0)
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--assets-repo", default=os.environ.get("READER_ASSETS_REPO", READER_ASSETS_REPO))
    return parser.parse_args()


def _verified_bucket_objects(records, manifest, args):
    # Verify only current mappings; unrelated bucket objects do not affect the queue.
    paths = bucket_paths_to_check(records, manifest, repo=args.repo,
                                  extension=args.extension, exact_path=args.path)
    store = S3BucketStore()
    bucket_objects = store.existing_files(READER_ASSETS_BUCKET, paths)
    manifest_references = store.manifest_references(READER_ASSETS_BUCKET, bucket_objects)
    dependencies = set().union(*manifest_references.values()) if manifest_references else set()
    present_dependencies = store.existing_files(READER_ASSETS_BUCKET, dependencies)
    for manifest_path, required in manifest_references.items():
        if not required.issubset(present_dependencies):
            bucket_objects.discard(manifest_path)
    return bucket_objects


def _validate_scan_args(args):
    if args.limit < 0:
        raise ValueError("limit must be non-negative")
    if args.clean_rebuild and (args.repo or args.extension or args.path):
        raise ValueError("clean rebuild cannot be combined with a scoped filter")
    if args.shard_count < 1 or not 0 <= args.shard_index < args.shard_count:
        raise ValueError("invalid reader asset shard")


def main() -> int:
    args = parse_args()
    _validate_scan_args(args)
    records = decode_search_payload(load_json(args.search_data))
    revisions = load_json(args.revisions)
    if args.manifest:
        manifest = validate_manifest(load_json(args.manifest))
    else:
        manifest = remote_manifest(HfApi(token=os.environ.get("HF_TOKEN") or None), args.assets_repo)
    bucket_objects = _verified_bucket_objects(records, manifest, args) if args.bucket_migrate else None
    queue = build_queue(records, revisions, manifest, repo=args.repo, extension=args.extension, exact_path=args.path,
                        limit=args.limit, retry_failed=args.retry_failed,
                        force=args.force or args.clean_rebuild,
                        bucket_migrate=args.bucket_migrate,
                         bucket_objects=bucket_objects,
                         shard_count=args.shard_count, shard_index=args.shard_index)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    current_keys = active_keys(records, bucket_migrate=args.bucket_migrate)
    args.output.write_bytes(canonical_json({
        "version": 1,
        "items": queue,
        "active_keys": current_keys,
        "stale_keys": sorted(set(manifest.get("files", {})) - set(current_keys)),
        "objects": reusable_objects(manifest),
        "force_rebuild": bool(args.force or args.clean_rebuild),
        "authoritative_snapshot": bool(args.clean_rebuild) or not bool(args.repo or args.extension or args.path or args.bucket_migrate),
        "bucket_migration": bool(args.bucket_migrate),
    }, pretty=True))
    print(f"queued {len(queue)} reader asset conversion(s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
