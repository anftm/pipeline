#!/usr/bin/env python3
"""Build and publish incremental native text Reader streams."""

from __future__ import annotations

import argparse
import codecs
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
import posixpath
import re
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

try:
    from .markdown_resources import MAX_IMAGE_BYTES, MarkdownResourceError, embed_markdown_images
    from .reader_assets import (decode_search_payload, expected_native_text_profile,
                                is_native_text_extension, relative_path, source_url,
                                valid_native_direct_checkpoint)
    from .shared import batch_bucket_files_with_retry
    from .reader_bucket import read_bytes, read_json
    from .reader_lifecycle import processing_record
    from .text_encoding import PROFILE, REVIEWED_SOURCE_REPAIRS, normalize_utf8
    from .reader_stream_index import (matching_relocation, matching_retired_keys,
                                      relocated_entry, retired_index_keys,
                                      source_change_metadata)
except ImportError:
    from markdown_resources import MAX_IMAGE_BYTES, MarkdownResourceError, embed_markdown_images
    from reader_assets import (decode_search_payload, expected_native_text_profile,
                               is_native_text_extension, relative_path, source_url,
                               valid_native_direct_checkpoint)
    from shared import batch_bucket_files_with_retry
    from reader_bucket import read_bytes, read_json
    from reader_lifecycle import processing_record
    from text_encoding import PROFILE, REVIEWED_SOURCE_REPAIRS, normalize_utf8
    from reader_stream_index import (matching_relocation, matching_retired_keys,
                                     relocated_entry, retired_index_keys,
                                     source_change_metadata)


TARGET_BUCKET = "vomebook/reader-assets-v2"
ROOT = "documents/text"
SUPPORTED_EXTENSIONS = {"txt", "md", "markdown", "vcf", "ini"}
MAX_SOURCE_BYTES = 512 * 1024 * 1024
CHECKPOINT_BYTES = 64 * 1024 * 1024
MARKDOWN_IMAGE_PROFILE = "strict-utf8-bom-v1-markdown-images-v1"
# Preserve the historical manual scope unless the guarded workflow explicitly
# opts into all repositories. Every selected Markdown uses resource validation.
MARKDOWN_INLINE_REPOS = frozenset({"VoiceOfML/Marxists-Library"})


class Utf8SourceUnchanged(Exception):
    """Source and derivative content identities match the existing mapping."""
    def __init__(self, metadata: dict):
        super().__init__("source is already strict UTF-8; existing mapping retained")
        self.metadata = metadata


class Utf8SourceDirect(Exception):
    """Strict UTF-8 source needs no derived bucket object; keep a direct ledger."""
    def __init__(self, metadata: dict):
        super().__init__("source is already strict UTF-8; read the pinned dataset source directly")
        self.metadata = metadata


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--search-data", type=Path, default=Path("output/search_data.json"))
    parser.add_argument("--revisions", type=Path, default=Path("state/commits.json"))
    parser.add_argument("--extension", action="append", dest="extensions")
    parser.add_argument("--all-markdown-repos", action="store_true",
                        help="include Markdown from every pinned repository with strict resource validation")
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--bucket", default=TARGET_BUCKET)
    parser.add_argument("--checkpoint-size", type=int, default=64)
    parser.add_argument("--workers", type=int, default=1,
                        help="parallel document builders within a checkpoint (1-16)")
    parser.add_argument("--encoding-overrides", type=Path)
    parser.add_argument("--selection", type=Path,
                        help="optional exact source-key to expected SHA-256 map for a guarded rollout")
    parser.add_argument("--report", type=Path, default=Path("output/text-stream-report.json"))
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--retry-failures", action="store_true")
    parser.add_argument("--plan-only", action="store_true")
    parser.add_argument("--apply", action="store_true")
    return parser.parse_args()


def _check_source_origin(url):
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme != "https" or parsed.hostname != "huggingface.co" or parsed.username or parsed.password:
        raise ValueError("text source must use the canonical HF HTTPS origin")


def _download_once(opener, request, target, max_bytes):
    with opener.open(request, timeout=120) as response, target.open("wb") as output:
        declared = response.headers.get("Content-Length")
        if declared and int(declared) > max_bytes:
            raise ValueError("text source exceeds the Reader document limit")
        length = 0
        while chunk := response.read(1024 * 1024):
            length += len(chunk)
            if length > max_bytes:
                raise ValueError("text source exceeds the Reader document limit")
            output.write(chunk)


def download(url: str, target: Path, token: str | None, max_bytes: int | None = None) -> None:
    if max_bytes is None:
        max_bytes = MAX_SOURCE_BYTES
    _check_source_origin(url)

    class Redirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, request, fp, code, message, headers, newurl):
            if urllib.parse.urlsplit(newurl).scheme != "https":
                raise ValueError("text source redirect must retain HTTPS")
            redirected = super().redirect_request(request, fp, code, message, headers, newurl)
            if redirected and urllib.parse.urlsplit(newurl).netloc != urllib.parse.urlsplit(request.full_url).netloc:
                redirected.remove_header("Authorization")
            return redirected
    request = urllib.request.Request(url)
    request.add_header("User-Agent", "VoiceOfML-Reader-Text/2")
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    opener = urllib.request.build_opener(Redirect())
    for attempt in range(4):
        try:
            _download_once(opener, request, target, max_bytes)
            return
        except urllib.error.HTTPError as error:
            if error.code not in {408, 429, 500, 502, 503, 504} or attempt == 3:
                raise
        except (TimeoutError, urllib.error.URLError):
            if attempt == 3:
                raise
        time.sleep(2 ** attempt)


def decode_text(raw: bytes) -> str:
    return normalize_utf8(raw)[0].decode("utf-8-sig")


def _pinned_source_location(record, repo, revisions):
    revision = str(revisions.get(repo) or "")
    rel = relative_path(record)
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo) or not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise ValueError("text source lacks a pinned repository revision")
    if (not rel or "\\" in rel or "\0" in rel or
            any(part in {"", ".", ".."} for part in rel.split("/"))):
        raise ValueError("invalid text source path")
    return rel, revision


def select_records(path: Path, revisions: dict, extension: str | set[str], *,
                   all_markdown_repos: bool = False) -> list[dict]:
    records = decode_search_payload(json.loads(path.read_text(encoding="utf-8")))
    selected = []
    wanted = SUPPORTED_EXTENSIONS if extension == "all" else ({extension} if isinstance(extension, str) else extension)
    seen = set()
    for record in records:
        ext = str(record.get("Extension") or "").lower().lstrip(".")
        if ext not in SUPPORTED_EXTENSIONS or ext not in wanted:
            continue
        repo = str(record.get("Repo") or "")
        if ext in {"md", "markdown"} and not all_markdown_repos and repo not in MARKDOWN_INLINE_REPOS:
            continue
        rel, revision = _pinned_source_location(record, repo, revisions)
        key = f"{repo}\0{rel}"
        if key not in seen:
            seen.add(key)
            selected.append({"repo": repo, "path": rel, "extension": ext, "revision": revision})
    selected.sort(key=lambda item: (item["extension"], item["repo"], item["path"]))
    return selected


def _validate_index_keys(entries):
    keys = [entry.get("key") for entry in entries if isinstance(entry, dict)]
    if len(keys) != len(entries) or any(not isinstance(key, str) or not key for key in keys) or len(set(keys)) != len(keys):
        raise ValueError("invalid or duplicate text stream keys")


def existing_index(bucket: str, token: str | None) -> dict:
    try:
        payload = read_json(f"{ROOT}/index.json", token, bucket=bucket)
    except FileNotFoundError:
        return {"version": 1, "kind": "text-stream-index", "files": []}
    if payload.get("version") != 1 or payload.get("kind") != "text-stream-index" or not isinstance(payload.get("files"), list):
        raise ValueError("invalid text stream index")
    _validate_index_keys(payload["files"])
    if not isinstance(payload.get("failures", []), list):
        raise ValueError("invalid text failure checkpoint")
    utf8 = payload.get("verified_utf8", [])
    if not isinstance(utf8, list) or any(not valid_utf8_checkpoint(entry) for entry in utf8):
        raise ValueError("invalid unchanged UTF-8 checkpoint")
    if len({entry["key"] for entry in utf8}) != len(utf8):
        raise ValueError("duplicate unchanged UTF-8 checkpoint")
    direct = payload.get("native_direct", [])
    if not isinstance(direct, list) or any(not valid_native_direct_checkpoint(entry) for entry in direct):
        raise ValueError("invalid native direct text checkpoint")
    if len({entry["key"] for entry in direct}) != len(direct):
        raise ValueError("duplicate native direct text checkpoint")
    return payload


def valid_utf8_checkpoint(entry) -> bool:
    return (isinstance(entry, dict) and isinstance(entry.get("key"), str) and entry["key"].count("\0") == 1
            and re.fullmatch(r"[0-9a-f]{40}", str(entry.get("source_revision", ""))) is not None
            and re.fullmatch(r"[0-9a-f]{64}", str(entry.get("source_sha256", ""))) is not None
            and type(entry.get("source_bytes")) is int and 0 <= entry["source_bytes"] <= MAX_SOURCE_BYTES
            and entry.get("source_encoding") in {"utf-8", "utf-8-sig"}
            and entry.get("profile") == PROFILE)


def _valid_preserved_controls(value):
    return ("preserve_controls" not in value or
            isinstance(value["preserve_controls"], dict) and value["preserve_controls"]
            and all(key == "U+001A" and type(count) is int and count > 0
                    for key, count in value["preserve_controls"].items()))


def _valid_prefix_removal(value):
    return ("remove_prefix_byte" not in value or
            isinstance(value["remove_prefix_byte"], dict)
            and set(value["remove_prefix_byte"]) == {"offset", "hex"}
            and type(value["remove_prefix_byte"]["offset"]) is int
            and 0 <= value["remove_prefix_byte"]["offset"] < 4096
            and isinstance(value["remove_prefix_byte"]["hex"], str)
            and re.fullmatch(r"[0-9a-f]{2}", value["remove_prefix_byte"]["hex"]))


def _valid_reviewed_repair(value):
    return ("reviewed_source_repair" not in value or
            isinstance(value["reviewed_source_repair"], str)
            and value["reviewed_source_repair"] in REVIEWED_SOURCE_REPAIRS
            and not {"preserve_controls", "remove_prefix_byte"}.intersection(value))


def encoding_options(value) -> dict:
    if value is None:
        return {}
    if isinstance(value, str) and value:
        return {"encoding": value}
    if (isinstance(value, dict) and set(value) <= {"encoding", "preserve_controls", "remove_prefix_byte", "reviewed_source_repair"}
            and isinstance(value.get("encoding"), str) and value["encoding"]
            and _valid_preserved_controls(value) and _valid_prefix_removal(value) and _valid_reviewed_repair(value)):
        return value
    raise ValueError("invalid exact-source encoding/control override")


def _embed_document_images(normalized, item, work, token, metadata):
    image_cache: dict[str, bytes] = {}

    def read_image(path: str) -> bytes:
        if path not in image_cache:
            target = work / "images" / path
            target.parent.mkdir(parents=True, exist_ok=True)
            try:
                download(source_url(item["repo"], item["revision"], path), target, token,
                         max_bytes=MAX_IMAGE_BYTES)
            except urllib.error.HTTPError as error:
                if error.code == 404:
                    raise FileNotFoundError(path) from error
                raise
            image_cache[path] = target.read_bytes()
        return image_cache[path]

    text = normalized.decode("utf-8-sig")
    try:
        text, embedded_images = embed_markdown_images(text, item["path"], read_image)
    except MarkdownResourceError as error:
        raise ValueError(f"Markdown resource error: {error}") from error
    normalized = codecs.BOM_UTF8 + text.encode("utf-8")
    if embedded_images:
        metadata["embedded_images"] = len(embedded_images)
        metadata["embedded_image_bytes"] = sum(image.bytes for image in embedded_images)
        metadata["embedded_image_paths"] = [image.path for image in embedded_images]
    return normalized


def _unchanged_utf8_mapping(item, mapping, identity, metadata):
    return (isinstance(mapping, dict) and all(mapping.get(k) == v for k, v in identity.items())
            and item["extension"] not in {"md", "markdown"}
            and metadata["source_encoding"] in {"utf-8", "utf-8-sig"}
            and not {"removed_prefix_byte", "reviewed_source_repair"}.intersection(metadata))


def _native_direct_entry(item: dict, identity: dict, metadata: dict) -> dict | None:
    if not is_native_text_extension(item.get("extension")):
        return None
    if (metadata.get("source_encoding") not in {"utf-8", "utf-8-sig"}
            or metadata.get("encoding_decision") not in {"strict-utf8", "bom", "explicit"}):
        return None
    if metadata.get("embedded_images") or metadata.get("embedded_image_bytes"):
        return None
    if {"reviewed_source_repair", "removed_prefix_byte", "preserved_controls"}.intersection(metadata):
        return None
    entry = {
        "key": identity["key"], "extension": item["extension"],
        "source_revision": item["revision"], "source_sha256": identity["source_sha256"],
        "source_bytes": identity["source_bytes"],
        "source_encoding": metadata["source_encoding"],
        "profile": expected_native_text_profile(item["extension"]),
        "proof": "strict-utf8-worker-v1",
    }
    return entry if valid_native_direct_checkpoint(entry) else None


def build_one(item: dict, work: Path, token: str | None, bucket: str,
              encoding: str | dict | None = None, *, skip_utf8: dict | bool = False,
              expected_sha256: str | None = None, relocate=None) -> tuple[dict, dict[str, str]]:
    work.mkdir(parents=True, exist_ok=True)
    source = work / "source"
    download(source_url(item["repo"], item["revision"], item["path"]), source, token)
    raw = source.read_bytes()
    source_digest = hashlib.sha256(raw).hexdigest()
    options = encoding_options(encoding)
    if "reviewed_source_repair" in options and expected_sha256 is None:
        raise ValueError("reviewed source repair requires an exact approved source checksum")
    if expected_sha256 is not None and source_digest != expected_sha256:
        raise ValueError("source checksum differs from the approved selection")
    if relocate is not None:
        relocated = relocate(item, source_digest)
        if relocated is not None:
            return relocated, {}
    normalized, metadata = normalize_utf8(raw, hint=item["path"].rsplit("/", 1)[-1], **options)
    profile = MARKDOWN_IMAGE_PROFILE if item["extension"] in {"md", "markdown"} else PROFILE
    if item["extension"] in {"md", "markdown"}:
        normalized = _embed_document_images(normalized, item, work, token, metadata)
    if len(normalized) > MAX_SOURCE_BYTES:
        raise ValueError("UTF-8 output exceeds the Reader document limit")
    output_digest = hashlib.sha256(normalized).hexdigest()
    ext = item["extension"]
    output_ext = "md" if ext == "markdown" else ext
    root = f"{ROOT}/{ext}/{output_digest}"
    object_path = f"{root}/document.{output_ext}"
    # Version the manifest name too: an old producer may already have emitted
    # identical document bytes under a different metadata contract.
    manifest_name = f"{profile}-document-manifest.json"
    manifest_path = f"{root}/{manifest_name}"
    # A mapped UTF-8 file can still have changed. Reuse only when both the
    # downloaded source and its normalized derivative match the mapping.
    identity = {"key": f"{item['repo']}\0{item['path']}",
                "source_sha256": source_digest, "source_bytes": len(raw),
                "sha256": output_digest, "bytes": len(normalized), "profile": profile,
                "bucket": bucket, "object": object_path, "manifest": manifest_path}
    if _unchanged_utf8_mapping(item, skip_utf8, identity, metadata):
        raise Utf8SourceUnchanged({"key": identity["key"],
            "source_revision": item["revision"], "source_sha256": source_digest,
            "source_bytes": len(raw), "source_encoding": metadata["source_encoding"]})
    direct = _native_direct_entry(item, identity, metadata)
    if direct is not None:
        raise Utf8SourceDirect(direct)
    output = work / f"document.{output_ext}"
    output.write_bytes(normalized)
    manifest = {
        "kind": "text-document-stream",
        "version": 1,
        "source_extension": ext,
        # Source identity belongs to the index entry. Identical normalized
        # content shares one immutable manifest, even across source encodings.
        "profile": profile, "encoding": "utf-8", "bom": True,
        "bytes": len(normalized),
        "sha256": output_digest,
        "path": f"document.{output_ext}",
    }
    manifest_file = work / manifest_name
    manifest_file.write_text(json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    files = {object_path: str(output), manifest_path: str(manifest_file)}
    if "reviewed_source_repair" in metadata:
        # Retain the entire unmodified input alongside this protected bundle.
        # The qualified index reference keeps it reachable after handoff, too.
        original_path = f"{root}/original-{source_digest}.bin"
        files[original_path] = str(source)
        metadata["retained_source"] = {"bucket": bucket, "path": original_path,
                                       "sha256": source_digest, "bytes": len(raw), "role": "provenance"}
    return {
        "key": f"{item['repo']}\0{item['path']}", "repo": item["repo"], "path": item["path"],
        "extension": ext, "source_revision": item["revision"], "source_sha256": source_digest,
        "source_bytes": len(raw),
        "mode": "document-stream", "bucket": bucket, "object": object_path,
        "manifest": manifest_path, "bytes": len(normalized), "sha256": output_digest,
        **metadata, "profile": profile,
    }, files


def expected_profile(item: dict) -> str:
    return MARKDOWN_IMAGE_PROFILE if item.get("extension") in {"md", "markdown"} else PROFILE


def _recorded_revisions(entries):
    revisions = {}
    for entry in entries:
        if isinstance(entry, dict):
            revisions[(entry.get("key"), entry.get("profile"))] = entry.get("source_revision")
    return revisions


def _mapped_entries(index):
    return {entry.get("key"): entry for entry in index.get("files", []) if isinstance(entry, dict)}


def pending_records(records: list[dict], previous: dict, *, force=False, retry_failures=False) -> list[dict]:
    completed = _recorded_revisions(previous.get("files", []))
    failed = _recorded_revisions(previous.get("failures", []))
    mappings = _mapped_entries(previous)
    for entry in previous.get("verified_utf8", []):
        # Historical UTF-8 ledgers were allowed to retain stale mappings.
        # Such a ledger must not hide changed or still-unmapped content.
        mapping = mappings.get(entry.get("key"), {}) if isinstance(entry, dict) else {}
        if (valid_utf8_checkpoint(entry) and all(mapping.get(field) == entry[field]
                for field in ("source_sha256", "source_bytes", "profile"))):
            completed[(entry["key"], PROFILE)] = entry["source_revision"]
    for entry in previous.get("native_direct", []):
        if valid_native_direct_checkpoint(entry):
            completed[(entry["key"], entry["profile"])] = entry["source_revision"]
    pending = []
    for item in records:
        key = f"{item['repo']}\0{item['path']}"
        profile = expected_profile(item)
        if force or (completed.get((key, profile)) != item["revision"] and
                     (retry_failures or failed.get((key, profile)) != item["revision"])):
            pending.append(item)
    return pending


def _protect_entries(entries, root, bucket, token):
    run = {key: os.environ.get(name, "") for key, name in
           (("repository", "GITHUB_REPOSITORY"), ("run_id", "GITHUB_RUN_ID"), ("attempt", "GITHUB_RUN_ATTEMPT"))}
    protections = []
    for number, entry in enumerate(entries):
        path = f"reader-index/processing/text-{uuid.uuid4().hex}.json"
        record = processing_record([{"bucket": bucket, "root": entry["object"].rsplit("/", 1)[0]}], "text-utf8-upload", run)
        local = root / f"protection-{number}.json"
        local.write_text(json.dumps(record, sort_keys=True), encoding="utf-8")
        protections.append((str(local), path))
        entry["processing_roots"] = [path]
    if protections:
        batch_bucket_files_with_retry(bucket, protections, token)


def _upload_immutable_objects(uploads, bucket, token):
    additions = []
    for remote, local in sorted(uploads.items()):
        expected = Path(local).read_bytes()
        try:
            current = read_bytes(remote, token, bucket=bucket)
        except FileNotFoundError:
            additions.append((local, remote))
        else:
            if current != expected:
                raise ValueError("immutable text object already has different bytes")
    if additions:
        batch_bucket_files_with_retry(bucket, additions, token)
    for remote, local in sorted(uploads.items()):
        if read_bytes(remote, token, bucket=bucket) != Path(local).read_bytes():
            raise ValueError("immutable text object readback failed")


def _update_utf8_ledger(payload, previous, entries, failures, checked, retired_keys=(), direct_entries=()):
    retired = set(retired_keys or ())
    verified = {entry["key"]: entry for entry in previous.get("verified_utf8", [])
                if entry["key"] not in retired}
    for entry in [*entries, *failures, *direct_entries]:
        verified.pop(entry["key"], None)
    verified.update({entry["key"]: entry for entry in checked})
    if verified or "verified_utf8" in previous:
        payload["verified_utf8"] = [verified[key] for key in sorted(verified)]


def _merge_checkpoint(previous, entries, failures, unchanged_utf8, retired_keys=(), direct_entries=()):
    try:
        from .reader_stream_index import source_revisions_authority, stale_source_update
    except ImportError:
        from reader_stream_index import source_revisions_authority, stale_source_update
    source_revisions = source_revisions_authority()
    retired = set(retired_keys or ())
    checked = [{**entry, "profile": PROFILE} for entry in unchanged_utf8]
    if any(not valid_utf8_checkpoint(entry) for entry in checked):
        raise ValueError("unchanged UTF-8 source lacks a complete verification identity")
    direct = {entry["key"]: entry for entry in previous.get("native_direct", [])
              if valid_native_direct_checkpoint(entry) and entry["key"] not in retired}
    if any(not valid_native_direct_checkpoint(entry) for entry in direct_entries):
        raise ValueError("native direct text source lacks a complete verification identity")
    merged = {entry["key"]: entry for entry in previous["files"] if entry["key"] not in retired}
    failed = {entry["key"]: entry for entry in previous.get("failures", [])
              if entry["key"] not in retired}
    for entry in entries:
        if stale_source_update(merged.get(entry["key"]), entry, source_revisions):
            continue
        merged[entry["key"]] = entry
        failed.pop(entry["key"], None)
        direct.pop(entry["key"], None)
    for entry in checked:
        if not stale_source_update(merged.get(entry["key"]), entry, source_revisions):
            failed.pop(entry["key"], None)
    for entry in direct_entries:
        if entry["key"] in retired:
            continue
        if stale_source_update(merged.get(entry["key"]) or direct.get(entry["key"]), entry, source_revisions):
            continue
        direct[entry["key"]] = entry
        merged.pop(entry["key"], None)
        failed.pop(entry["key"], None)
    for failure in failures:
        if stale_source_update(merged.get(failure["key"]), failure, source_revisions):
            continue
        if stale_source_update(failed.get(failure["key"]), failure, source_revisions):
            continue
        failed[failure["key"]] = failure
        direct.pop(failure["key"], None)
    payload = {**previous, "files": [merged[key] for key in sorted(merged)],
               "failures": [failed[key] for key in sorted(failed)]}
    payload.pop("retired_keys", None)
    if direct or "native_direct" in previous:
        payload["native_direct"] = [direct[key] for key in sorted(direct)]
    _update_utf8_ledger(payload, previous, entries, failures, checked, retired, direct_entries)
    return payload


def publish_checkpoint(previous: dict, entries: list[dict], failures: list[dict], uploads: dict,
                       root: Path, bucket: str, token: str | None, *, unchanged_utf8=(),
                       direct_entries=(), retired_keys=()) -> dict:
    """Protect, upload and verify immutable bytes before advancing the index."""
    _protect_entries(entries, root, bucket, token)
    _upload_immutable_objects(uploads, bucket, token)
    payload = _merge_checkpoint(previous, entries, failures, unchanged_utf8, retired_keys, direct_entries)
    # The workflow's reader-sidecar lock serializes writers; this is an extra
    # expected-parent check, not a claim that the bucket supports compare/swap.
    if existing_index(bucket, token) != previous:
        raise ValueError("text index changed during conversion; refusing stale publication")
    local_index = root / "index.json"
    local_index.write_text(json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    batch_bucket_files_with_retry(bucket, [(str(local_index), f"{ROOT}/index.json")], token)
    if existing_index(bucket, token) != payload:
        raise ValueError("text index readback failed")
    return payload


def _run_options(args):
    if args.limit < 0 or not 1 <= args.checkpoint_size <= 256:
        raise ValueError("limit must be non-negative; checkpoint-size must be 1..256")
    workers = getattr(args, "workers", 1)
    if not 1 <= workers <= 16:
        raise ValueError("workers must be 1..16")
    if args.apply and args.plan_only:
        raise ValueError("--apply and --plan-only are mutually exclusive")
    if args.bucket != TARGET_BUCKET:
        raise ValueError("text publication requires the current Reader bucket")
    token = os.environ.get("HF_TOKEN")
    if args.apply and not token:
        raise ValueError("HF_TOKEN is required for text publication")
    return workers, token


def _wanted_extensions(extensions):
    wanted = {ext.lower().lstrip(".") for ext in extensions or ["all"]}
    if "all" in wanted:
        wanted = set(SUPPORTED_EXTENSIONS)
    if wanted - SUPPORTED_EXTENSIONS:
        raise ValueError("unsupported text extension")
    return wanted


def _read_encoding_overrides(path):
    overrides = json.loads(path.read_text(encoding="utf-8")) if path else {}
    if not isinstance(overrides, dict) or any(not isinstance(key, str) or key.count("\0") != 1 for key in overrides):
        raise ValueError("encoding overrides must map exact source keys to reviewed encodings/options")
    for value in overrides.values():
        if value is None:
            raise ValueError("an encoding override cannot be null")
        encoding_options(value)
    return overrides


def _read_selection(path):
    selection = json.loads(path.read_text(encoding="utf-8")) if path else {}
    if (not isinstance(selection, dict) or len(selection) > 256 or
            any(not isinstance(key, str) or key.count("\0") != 1 or
                not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)
                for key, digest in selection.items())):
        raise ValueError("selection must map at most 256 exact source keys to expected SHA-256 digests")
    return selection


def _approved_records(records, selection):
    known = {f"{item['repo']}\0{item['path']}" for item in records}
    if set(selection) - known:
        raise ValueError("approved selection contains a source absent from the current metadata scope")
    return [item for item in records if f"{item['repo']}\0{item['path']}" in selection]


def _new_report(args, records, pending, selected, all_markdown_repos, selection, selection_path):
    report = {"profile": PROFILE, "markdown_profile": MARKDOWN_IMAGE_PROFILE,
              "markdown_inline_repos": "all" if all_markdown_repos else sorted(MARKDOWN_INLINE_REPOS),
              "apply": args.apply, "plan_only": args.plan_only,
              "search_data_sha256": hashlib.sha256(args.search_data.read_bytes()).hexdigest(),
              "revisions_sha256": hashlib.sha256(args.revisions.read_bytes()).hexdigest(),
              "sources": len(records), "pending": len(pending), "selected": len(selected),
              "attempted": 0, "converted": 0, "published": 0, "native_direct": 0,
              "unchanged_utf8": [], "converted_sources": [], "direct_sources": [],
              "failures": [], "decisions": {}, "checkpoint_complete": False}
    if selection:
        report["selection_sha256"] = hashlib.sha256(selection_path.read_bytes()).hexdigest()
    if args.encoding_overrides:
        report["encoding_overrides_sha256"] = hashlib.sha256(args.encoding_overrides.read_bytes()).hexdigest()
    return report


def _staged_bytes(work: Path) -> int:
    if not work.exists():
        return 0
    return sum(path.stat().st_size for path in work.rglob("*") if path.is_file())


def _build_checkpoint(executor, build_item, selected, cursor, checkpoint_size, workers, report):
    batch_start, batch_bytes = cursor, 0
    uploads, entries, failures, checked_utf8, direct_entries = {}, [], [], [], []
    while cursor < len(selected) and cursor - batch_start < checkpoint_size:
        size = min(workers, checkpoint_size - (cursor - batch_start), len(selected) - cursor)
        chunk = selected[cursor:cursor + size]
        jobs = [(cursor - batch_start + offset, item) for offset, item in enumerate(chunk)]
        cursor += len(chunk)
        for result in executor.map(build_item, jobs):
            if result["kind"] == "entry":
                entry = result["entry"]
                entries.append(entry)
                uploads.update(result["files"])
                decision = entry["source_encoding"] + ":" + entry["encoding_decision"]
                report["decisions"][decision] = report["decisions"].get(decision, 0) + 1
            elif result["kind"] == "unchanged":
                # Keep a durable ledger so the next batch can skip verified mappings.
                report["unchanged_utf8"].append(result["metadata"])
                checked_utf8.append(result["metadata"])
            elif result["kind"] == "direct":
                report["direct_sources"].append(result["metadata"])
                direct_entries.append(result["metadata"])
            else:
                failures.append(result["failure"])
            batch_bytes += result["staged"]
        # The soft staging limit can be exceeded by one complete worker chunk.
        if batch_bytes >= CHECKPOINT_BYTES:
            break
    return cursor, uploads, entries, failures, checked_utf8, direct_entries


def _text_relocation_policy():
    def accept(entry):
        if (entry.get("mode") != "document-stream" or not entry.get("object")
                or not entry.get("manifest") or entry.get("bucket") not in (None, TARGET_BUCKET)):
            return False
        extension = str(entry.get("extension") or "").lower().lstrip(".")
        expected = MARKDOWN_IMAGE_PROFILE if extension in {"md", "markdown"} else PROFILE
        if entry.get("profile") != expected:
            return False
        if {"reviewed_source_repair", "removed_prefix_byte", "preserved_controls"}.intersection(entry):
            return False
        return True

    def path_policy(old_key, new_key, entry):
        old_path = old_key.split("\0", 1)[1]
        new_path = new_key.split("\0", 1)[1]
        extension = str(entry.get("extension") or "").lower().lstrip(".")
        if extension in {"md", "markdown"} and posixpath.dirname(old_path) != posixpath.dirname(new_path):
            return False
        old_hint = bool(re.search(r"[\u0400-\u04ff]", old_path.rsplit("/", 1)[-1]))
        new_hint = bool(re.search(r"[\u0400-\u04ff]", new_path.rsplit("/", 1)[-1]))
        return old_hint == new_hint
    return accept, path_policy


def _convert_checkpoints(args, token, workers, previous, selected, overrides, selection, report, save,
                         *, retired_keys=(), relocations=None):
    cursor = 0
    mapped = _mapped_entries(previous)
    retirements = set(retired_keys or ())
    hints = relocations or {}
    relocation_enabled = bool(retirements or hints)
    accept, path_policy = _text_relocation_policy()
    tombstones = retired_index_keys(previous, retirements)
    with ThreadPoolExecutor(max_workers=workers) as executor:
        while cursor < len(selected):
            with tempfile.TemporaryDirectory(prefix="reader-text-") as directory:
                root = Path(directory)

                def build_item(job, batch_root=root):
                    number, item = job
                    work = batch_root / str(number)
                    key = f"{item['repo']}\0{item['path']}"
                    # Already-valid UTF-8 still needs a Reader object when the
                    # source has no mapping yet; without one it stays unreadable.
                    try:
                        if relocation_enabled and key not in overrides:
                            hint = hints.get(key)
                            expected = selection.get(key)
                            if hint is not None and expected is not None and hint["source_sha256"] != expected:
                                raise ValueError("source checksum differs from the approved selection")
                            old = matching_relocation(previous, item, hint=hint,
                                                      retired_keys=retirements, accept=accept,
                                                      path_policy=path_policy)
                            if old is not None:
                                entry, files = relocated_entry(old, item), {}
                            else:
                                def relocate(_item, digest):
                                    match = matching_relocation(previous, _item, digest=digest,
                                                                retired_keys=retirements, accept=accept,
                                                                path_policy=path_policy)
                                    return relocated_entry(match, _item) if match is not None else None
                                entry, files = build_one(
                                    item, work, token, args.bucket, overrides.get(key),
                                    skip_utf8=mapped.get(key, False), expected_sha256=selection.get(key),
                                    relocate=relocate)
                        else:
                            entry, files = build_one(item, work, token, args.bucket, overrides.get(key),
                                                     skip_utf8=mapped.get(key, False),
                                                     expected_sha256=selection.get(key))
                    except Utf8SourceUnchanged as unchanged:
                        return {"kind": "unchanged", "metadata": unchanged.metadata,
                                "staged": _staged_bytes(work)}
                    except Utf8SourceDirect as direct:
                        return {"kind": "direct", "metadata": direct.metadata,
                                "staged": _staged_bytes(work)}
                    except (ValueError, UnicodeError) as error:
                        return {"kind": "failure",
                                "failure": {"key": key, "source_revision": item["revision"],
                                            "profile": expected_profile(item),
                                            "error": f"{type(error).__name__}: {error}"},
                                "staged": _staged_bytes(work)}
                    return {"kind": "entry", "entry": entry, "files": files,
                            "staged": _staged_bytes(work)}

                cursor, uploads, entries, failures, checked_utf8, direct_entries = _build_checkpoint(
                    executor, build_item, selected, cursor, args.checkpoint_size, workers, report)
                if args.apply and (entries or failures or checked_utf8 or direct_entries or tombstones):
                    for entry in entries:
                        tombstones.update(matching_retired_keys(
                            previous, {"repo": entry.get("repo", ""),
                                       "extension": entry.get("extension", "")},
                            entry.get("source_sha256"), retirements))
                    extra = {}
                    if tombstones:
                        extra["retired_keys"] = sorted(tombstones)
                    previous = publish_checkpoint(previous, entries, failures, uploads, root, args.bucket, token,
                                                  unchanged_utf8=checked_utf8, direct_entries=direct_entries,
                                                  **extra)
                    report["published"] += len(entries) + len(direct_entries)
                report["attempted"] = cursor
                report["converted"] += len(entries)
                report["native_direct"] += len(direct_entries)
                report["converted_sources"].extend({key:entry[key] for key in
                    ("key", "source_revision", "source_sha256", "source_bytes", "source_encoding", "encoding_decision",
                     "object", "manifest", "sha256", "bytes", "characters", "preserved_controls", "source_roundtrip_verified",
                      "removed_prefix_byte", "reviewed_source_repair", "replaced_source_span", "retained_source", "normalization_recipe",
                      "profile", "embedded_images", "embedded_image_bytes", "embedded_image_paths")
                     if key in entry} for entry in entries)
                report["failures"].extend(failures)
                save()
                print(f"verified checkpoint: converted={report['converted']} failures={len(report['failures'])}", flush=True)
    return previous


def _finish_report(args, report, previous, records, pending, selected, save):
    report["checkpoint_complete"] = True
    report["unattempted"] = len(pending) - len(selected)
    scope_keys = {f"{item['repo']}\0{item['path']}" for item in records}
    report["unresolved_failures"] = len([entry for entry in previous.get("failures", [])
        if entry.get("key") in scope_keys]) if args.apply else len(report["failures"])
    save()
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
            output.write("checkpoint_complete=true\n")
            output.write(f"published_count={report['published']}\n")
    print(json.dumps(report, ensure_ascii=False), flush=True)
    return int(bool(report["failures"] or report["unresolved_failures"]))


def main() -> int:
    args = parse_args()
    workers, token = _run_options(args)
    wanted = _wanted_extensions(args.extensions)
    overrides = _read_encoding_overrides(args.encoding_overrides)
    revisions = json.loads(args.revisions.read_text(encoding="utf-8"))
    retired_keys, relocations = source_change_metadata(args.search_data)
    previous = existing_index(args.bucket, token)
    all_markdown_repos = getattr(args, "all_markdown_repos", False)
    records = select_records(args.search_data, revisions, wanted, all_markdown_repos=all_markdown_repos)
    selection_path = getattr(args, "selection", None)
    selection = _read_selection(selection_path)
    if selection:
        records = _approved_records(records, selection)
    if args.apply and set(overrides) - set(selection):
        raise ValueError("published encoding/control overrides require an approved source-SHA selection")
    pending = pending_records(records, previous, force=args.force, retry_failures=args.retry_failures)
    selected = pending[:args.limit] if args.limit else pending
    report = _new_report(args, records, pending, selected, all_markdown_repos, selection, selection_path)
    args.report.parent.mkdir(parents=True, exist_ok=True)

    def save():
        args.report.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    save()
    if args.plan_only:
        print(json.dumps(report, ensure_ascii=False), flush=True)
        return 0
    previous = _convert_checkpoints(args, token, workers, previous, selected, overrides, selection, report, save,
                                    retired_keys=retired_keys, relocations=relocations)
    return _finish_report(args, report, previous, records, pending, selected, save)


if __name__ == "__main__":
    raise SystemExit(main())
