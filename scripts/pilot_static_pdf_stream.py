#!/usr/bin/env python3
"""Convert selected non-OCR source formats into static PDF Reader streams."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import tempfile
import time
from datetime import datetime, timezone
import urllib.error
import urllib.request
from pathlib import Path

try:
    from .convert_reader_assets import UnsupportedCajSource, convert_caj_family, validate_pdf_content
    from .pilot_office_stream import converted_output, run_libreoffice
    from .reader_assets import (decode_search_payload, relative_path, source_url,
                                unsupported_caj_error, unsupported_caj_failure)
    from .reader_stream_index import (matching_relocation, matching_retired_keys,
                                      publish_checkpoint, read_index, relocated_entry,
                                      retired_index_keys, source_change_metadata,
                                      unchanged_sources)
    from .shared import hash_file as stream_file_hash
    from . import office_symbol_fonts
    from .reader_bucket import read_bytes as read_bucket_bytes
except ImportError:
    from convert_reader_assets import UnsupportedCajSource, convert_caj_family, validate_pdf_content
    from pilot_office_stream import converted_output, run_libreoffice
    from reader_assets import (decode_search_payload, relative_path, source_url,
                               unsupported_caj_error, unsupported_caj_failure)
    from reader_stream_index import (matching_relocation, matching_retired_keys,
                                     publish_checkpoint, read_index, relocated_entry,
                                     retired_index_keys, source_change_metadata,
                                     unchanged_sources)
    from shared import hash_file as stream_file_hash
    import office_symbol_fonts
    from reader_bucket import read_bytes as read_bucket_bytes


BUCKET = "vomebook/reader-assets-v2"
EXTENSIONS = {"ppt", "pptx", "pps", "wps", "ps", "caj", "kdh", "nh"}
DOWNLOAD_INTERVAL_SECONDS = 0.35
DOWNLOAD_ATTEMPTS = 5
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--search-data", type=Path, default=Path("output/search_data.json"))
    parser.add_argument("--revisions", type=Path, default=Path("state/commits.json"))
    parser.add_argument("--extension", default="all")
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--bucket", default=BUCKET)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--retry-failures", action="store_true")
    parser.add_argument("--failed-only", action="store_true",
                        help="retry only sources with a previously recorded failure (requires --retry-failures)")
    parser.add_argument("--strict", action="store_true",
                        help="return a failure after checkpointing any source errors")
    return parser.parse_args()


def retry_delay(error: urllib.error.HTTPError, attempt: int) -> float:
    headers = error.headers or {}
    retry_after = headers.get("Retry-After")
    if retry_after:
        try:
            return max(5.0, float(retry_after))
        except (TypeError, ValueError):
            pass
    reset = headers.get("X-RateLimit-Reset")
    if reset:
        try:
            return max(5.0, float(reset) - time.time() + 5.0)
        except (TypeError, ValueError):
            pass
    return min(300.0, 30.0 * (2 ** attempt))


def download(url: str, target: Path, token: str | None) -> None:
    request = urllib.request.Request(url)
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    for attempt in range(DOWNLOAD_ATTEMPTS):
        try:
            with urllib.request.urlopen(request, timeout=180) as response:
                target.write_bytes(response.read())
            time.sleep(DOWNLOAD_INTERVAL_SECONDS)
            return
        except urllib.error.HTTPError as error:
            if error.code not in RETRYABLE_STATUS or attempt == DOWNLOAD_ATTEMPTS - 1:
                raise
            delay = retry_delay(error, attempt)
            print(f"source download HTTP {error.code}; retrying in {delay:.0f}s "
                  f"({attempt + 1}/{DOWNLOAD_ATTEMPTS})")
            time.sleep(delay)


def existing_index(bucket: str, token: str | None, root: str) -> dict:
    return read_index(bucket, f"{root}/index.json", token, "static-pdf-stream-index")


def handled(index: dict, key: str, revision: str, extension: str, *, retry_failures: bool) -> bool:
    """Keep scheduling and conversion aligned, including PPTX profile upgrades."""
    for entry in index.get('files', []):
        if (isinstance(entry, dict) and entry.get('key') == key
                and entry.get('source_revision') == revision
                and (extension != 'pptx' or entry.get('conversion_profile') == office_symbol_fonts.PROFILE)):
            return True
    for entry in index.get('failures', []):
        if not isinstance(entry, dict) or entry.get('key') != key:
            continue
        # Terminal container-format failures remain visible in the index but
        # cannot be repaired by retrying the same pinned converter, even when a
        # repository revision changed without changing the source bytes.
        if extension in {'caj', 'kdh', 'nh'} and unsupported_caj_failure(entry):
            return True
        if (not retry_failures and entry.get('source_revision') == revision
                and (extension != 'pptx' or entry.get('conversion_profile') == office_symbol_fonts.PROFILE)):
            return True
    return False


def reusable_entry(item, failure_keys, extension):
    return (isinstance(item, dict) and item.get('key') not in failure_keys
            and item.get('bucket') == BUCKET and item.get('mode') == 'pdf'
            and item.get('object') and item.get('manifest') and item.get('sha256')
            and (extension != 'pptx' or item.get('conversion_profile') == office_symbol_fonts.PROFILE))


def reusable_index(index: dict, extension: str) -> dict:
    failure_keys = {item.get('key') for item in index.get('failures', []) if isinstance(item, dict)}
    # A failure or profile upgrade must not be hidden by an older good result.
    files = [item for item in index.get('files', []) if reusable_entry(item, failure_keys, extension)]
    return {**index, 'files': files}


def pending_sources(records: list[dict], index: dict, extension: str, token: str | None,
                    *, retry_failures: bool = False, failed_only: bool = False) -> tuple[list[dict], set[str]]:
    """Reuse only matching-profile successful conversions with identical pinned LFS bytes."""
    if failed_only:
        if not retry_failures:
            raise ValueError('failed_only requires retry_failures')
        failure_keys = {entry.get('key') for entry in index.get('failures', [])
                        if isinstance(entry, dict) and not unsupported_caj_failure(entry)}
        records = [item for item in records if item['key'] in failure_keys]
    pending = [item for item in records if not handled(
        index, item['key'], item['revision'], extension, retry_failures=retry_failures)]
    unchanged = unchanged_sources(pending, reusable_index(index, extension), token)
    return [item for item in pending if item['key'] not in unchanged], unchanged


def checkpoint_owner(category: str, entry: dict) -> str:
    """Bind each canonical format index to its own immutable output namespace."""
    obj, manifest = entry.get('object'), entry.get('manifest')
    if not isinstance(obj, str) or not isinstance(manifest, str):
        raise ValueError('static PDF entry lacks object and manifest')
    owner = str(Path(obj).parent)
    prefixes = {category}
    if category == 'documents/pdf/pptx' and entry.get('conversion_profile') == office_symbol_fonts.PROFILE:
        prefixes.add('documents/pdf/pptx-symbols-v2')
    if (obj != owner + '/document.pdf' or manifest != owner + '/document-manifest.json'
            or not any(re.fullmatch(re.escape(prefix) + r'/[0-9a-f]{64}', owner) for prefix in prefixes)):
        raise ValueError('static PDF manifest does not share its permitted source root')
    return owner


def records(path: Path, revisions: dict, extension: str) -> list[dict]:
    result = []
    for record in decode_search_payload(json.loads(path.read_text(encoding="utf-8"))):
        ext = str(record.get("Extension") or "").lower().lstrip(".")
        if ext not in EXTENSIONS or (extension != "all" and ext != extension):
            continue
        repo = str(record.get("Repo") or "")
        revision = str(revisions.get(repo) or "")
        if repo and revision:
            result.append({"repo": repo, "path": relative_path(record), "extension": ext,
                           "revision": revision})
    return sorted(result, key=lambda item: (item["extension"], item["repo"], item["path"]))


_BUILD_CACHE = {}


def _reuse_existing_conversion(item: dict, category: str, source_hash: str, work: Path,
                               token: str | None) -> tuple[dict, dict[str, str]] | None:
    """Reuse a complete immutable conversion left at the source-addressed root.

    A cancelled checkpoint can leave the PDF and manifest uploaded without the
    index entry. Conversion output may embed timestamps, so converting again
    would differ byte-for-byte even though the source is identical. Reuse the
    already published bytes after verifying the manifest and PDF identity.
    """
    root = f"documents/pdf/{category}/{source_hash}"
    object_path = f"{root}/document.pdf"
    manifest_path = f"{root}/document-manifest.json"
    try:
        raw_manifest = read_bucket_bytes(manifest_path, token, BUCKET)
    except FileNotFoundError:
        return None
    try:
        metadata = json.loads(raw_manifest.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(f"invalid existing static PDF manifest: {manifest_path}") from error
    expected_profile = office_symbol_fonts.PROFILE if item["extension"] == "pptx" else None
    if (not isinstance(metadata, dict) or metadata.get("kind") != "static-pdf-document-stream"
            or metadata.get("version") != 1 or metadata.get("path") != "document.pdf"
            or metadata.get("source_extension") != item["extension"]
            or metadata.get("source_sha256") != source_hash
            or type(metadata.get("bytes")) is not int or metadata["bytes"] <= 0
            or not isinstance(metadata.get("sha256"), str)
            or not re.fullmatch(r"[0-9a-f]{64}", metadata["sha256"])
            or (expected_profile is not None
                and metadata.get("conversion_profile") != expected_profile)):
        raise ValueError(f"existing static PDF manifest does not match source: {manifest_path}")
    try:
        output_bytes = read_bucket_bytes(object_path, token, BUCKET)
    except FileNotFoundError as error:
        raise ValueError(f"existing static PDF manifest is missing its PDF: {manifest_path}") from error
    output_hash = hashlib.sha256(output_bytes).hexdigest()
    if len(output_bytes) != metadata["bytes"] or output_hash != metadata["sha256"]:
        raise ValueError(f"existing static PDF does not match its manifest: {object_path}")
    manifest_local = work / "document-manifest.json"
    object_local = work / "document.pdf"
    manifest_local.write_bytes(raw_manifest)
    object_local.write_bytes(output_bytes)
    uploads = {object_path: str(object_local), manifest_path: str(manifest_local)}
    provenance = metadata.get("symbol_conversion")
    if provenance is not None:
        if (not isinstance(provenance, dict)
                or provenance.get("bucket") != BUCKET
                or provenance.get("path") != f"{root}/symbol-conversion.json"
                or type(provenance.get("bytes")) is not int or provenance["bytes"] <= 0
                or not isinstance(provenance.get("sha256"), str)
                or not re.fullmatch(r"[0-9a-f]{64}", provenance["sha256"])):
            raise ValueError(f"invalid existing static PDF provenance: {manifest_path}")
        try:
            raw_provenance = read_bucket_bytes(provenance["path"], token, BUCKET)
        except FileNotFoundError as error:
            raise ValueError(f"existing static PDF provenance is missing: {manifest_path}") from error
        if (len(raw_provenance) != provenance["bytes"]
                or hashlib.sha256(raw_provenance).hexdigest() != provenance["sha256"]):
            raise ValueError(f"existing static PDF provenance differs from manifest: {manifest_path}")
        provenance_local = work / "symbol-conversion.json"
        provenance_local.write_bytes(raw_provenance)
        uploads[provenance["path"]] = str(provenance_local)
    entry = {"key": f"{item['repo']}\0{item['path']}", "repo": item["repo"],
             "path": item["path"], "extension": item["extension"],
             "source_revision": item["revision"], "source_sha256": source_hash,
             "mode": "pdf", "bucket": BUCKET, "object": object_path,
             "manifest": manifest_path, "bytes": len(output_bytes), "sha256": output_hash}
    if expected_profile is not None:
        entry["conversion_profile"] = expected_profile
    return entry, uploads


def build(item: dict, work: Path, token: str | None, *, relocate=None) -> tuple[dict, dict[str, str]]:
    work.mkdir(parents=True, exist_ok=True)
    source = work / f"source.{item['extension']}"
    download(source_url(item["repo"], item["revision"], item["path"]), source, token)
    source_hash = hashlib.sha256(source.read_bytes()).hexdigest()
    if relocate is not None:
        relocated = relocate(item, source_hash)
        if relocated is not None:
            return relocated, {}
    category = 'pptx-symbols-v2' if item['extension'] == 'pptx' else item['extension']
    cache_key = (category, source_hash)
    if cache_key in _BUILD_CACHE:
        template, files = _BUILD_CACHE[cache_key]
        entry = dict(template)
        entry.update({"key": f"{item['repo']}\0{item['path']}", "repo": item["repo"],
                      "path": item["path"], "extension": item["extension"],
                      "source_revision": item["revision"]})
        return entry, dict(files)
    reused = _reuse_existing_conversion(item, category, source_hash, work, token)
    if reused is not None:
        entry, files = reused
        _BUILD_CACHE[cache_key] = (dict(entry), dict(files))
        return entry, files
    conversion = None
    office_source = source
    if item['extension'] == 'pptx':
        office_source, conversion = office_symbol_fonts.prepare(source, work)
    output_dir = work / "pdf"
    output_dir.mkdir()
    if item["extension"] == "ps":
        output = output_dir / "document.pdf"
        subprocess.run(["gs", "-q", "-dSAFER", "-dBATCH", "-dNOPAUSE", "-sDEVICE=pdfwrite",
                        f"-sOutputFile={output}", str(source)], check=True, timeout=600)
    elif item["extension"] in {"caj", "kdh", "nh"}:
        output = output_dir / "document.pdf"
        caj_work = work / "caj"
        caj_work.mkdir()
        convert_caj_family(source, output, caj_work)
    else:
        run_libreoffice(["libreoffice", "--headless", "--convert-to", "pdf",
                         "--outdir", str(output_dir), str(office_source)], work / "libreoffice-profile")
        output = converted_output(output_dir, "pdf")
    validation = work / "validation"
    validation.mkdir()
    validate_pdf_content(output, validation)
    output_bytes = output.read_bytes()
    output_hash = hashlib.sha256(output_bytes).hexdigest()
    # A changed conversion must not replace immutable PDFs under their old URL.
    root = f"documents/pdf/{category}/{source_hash}"
    object_path = f"{root}/document.pdf"
    manifest_path = f"{root}/document-manifest.json"
    manifest = work / "document-manifest.json"
    extra_uploads = {}
    evidence = None
    if conversion:
        raw = (work/'symbol-conversion.json').read_bytes()
        evidence = {'bucket': BUCKET, 'path': root+'/symbol-conversion.json', 'sha256': hashlib.sha256(raw).hexdigest(),
                    'bytes': len(raw), 'role': 'provenance'}
        extra_uploads[evidence['path']] = str(work/'symbol-conversion.json')
    manifest.write_text(json.dumps({
        "kind": "static-pdf-document-stream", "version": 1,
        "source_extension": item["extension"], "source_sha256": source_hash,
        "path": "document.pdf", "bytes": len(output_bytes), "sha256": output_hash,
        **({'conversion_profile': office_symbol_fonts.PROFILE} if item['extension'] == 'pptx' else {}),
        **({'symbol_conversion': evidence} if evidence else {}),
    }, ensure_ascii=False, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    entry = {"key": f"{item['repo']}\0{item['path']}", "repo": item["repo"],
             "path": item["path"], "extension": item["extension"],
             "source_revision": item["revision"], "source_sha256": source_hash,
             "mode": "pdf", "bucket": BUCKET, "object": object_path,
              "manifest": manifest_path, "bytes": len(output_bytes), "sha256": output_hash}
    if item['extension'] == 'pptx':
        entry['conversion_profile'] = office_symbol_fonts.PROFILE
    uploads = {object_path: str(output), manifest_path: str(manifest), **extra_uploads}
    _BUILD_CACHE[cache_key] = (dict(entry), dict(uploads))
    return entry, uploads


def planned_indexes(selected, bucket, token):
    planned = {}
    for item in selected:
        category = f"documents/pdf/{item['extension']}"
        if category not in planned:
            planned[category] = existing_index(bucket, token, category)
    return planned


def candidates_for_extension(selected, extension):
    return [{**item, 'key': f"{item['repo']}\0{item['path']}"}
            for item in selected if item['extension'] == extension]


def pending_categories(selected, planned, bucket, token, retry_failures, failed_only=False):
    pending_keys, reused = set(), set()
    for extension in sorted({item['extension'] for item in selected}):
        candidates = candidates_for_extension(selected, extension)
        pending, unchanged = pending_sources(candidates, planned[f'documents/pdf/{extension}'], extension, token,
                                             retry_failures=retry_failures, failed_only=failed_only)
        pending_keys.update(item['key'] for item in pending)
        reused.update(unchanged)
    return pending_keys, reused


def record_failure(failures, item, key, attempted_at, error):
    message = f"{type(error).__name__}: {error}"
    unsupported = isinstance(error, UnsupportedCajSource) or (
        item['extension'] in {'caj', 'kdh', 'nh'} and unsupported_caj_error(str(error)))
    failures[key] = {"key": key, "repo": item["repo"], "path": item["path"],
                     "extension": item["extension"], "source_revision": item["revision"],
                     **({'conversion_profile': office_symbol_fonts.PROFILE} if item['extension'] == 'pptx' else {}),
                     **({'failure_kind': 'unsupported-source'} if unsupported else {}),
                     "checkpointed_at": attempted_at,
                     "error": message[:1000]}
    print(f"failed: {item['repo']}/{item['path']}: {type(error).__name__}: {error}")


def remember_uploads(owned, files):
    for remote, local in files.items():
        if remote in owned and stream_file_hash(Path(owned[remote])) != stream_file_hash(Path(local)):
            raise ValueError(f"conflicting static PDF outputs at one immutable path: {remote}")
        owned[remote] = local


def _pdf_relocation_accept(extension, category):
    def accept(entry):
        if entry.get("extension") != extension or not reusable_entry(entry, set(), extension):
            return False
        try:
            checkpoint_owner(category, entry)
        except ValueError:
            return False
        return True
    return accept


def build_pending(selected, pending_keys, args, root, token, entries, failures, by_category, category_uploads,
                  *, planned=None, retired_keys=(), relocations=None):
    attempted = 0
    _BUILD_CACHE.clear()
    retirements = set(retired_keys or ())
    hints = relocations or {}
    relocation_enabled = bool(retirements or hints)
    category_tombstones = {}
    for number, item in enumerate(selected):
        category = f"documents/pdf/{item['extension']}"
        key = f"{item['repo']}\0{item['path']}"
        if key not in pending_keys:
            continue
        # Count attempts, not just successes: repeated failures must not
        # turn a bounded workflow dispatch into an unlimited batch.
        if args.limit and attempted >= args.limit:
            break
        attempted += 1
        attempted_at = datetime.now(timezone.utc).isoformat()
        previous_index = (planned or {}).get(category, {"files": [], "failures": []})
        category_tombstones.setdefault(category, set()).update(
            retired_index_keys(previous_index, retirements))
        try:
            entry = None
            files = {}
            if relocation_enabled:
                accept = _pdf_relocation_accept(item["extension"], category)
                old = matching_relocation(previous_index, item, hint=hints.get(key),
                                          retired_keys=retirements, accept=accept)
                if old is not None:
                    entry, files = relocated_entry(old, item), {}
                else:
                    def relocate(_item, digest, base=previous_index, accept=accept):
                        match = matching_relocation(base, _item, digest=digest,
                                                    retired_keys=retirements, accept=accept)
                        return relocated_entry(match, _item) if match is not None else None
                    entry, files = build(item, root / str(number), token, relocate=relocate)
            else:
                entry, files = build(item, root / str(number), token)
        except Exception as error:
            record_failure(failures, item, key, attempted_at, error)
            continue
        entry['checkpointed_at'] = attempted_at
        entries.append(entry); by_category.setdefault(category, []).append(entry)
        owned = category_uploads.setdefault(category, {})
        remember_uploads(owned, files)
        previous_index = (planned or {}).get(category, {})
        category_tombstones.setdefault(category, set()).update(matching_retired_keys(
            previous_index, item, entry.get('source_sha256'), retirements))
    return attempted, category_tombstones


def publish_entry(args, token, root, category, old, entries, uploads, number, *, retired_keys=()):
    for field in ('files', 'failures'):
        current = [item for item in old.get(field, []) if item.get('key') == entries['key']]
        if any(item.get('checkpointed_at', '') > entries['checkpointed_at'] for item in current):
            print(f"skipped stale static PDF result: {entries['key']}")
            return old
    object_path, manifest_path = entries.get('object'), entries.get('manifest')
    owner = checkpoint_owner(category, entries)
    owned_uploads = {remote: local for remote, local in uploads.items()
                     if str(Path(remote).parent) == owner}
    existing_object = any(
        item.get('object') == object_path and item.get('manifest') == manifest_path
        and item.get('sha256') == entries.get('sha256')
        for field in ('files', 'failures') for item in old.get(field, []))
    if ((object_path not in owned_uploads or manifest_path not in owned_uploads)
            and not existing_object):
        raise ValueError('static PDF source checkpoint is incomplete')
    work = root / category.replace("/", "_") / str(number)
    work.mkdir(parents=True, exist_ok=True)
    extra = {'retired_keys': sorted(retired_keys)} if retired_keys else {}
    return publish_checkpoint(args.bucket, f"{category}/index.json", old, [entries], [],
                              owned_uploads, work, token, apply=args.apply,
                              kind="static-pdf-stream-index", **extra)


def publish_category(args, token, root, category, added, failures, uploads, *, retired_keys=()):
    old = existing_index(args.bucket, token, category)
    category_failures = [value for value in failures.values()
                         if f"documents/pdf/{value['extension']}" == category]
    for number, entry in enumerate(added):
        old = publish_entry(args, token, root, category, old, entry, uploads, number,
                            retired_keys=retired_keys)
    if category_failures:
        work = root / category.replace("/", "_") / 'failures'
        work.mkdir(parents=True, exist_ok=True)
        extra = {'retired_keys': sorted(retired_keys)} if retired_keys else {}
        publish_checkpoint(args.bucket, f"{category}/index.json", old, [], category_failures,
                           {}, work, token, apply=args.apply, kind="static-pdf-stream-index",
                           **extra)


def blocking_failures(failures) -> list[dict]:
    """Terminal container-format failures stay in the index without failing a batch."""
    return [value for value in failures.values()
            if not (value.get('extension') in {'caj', 'kdh', 'nh'}
                    and unsupported_caj_failure(value))]


def main() -> int:
    args = parse_args()
    if args.limit < 0:
        raise ValueError("limit must be non-negative")
    if getattr(args, 'failed_only', False) and not args.retry_failures:
        raise ValueError("--failed-only requires --retry-failures")
    extension = args.extension.lower().lstrip(".")
    if extension != "all" and extension not in EXTENSIONS:
        raise ValueError(f"unsupported static PDF extension: {extension}")
    token = os.environ.get("HF_TOKEN")
    revisions = json.loads(args.revisions.read_text(encoding="utf-8"))
    retired_keys, relocations = source_change_metadata(args.search_data)
    selected = records(args.search_data, revisions, extension)
    entries, failures = [], {}
    with tempfile.TemporaryDirectory(prefix="reader-static-pdf-") as directory:
        root = Path(directory)
        by_category, category_uploads = {}, {}
        planned = planned_indexes(selected, args.bucket, token)
        pending_keys, reused = pending_categories(selected, planned, args.bucket, token, args.retry_failures,
                                                  failed_only=getattr(args, 'failed_only', False))
        print(f"unchanged_by_source_sha={len(reused)} pending={len(pending_keys)}", flush=True)
        attempted, category_tombstones = build_pending(
            selected, pending_keys, args, root, token, entries, failures,
            by_category, category_uploads, planned=planned,
            retired_keys=retired_keys, relocations=relocations)
        for failure in failures.values():
            by_category.setdefault(f"documents/pdf/{failure['extension']}", [])
        if not entries and not failures:
            print("no pending static PDF sources")
            return 0
        for category, added in by_category.items():
            publish_category(args, token, root, category, added, failures,
                             category_uploads.get(category, {}),
                             retired_keys=category_tombstones.get(category, ()))
        print(f"attempted={attempted} processed={len(entries)} failures={len(failures)} "
              f"objects={sum(len(files) for files in category_uploads.values())} apply={args.apply}")
        blocking = blocking_failures(failures)
        if args.strict and blocking:
            print(f"strict static PDF conversion failed for {len(blocking)} source(s)")
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
