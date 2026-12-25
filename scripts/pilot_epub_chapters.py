#!/usr/bin/env python3
"""Build and publish incremental EPUB chapter streams to Reader Assets v2."""

from __future__ import annotations

import argparse
from contextlib import redirect_stdout
import html as html_lib
import urllib.error
import time
import re
import email.utils
from concurrent.futures import ThreadPoolExecutor
import gzip
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import urllib.request
import zipfile
import xml.etree.ElementTree as ET
from html.parser import HTMLParser
from pathlib import Path

from huggingface_hub import HfFileSystem

try:
    from .convert_reader_assets import convert_item, decode_html_source, sanitize_html
    from .epub_chapters import build_bundle, bundle_version
    from .pilot_office_stream import (
        converted_output, doc_to_html_fallback, looks_like_html, run_libreoffice,
    )
    from .reader_bucket import index_path, read_bytes
    from .reader_chapter_profiles import (CHM_PROFILE, EPUB_PROFILE as V10_EPUB_PROFILE, LEGACY_EBOOK_PROFILE,
                                          chm_profile_upgrade, ebook_profile_upgrade, ebook_upgrade_profile)
    from .recover_chm import recover as recover_chm
    from . import reader_lifecycle
    from .reader_assets import (
        bucket_conversion_contract, decode_search_payload, relative_path, source_password, source_url,
        unsupported_ebook_failure,
    )
    from .shared import batch_bucket_files_with_retry
    from .reader_stream_index import (matching_relocation, matching_retired_keys,
                                      publish_checkpoint, relocated_entry, retired_index_keys,
                                      source_change_metadata, unchanged_sources)
except ImportError:
    from convert_reader_assets import convert_item, decode_html_source, sanitize_html
    from epub_chapters import build_bundle, bundle_version
    from pilot_office_stream import (
        converted_output, doc_to_html_fallback, looks_like_html, run_libreoffice,
    )
    from reader_bucket import index_path, read_bytes
    from reader_chapter_profiles import (CHM_PROFILE, EPUB_PROFILE as V10_EPUB_PROFILE, LEGACY_EBOOK_PROFILE,
                                     chm_profile_upgrade, ebook_profile_upgrade, ebook_upgrade_profile)
    from recover_chm import recover as recover_chm
    import reader_lifecycle
    from reader_assets import (
        bucket_conversion_contract, decode_search_payload, relative_path, source_password, source_url,
        unsupported_ebook_failure,
    )
    from shared import batch_bucket_files_with_retry
    from reader_stream_index import (matching_relocation, matching_retired_keys,
                                     publish_checkpoint, relocated_entry, retired_index_keys,
                                     source_change_metadata, unchanged_sources)


TARGET_BUCKET = "vomebook/reader-assets-v2"
ROOT = "chapters/ebook/epub"
SUPPORTED_EXTENSIONS = {"epub", "mobi", "azw3", "fb2", "chm", "doc", "docx", "odt", "rtf"}
OFFICE_EXTENSIONS = {"doc", "docx", "odt", "rtf"}
OFFICE_ROOT = "chapters/ebook/epub"
OFFICE_PROFILE = "office-epub-chapters-v1-flow-512"
EPUB_PROFILE = LEGACY_EBOOK_PROFILE  # live worker; v10 is staged until guarded publication exists
OFFICE_FLOW_SIZE_KB = 512
OFFICE_COMMAND_TIMEOUT_SECONDS = 900
OFFICE_LARGE_DOC_BYTES = 3 * 1024 * 1024
OFFICE_LARGE_DOC_TIMEOUT_SECONDS = 3600
OFFICE_MAX_CHAPTER_BYTES = 7 * 1024 * 1024
OFFICE_MAX_TOTAL_CHAPTER_BYTES = 500 * 1024 * 1024


class ProfileValidationError(ValueError):
    """A candidate failed the v10 navigation or bundle contract."""
OFFICE_MAX_CHAPTERS = 10_000
OFFICE_MAX_SEARCH_INDEX_BYTES = 64 * 1024 * 1024
OFFICE_MAX_SEARCH_INDEX_EXPANDED_BYTES = 256 * 1024 * 1024
SOURCE_RETRY_DELAYS = (1, 2, 4, 8, 16, 32, 64, 120)
SOURCE_TRANSIENT_HTTP_CODES = frozenset({408, 425, 429, 500, 502, 503, 504})
SOURCE_RETRY_AFTER_CAP_SECONDS = 300


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--search-data", type=Path, default=Path("output/search_data.json"))
    parser.add_argument("--revisions", type=Path, default=Path("state/commits.json"))
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--max-source-bytes", type=int, default=0)
    parser.add_argument("--chm-profile-proof", "--profile-proof", dest="chm_profile_proof", type=Path)
    parser.add_argument("--profile-upgrade", action="store_true",
                        help="build the verified v10 ebook navigation profile")
    parser.add_argument("--kindle-unpacker", type=Path,
                        help="pinned KindleUnpack script for native MOBI/AZW3 conversion")
    parser.add_argument("--retry-failures", action="store_true",
                         help="include previously failed sources in this extension's work queue")
    parser.add_argument("--failed-only", action="store_true",
                         help="retry only sources present in the previous failure checkpoint")
    parser.add_argument("--extension", default="epub")
    parser.add_argument("--bucket", default=TARGET_BUCKET)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--strict", action="store_true")
    parser.add_argument("--plan-only", action="store_true",
                        help="report stale chapter sources without downloading or converting them")
    parser.add_argument("--workers", type=int, default=1,
                        help="parallel per-book conversions (1-4; publication remains one checkpoint)")
    parser.add_argument("--shard-count", type=int, default=1)
    parser.add_argument("--shard-index", type=int, default=0)
    return parser.parse_args()


def _retry_after_header(headers):
    retry_after = headers.get("Retry-After") if headers else None
    if not retry_after:
        return None
    try:
        return int(float(retry_after))
    except (OverflowError, TypeError, ValueError):
        try:
            retry_at = email.utils.parsedate_to_datetime(retry_after)
            return int(retry_at.timestamp() - time.time())
        except (OverflowError, TypeError, ValueError):
            return None


def _http_retry_delay(error, attempt):
    delay = _retry_after_header(error.headers)
    if delay is None:
        try:
            body = error.read(8192).decode("utf-8", "replace")
        except Exception:
            body = ""
        match = re.search(r"\bretry\s+after\s+(\d+(?:\.\d+)?)\s+seconds\b", body, re.IGNORECASE)
        delay = int(float(match.group(1))) if match else SOURCE_RETRY_DELAYS[attempt]
    return max(1, min(SOURCE_RETRY_AFTER_CAP_SECONDS, delay))


def _write_exact_response(response, target, expected_bytes):
    if expected_bytes <= 0:
        raise ValueError('invalid exact source length')
    remaining = expected_bytes
    digest = hashlib.sha256()
    with target.open('wb') as stream:
        while remaining:
            block = response.read(min(1024 * 1024, remaining))
            if not block or len(block) > remaining:
                raise ValueError('downloaded ebook differs from exact source length')
            stream.write(block)
            digest.update(block)
            remaining -= len(block)
        if response.read(1):
            raise ValueError('downloaded ebook exceeds exact source length')
    return digest.hexdigest()


def download(url: str, target: Path, token: str | None, *, expected_bytes: int | None = None) -> str | None:
    for attempt in range(len(SOURCE_RETRY_DELAYS) + 1):
        request = urllib.request.Request(url)
        request.add_header("User-Agent", "VoiceOfML-Reader-CHM/1.0")
        if token:
            request.add_header("Authorization", f"Bearer {token}")
        try:
            with urllib.request.urlopen(request, timeout=180) as response:
                if expected_bytes is None:
                    target.write_bytes(response.read())
                else:
                    return _write_exact_response(response, target, expected_bytes)
            return None
        except urllib.error.HTTPError as error:
            if error.code not in SOURCE_TRANSIENT_HTTP_CODES or attempt >= len(SOURCE_RETRY_DELAYS):
                raise
            delay = _http_retry_delay(error, attempt)
            print(f"transient CHM source download ({error.code}); retrying in {delay}s "
                  f"(attempt {attempt + 1}/{len(SOURCE_RETRY_DELAYS)})", flush=True)
            time.sleep(delay)
        except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
            if attempt >= len(SOURCE_RETRY_DELAYS):
                raise
            delay = SOURCE_RETRY_DELAYS[attempt]
            print(f"transient CHM source download ({error}); retrying in {delay}s "
                  f"(attempt {attempt + 1}/{len(SOURCE_RETRY_DELAYS)})", flush=True)
            time.sleep(delay)
    raise RuntimeError("CHM source download retry limit reached")


def existing_index(bucket: str, token: str | None, root: str, name: str = "index.json") -> dict:
    try:
        fs = HfFileSystem(token=token)
        with fs.open(f"hf://buckets/{bucket}/{root}/{name}", "rb") as stream:
            payload = json.loads(stream.read().decode("utf-8"))
    except FileNotFoundError:
        return {"version": 1, "kind": "ebook-chapter-stream-index", "files": []}
    if not isinstance(payload, dict) or not isinstance(payload.get("files"), list):
        raise ValueError(f"invalid ebook chapter index: {bucket}/{root}/{name}")
    return payload


def merge_index_entries(previous: dict, entries: list[dict]) -> dict[str, dict]:
    """Merge source keys without dropping other EPUB-family extensions."""
    merged = {entry.get("key"): entry for entry in previous.get("files", [])
              if isinstance(entry, dict) and entry.get("key")}
    merged.update({entry["key"]: entry for entry in entries})
    return merged


def _existing_chm_fallback_identity(old):
    path = old['fallback']
    if (not isinstance(path, str)
            or not re.fullmatch(r'native/ebook/chm/[0-9a-f]{64}/document\.epub', path)
            or old.get('object') not in (None, path)):
        raise ValueError('invalid existing CHM fallback; preserve the previous checkpoint')
    # Legacy names addressed by the old source SHA need that SHA after a revision changes.
    legacy_source = old.get('fallback_source_sha256')
    address = path.split('/')[-2]
    if legacy_source is None and address == old.get('source_sha256'):
        legacy_source = old['source_sha256']
    if legacy_source is not None and (not isinstance(legacy_source, str)
            or not re.fullmatch(r'[0-9a-f]{64}', legacy_source) or legacy_source != address):
        raise ValueError('invalid preserved CHM fallback source identity')
    return path, legacy_source


def preserve_existing_chm_fallback(previous: dict, entry: dict) -> dict:
    """Keep an already indexed compatibility reference without uploading it.

    Chapter publication is not a retirement decision. Carry forward the exact
    old reference and any existing explicit checksum across reconversions; do
    not synthesize fallback metadata for a source which never had one.
    """
    prior = [item for item in previous.get('files', []) if isinstance(item, dict)
             and item.get('key') == entry.get('key')]
    if len(prior) > 1:
        raise ValueError('duplicate existing CHM source key')
    if not prior or not prior[0].get('fallback'):
        return entry
    old = prior[0]
    path, legacy_source = _existing_chm_fallback_identity(old)
    result = {**entry, 'fallback': path}
    for field in ('object', 'fallback_sha256', 'fallback_bytes'):
        if field in old:
            result[field] = old[field]
    if legacy_source is not None:
        result['fallback_source_sha256'] = legacy_source
    return result


def completed_revisions(index: dict, retry_failures: bool = False, profile: str | None = None) -> dict[str, str]:
    # An entry without a recorded profile predates profile identity and must be
    # rebuilt when a profile is required; otherwise old bundles are reused.
    completed = {item["key"]: item.get("source_revision") for item in index.get("files", [])
                 if isinstance(item, dict) and item.get("key")
                 and (profile is None or item.get("profile") == profile)}
    if not retry_failures:
        for item in index.get("failures", []):
            if (isinstance(item, dict) and item.get("key")
                    and (profile is None or item.get("profile") == profile)):
                completed[item["key"]] = item.get("source_revision")
    return completed


def failed_keys(index: dict) -> set[str]:
    return {item.get("key") for item in index.get("failures", [])
            if isinstance(item, dict) and item.get("key")}


def chapter_profile(extension: str, profile_upgrade: bool = False) -> str:
    if extension == "chm":
        return CHM_PROFILE
    if extension in OFFICE_EXTENSIONS:
        return OFFICE_PROFILE
    if profile_upgrade:
        target = ebook_upgrade_profile(extension)
        if target is None:
            raise ValueError('unsupported ebook profile upgrade: ' + extension)
        return target
    if extension == 'epub':
        return V10_EPUB_PROFILE
    return EPUB_PROFILE


def pending_chapter_sources(records: list[dict], previous: dict, extension: str,
                            token: str | None, *, retry_failures: bool = False,
                            failed_only: bool = False, profile_upgrade: bool = False) -> tuple[list[dict], dict]:
    """Reuse proven same-SHA chapters without hiding failures/profile upgrades."""
    expected = chapter_profile(extension, profile_upgrade)
    failure_keys = failed_keys(previous)
    # A profile bump must rebuild entries: an old navigation or bundle version
    # cannot be reused just because the source bytes are unchanged.
    completed = completed_revisions(previous, retry_failures, expected)
    pending = [item for item in records
               if (not failed_only or f"{item['repo']}\0{item['path']}" in failure_keys)
               and completed.get(f"{item['repo']}\0{item['path']}") != item["revision"]]
    unchanged = set()
    if extension not in OFFICE_EXTENSIONS:
        # A bundle built by an older or unrecorded profile must be rebuilt even
        # when the source bytes are identical; otherwise a profile bump is
        # silently discarded by the unchanged-source check.
        reuse_index = {**previous, "files": [entry for entry in previous.get("files", [])
            if entry.get("profile") == expected and entry["key"] not in failure_keys]}
        # Metadata retry progress must not corrupt the plan-only JSON consumed
        # by the CHM workflow's command substitution.
        with redirect_stdout(sys.stderr):
            unchanged = unchanged_sources(pending, reuse_index, token)
        pending = [item for item in pending if f"{item['repo']}\0{item['path']}" not in unchanged]
    return pending, {"sources": len(records), "unchanged_sha": len(unchanged),
                     "pending_total": len(pending), "checkpoint_failures": len(failure_keys)}


def merge_index_failures(previous: dict, entries: list[dict], failures: list[dict]) -> list[dict]:
    merged = {item["key"]: item for item in previous.get("failures", [])
              if isinstance(item, dict) and item.get("key")}
    for entry in entries:
        merged.pop(entry["key"], None)
    for failure in failures:
        merged[failure["key"]] = failure
    return [merged[key] for key in sorted(merged)]


def merged_index_payload(previous: dict, entries: list[dict], failures: list[dict]) -> dict:
    merged = merge_index_entries(previous, entries)
    return {"version": 1, "kind": "ebook-chapter-stream-index",
            "files": [merged[key] for key in sorted(merged)],
            "failures": merge_index_failures(previous, entries, failures)}


def processing_record_for_entry(entry: dict, bucket: str, run: dict) -> tuple[str, dict]:
    processing_id = hashlib.sha256(
        f"{entry['key']}\0{entry['source_sha256']}\0{entry['root']}".encode()
    ).hexdigest()[:32]
    processing_path = index_path(f"processing/office-chapters-{processing_id}.json")
    record = reader_lifecycle.processing_record(
        [{"bucket": bucket, "root": entry["root"]}], "office-chapter-upload", run)
    return processing_path, record


def shard_for(key: str, count: int) -> int:
    return int.from_bytes(hashlib.sha256(key.encode()).digest()[:8], "big") % count


def decrypt_office_source(source: Path, extension: str, password: str, work: Path) -> Path:
    """Decrypt a password-protected DOC/DOCX before offline conversion.

    The filename-encoded source password (for example ``〔密码：123〕``) and the
    known-password table already drive the native Reader conversion path. Without
    this step LibreOffice silently produces no output for encrypted inputs, so the
    office chapter stream must decrypt first and convert the plaintext copy.
    """
    if not password or extension not in {"doc", "docx"}:
        return source
    import msoffcrypto
    with source.open("rb") as encrypted:
        try:
            document = msoffcrypto.OfficeFile(encrypted)
        except Exception:
            return source
        if not document.is_encrypted():
            return source
        decrypted = work / f"decrypted.{extension}"
        document.load_key(password=password)
        with decrypted.open("wb") as handle:
            document.decrypt(handle)
    return decrypted


class _LegacyOfficeText(HTMLParser):
    """Extract text from the native DOC fallback without retaining its <pre>."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.depth = 0
        self.parts = []

    def handle_starttag(self, tag, attrs):
        if tag.lower() == "pre":
            self.depth += 1

    def handle_endtag(self, tag):
        if tag.lower() == "pre" and self.depth:
            self.depth -= 1

    def handle_data(self, data):
        if self.depth:
            self.parts.append(data)


def write_styled_legacy_office_html(raw: bytes, output: Path, title: str) -> None:
    """Turn the old native text fallback into readable, styled HTML.

    The legacy converter stores difficult OLE DOC files as one giant ``<pre>``.
    Feeding that directly to the chapter converter produces the ugly native HTML
    view. Reflow its blank-line-separated text into normal paragraphs first.
    """
    parser = _LegacyOfficeText()
    parser.feed(raw.decode("utf-8", "replace"))
    parser.close()
    text = "\n".join(parser.parts)
    if not text.strip():
        raise ValueError("legacy office HTML contains no readable text")
    paragraphs = []
    for block in re.split(r"\n[ \t]*\n+", text.replace("\r\n", "\n")):
        lines = [re.sub(r"[ \t]+", " ", line).strip() for line in block.split("\n")]
        value = " ".join(line for line in lines if line)
        if not value:
            continue
        value = value.replace("[pic]", "（图片）")
        paragraphs.append(f"<p>{html_lib.escape(value)}</p>")
    if not paragraphs:
        raise ValueError("legacy office HTML contains no non-empty paragraphs")
    style = (
        "body{margin:0 auto;max-width:48rem;padding:1.5rem 1.25rem;"
        "font-family:serif;font-size:1rem;line-height:1.8;color:#202124;}"
        "h1{font-size:1.55rem;line-height:1.35;text-align:center;margin:0 0 2rem;}"
        "p{margin:0 0 .9em;text-indent:2em;text-align:justify;}"
        "p:first-of-type{text-indent:0;}"
        "@media(prefers-color-scheme:dark){body{color:#e7e9eb;background:#181b1e;}}"
    )
    document = ("<!doctype html><html><head><meta charset=\"utf-8\"><title>"
                f"{html_lib.escape(title)}</title><style>{style}</style></head><body>"
                f"<h1>{html_lib.escape(title)}</h1>{''.join(paragraphs)}</body></html>")
    output.write_text(document, encoding="utf-8")


def _normalize_office_docx(source, extension, work, large_legacy_doc):
    if extension == "docx" and zipfile.is_zipfile(source):
        return source
    output = work / "normalized-docx"
    output.mkdir(parents=True, exist_ok=True)
    run_libreoffice(
        ["libreoffice", "--headless", "--convert-to", "docx", "--outdir", str(output), str(source)],
        work / "libreoffice-profile",
        timeout_seconds=(OFFICE_LARGE_DOC_TIMEOUT_SECONDS if large_legacy_doc else None),
    )
    return converted_output(output, "docx")


def _office_epub_timeout(source, extension, html_doc):
    large_legacy_doc = extension == "doc" and not html_doc and source.stat().st_size >= OFFICE_LARGE_DOC_BYTES
    return large_legacy_doc, (OFFICE_LARGE_DOC_TIMEOUT_SECONDS if large_legacy_doc
                              else OFFICE_COMMAND_TIMEOUT_SECONDS)


def office_to_epub(source: Path, extension: str, work: Path, password: str = "",
                   legacy_html: bytes | None = None, title: str = "") -> Path:
    """Normalize office input once, then emit bounded-flow EPUB chapters.

    DOCX is a ZIP container and cannot be opened meaningfully through HTTP
    ranges. The conversion is therefore an offline publication step; the
    browser later requests only the generated XHTML chapter bodies.
    """
    if extension not in OFFICE_EXTENSIONS:
        raise ValueError(f"unsupported office chapter extension: {extension}")
    source = decrypt_office_source(source, extension, password, work)
    epub = work / "document.epub"
    html_doc = extension == "doc" and looks_like_html(source)
    large_legacy_doc, timeout_seconds = _office_epub_timeout(source, extension, html_doc)

    def convert_to_epub(input_path: Path) -> None:
        subprocess.run(
            ["ebook-convert", str(input_path), str(epub), "--flow-size", str(OFFICE_FLOW_SIZE_KB)],
            check=True, timeout=timeout_seconds,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        if not epub.is_file() or epub.stat().st_size <= 0:
            raise RuntimeError("office EPUB conversion produced no output")

    if legacy_html is not None:
        html_source = work / "legacy-native.html"
        write_styled_legacy_office_html(legacy_html, html_source, title or source.stem)
        convert_to_epub(html_source)
        return epub

    # Some historical .doc files are HTML documents with a misleading suffix.
    # Decode and sanitize them as HTML rather than asking LibreOffice to parse
    # them as OLE documents (which can exit successfully without producing DOCX).
    if html_doc:
        html_source = work / "source.html"
        html_source.write_text(
            sanitize_html(decode_html_source(source), allow_relative=True), encoding="utf-8")
        convert_to_epub(html_source)
        return epub

    try:
        normalized = _normalize_office_docx(source, extension, work, large_legacy_doc)
        convert_to_epub(normalized)
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired, FileNotFoundError,
            RuntimeError) as primary_error:
        if extension != "doc" or large_legacy_doc:
            raise
        # Keep conversion of large/legacy binary DOC files complete when the
        # layout-preserving LibreOffice/Calibre path times out. This is the same
        # antiword text fallback used by the native DOC Reader conversion.
        text_html = work / "antiword-fallback.html"
        doc_to_html_fallback(source, text_html)
        epub.unlink(missing_ok=True)
        try:
            convert_to_epub(text_html)
        except Exception as fallback_error:
            raise RuntimeError(
                f"DOC conversion failed ({type(primary_error).__name__}: {primary_error}); "
                f"antiword EPUB fallback failed ({type(fallback_error).__name__}: {fallback_error})"
            ) from fallback_error
    return epub


def validate_office_search_index_expanded_size(expanded_bytes: int) -> None:
    if expanded_bytes > OFFICE_MAX_SEARCH_INDEX_EXPANDED_BYTES:
        raise ValueError("office search index exceeds the bounded Reader Worker text limit")


def validate_office_gzip_search_index(path: Path) -> int:
    expanded_bytes = 0
    with gzip.open(path, "rb") as stream:
        while chunk := stream.read(1024 * 1024):
            expanded_bytes += len(chunk)
            validate_office_search_index_expanded_size(expanded_bytes)
    return expanded_bytes


def _validate_office_bundle_search_index(manifest, bundle):
    search_path = (manifest.get("search_index") or {}).get("path")
    if search_path != "epub-search-index.json.gz":
        raise ValueError("office bundle has an unexpected search-index path")
    validate_office_gzip_search_index(bundle / search_path)


def _office_chapter_bytes(chapter):
    return int(chapter.get("bytes") or 0)


def validate_office_chapter_budget(manifest: dict, bundle: Path | None = None) -> None:
    chapters = manifest.get("chapters", [])
    search_index_bytes = int((manifest.get("search_index") or {}).get("bytes") or 0)
    if (not isinstance(chapters, list) or len(chapters) > OFFICE_MAX_CHAPTERS
            or sum(_office_chapter_bytes(chapter) for chapter in chapters) > OFFICE_MAX_TOTAL_CHAPTER_BYTES
            or search_index_bytes > OFFICE_MAX_SEARCH_INDEX_BYTES):
        raise ValueError("office chapter stream exceeds the Reader manifest/search budget")
    if any(_office_chapter_bytes(chapter) > OFFICE_MAX_CHAPTER_BYTES for chapter in chapters):
        raise ValueError("office chapter exceeds the bounded browser chapter limit")
    if bundle is not None:
        _validate_office_bundle_search_index(manifest, bundle)


def select_records(path: Path, revisions: dict, max_bytes: int, extension_filter: str) -> list[dict]:
    records = decode_search_payload(json.loads(path.read_text(encoding="utf-8")))
    selected = []
    for record in records:
        extension = str(record.get("Extension") or "").lower().lstrip(".")
        size = int(record.get("Size") or 0)
        if extension != extension_filter or (max_bytes and size > max_bytes):
            continue
        repo = str(record.get("Repo") or "")
        revision = str(revisions.get(repo) or "")
        if repo and revision:
            selected.append({"repo": repo, "path": relative_path(record), "revision": revision, "source_bytes": size})
    selected.sort(key=lambda item: (item["repo"], item["path"]))
    return selected


def _build_office_bundle(item, extension, source, source_digest, work, bundle, token, bucket):
    legacy_html = None
    if extension == "doc":
        try:
            legacy_html = read_bytes(f"documents/office/doc/{source_digest}/document.html", token, bucket)
            print(f"using legacy native DOC fallback for {item['repo']}/{item['path']}")
        except FileNotFoundError:
            pass
    chapter_source = office_to_epub(
        source, extension, work, source_password(item["repo"], item["path"]),
        legacy_html=legacy_html, title=Path(item["path"]).stem)
    manifest = build_bundle(chapter_source, bundle)
    validate_office_chapter_budget(manifest, bundle)
    return manifest


def _write_chm_manifest(bundle, manifest):
    (bundle / 'chapter-manifest.json').write_text(
        json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2) + '\n', encoding='utf-8')


def _copy_converted_chm_bundle(converted, converted_root, source_digest, bundle):
    if converted.get('source_sha256') != source_digest:
        raise ValueError('CHM converter downloaded bytes different from the pinned input')
    if not converted.get("chapter_manifest") or converted.get("chapter_bundle_error"):
        raise RuntimeError(converted.get("chapter_bundle_error") or "CHM chapter stream was not produced")
    source_chapter_dir = converted_root / Path(converted["chapter_manifest"]).parent
    shutil.copytree(source_chapter_dir, bundle)
    manifest = json.loads((bundle / "chapter-manifest.json").read_text(encoding="utf-8"))
    # Older converter manifests may name a native fallback absent from the bundle.
    if 'fallback' in manifest:
        manifest = {key: value for key, value in manifest.items() if key != 'fallback'}
        _write_chm_manifest(bundle, manifest)
    return manifest


def _build_chm_bundle(item, extension, source, source_digest, source_size, work, bundle):
    contract = bucket_conversion_contract(item["repo"], item["path"], extension, item["source_bytes"])
    if contract is None:
        raise ValueError("no CHM conversion contract")
    conversion_profile, mode, output_name = contract
    converted_root = work / "converted"
    try:
        converted = convert_item({
            "key": f"{item['repo']}\0{item['path']}", "repo": item["repo"], "path": item["path"],
            "extension": extension, "source_revision": item["revision"], "source_url": source_url(
                item["repo"], item["revision"], item["path"]), "source_bytes": item["source_bytes"],
            "profile": conversion_profile, "reader_mode": mode, "output_name": output_name,
        }, converted_root, exact_chm_input=(source, source_digest, source_size))
        manifest = _copy_converted_chm_bundle(converted, converted_root, source_digest, bundle)
    except Exception as primary_error:
        # Recover static pages when Calibre cannot convert the source container.
        recovered = work / "recovered.epub"
        try:
            recover_chm(source, recovered, Path(item["path"]).stem)
            manifest = build_bundle(recovered, bundle, preserve_toc_targets=True)
            print(f"CHM recovery fallback succeeded: {item['repo']}/{item['path']}")
        except Exception as recovery_error:
            raise RuntimeError(
                f"CHM conversion failed ({type(primary_error).__name__}: {primary_error}); "
                f"recovery failed ({type(recovery_error).__name__}: {recovery_error})"
            ) from recovery_error
    return manifest


def _download_build_source(item, source, token):
    pinned_digest = item.get('source_sha256')
    expected_bytes = item.get('source_bytes')
    if not (isinstance(expected_bytes, int) and expected_bytes > 0):
        expected_bytes = None
    location = source_url(item["repo"], item["revision"], item["path"])
    if pinned_digest is None or expected_bytes is None:
        download(location, source, token)
        with source.open('rb') as stream:
            source_digest = hashlib.file_digest(stream, 'sha256').hexdigest()
    else:
        source_digest = download(location, source, token, expected_bytes=expected_bytes)
    source_size = source.stat().st_size
    if pinned_digest is not None and (pinned_digest != source_digest
            or (expected_bytes is not None and expected_bytes != source_size)):
        raise ValueError('downloaded ebook differs from the exact rebuild source')
    return source_digest, source_size


def _build_kindle_bundle(source, pinned_digest, work, bundle, kindle_unpacker):
    if pinned_digest is None:
        raise ValueError('native Kindle candidate requires a pinned source')
    try:
        from . import reader_kindle_native
    except ImportError:
        import reader_kindle_native
    chapter_source, native = reader_kindle_native.convert(source, work, kindle_unpacker)
    try:
        manifest = build_bundle(chapter_source, bundle, preserve_toc_targets=True, verified_toc=native)
    except ET.ParseError as error:
        raise ValueError('native Kindle EPUB XML is malformed') from error
    reader_kindle_native.verify_bundle(native, bundle, manifest)
    return manifest, reader_kindle_native.CANDIDATE_PROFILE


def _build_plain_bundle(extension, source, work, bundle):
    chapter_source = source
    if extension != "epub":
        chapter_source = work / "chapter-source.epub"
        subprocess.run(["ebook-convert", str(source), str(chapter_source), "--flow-size", "0"],
                       check=True, timeout=600)
    return build_bundle(chapter_source, bundle)


def _bind_conversion_profile(bundle, manifest, profile):
    manifest = {**manifest, 'conversion_profile': profile}
    _write_chm_manifest(bundle, manifest)
    return manifest

def _validate_profile_bundle(bundle, manifest, profile):
    """Require a complete, locally verified bundle before profile publication."""
    if manifest.get('conversion_profile') != profile:
        raise ProfileValidationError('profile bundle lacks its exact conversion profile')
    try:
        from .report_office_chapter_coverage import verify_bundle_payload
        from .reader_kindle_native import _document_anchors, _raw_html_anchors
    except ImportError:
        from report_office_chapter_coverage import verify_bundle_payload
        from reader_kindle_native import _document_anchors, _raw_html_anchors
    manifest_raw = (bundle / 'chapter-manifest.json').read_bytes()
    search_ref = manifest.get('search_index')
    if not isinstance(search_ref, dict):
        raise ProfileValidationError('profile bundle lacks a complete search index')
    search_raw = (bundle / search_ref['path']).read_bytes()
    first_raw = (bundle / manifest['chapters'][0]['path']).read_bytes()
    verify_bundle_payload({'chapter_count': len(manifest['chapters'])},
                          manifest_raw, search_raw, first_raw)
    for chapter in manifest['chapters']:
        raw = (bundle / chapter['path']).read_bytes()
        if len(raw) != chapter['bytes'] or hashlib.sha256(raw).hexdigest() != chapter['sha256']:
            raise ProfileValidationError('profile bundle chapter bytes differ from manifest')
    anchors = {}
    for row in manifest.get('toc', []):
        fragment = row.get('fragment', '')
        if not fragment:
            continue
        chapter = manifest['chapters'][row['chapter'] - 1]
        path = chapter['path']
        if path not in anchors:
            text = (bundle / path).read_text(encoding='utf-8')
            try:
                anchors[path] = _document_anchors(text)
            except Exception:
                anchors[path] = _raw_html_anchors(text)
        if anchors[path].get(fragment) != 1:
            raise ProfileValidationError('profile bundle TOC anchor is missing or ambiguous')




def _build_profile(extension, pinned_digest, native_epub_profile, profile_upgrade=False):
    if (native_epub_profile or profile_upgrade) and extension == 'epub' and pinned_digest is None:
        raise ValueError('native EPUB candidate requires a pinned source')
    if native_epub_profile or profile_upgrade:
        target = ebook_upgrade_profile(extension)
        if target is not None:
            return target
    return chapter_profile(extension)


def _bundle_uploads(bundle, root):
    uploads = {}
    for path in sorted(item for item in bundle.rglob("*") if item.is_file()):
        uploads[f"{root}/{path.relative_to(bundle).as_posix()}"] = str(path)
    return uploads


def build_one(item: dict, work: Path, token: str | None, bucket: str, *,
              kindle_unpacker: Path | None = None, native_epub_profile: bool = False,
              profile_upgrade: bool = False, relocate=None) -> tuple[dict, dict[str, str]]:
    work.mkdir(parents=True, exist_ok=True)
    extension = item["extension"]
    source = work / f"source.{extension}"
    pinned_digest = item.get('source_sha256')
    source_digest, source_size = _download_build_source(item, source, token)
    if relocate is not None:
        relocated = relocate(item, source_digest)
        if relocated is not None:
            return relocated, {}
    profile = _build_profile(extension, pinned_digest, native_epub_profile, profile_upgrade)
    bundle = work / "bundle"
    root_extension = extension
    try:
        if (kindle_unpacker is not None or profile_upgrade) and extension in {'mobi', 'azw3'}:
            if kindle_unpacker is None:
                raise ValueError('native MOBI/AZW3 profile upgrade requires KindleUnpack')
            manifest, profile = _build_kindle_bundle(source, pinned_digest, work, bundle, kindle_unpacker)
        elif extension in OFFICE_EXTENSIONS:
            manifest = _build_office_bundle(item, extension, source, source_digest, work, bundle, token, bucket)
            root_extension = "epub"
        elif extension == "chm":
            manifest = _build_chm_bundle(item, extension, source, source_digest, source_size, work, bundle)
        else:
            manifest = _build_plain_bundle(extension, source, work, bundle)
    except ProfileValidationError:
        raise
    except ValueError as error:
        if profile_upgrade:
            raise ProfileValidationError(str(error)) from error
        raise
    if extension == 'chm' or extension == 'epub' or profile != chapter_profile(extension):
        # Bind the conversion profile to the immutable chapter manifest, even
        # if all rendered chapter bytes happen to be unchanged.
        manifest = _bind_conversion_profile(bundle, manifest, profile)
    if profile_upgrade or (extension == 'epub' and profile == V10_EPUB_PROFILE):
        try:
            _validate_profile_bundle(bundle, manifest, profile)
        except ProfileValidationError:
            raise
        except ValueError as error:
            raise ProfileValidationError(str(error)) from error
    version = bundle_version(bundle)
    root = f"chapters/ebook/{root_extension}/{source_digest}/{version}"
    # The conversion EPUB is a local input to the chapter builder, not a
    # published reader asset. Existing fallback entries remain untouched until
    # a future explicit index update; this producer never deletes old objects.
    uploads = _bundle_uploads(bundle, root)
    return {
        "key": f"{item['repo']}\0{item['path']}", "repo": item["repo"], "path": item["path"],
        "source_extension": extension, "extension": root_extension, "source_revision": item["revision"],
        "source_sha256": source_digest,
        "source_bytes": source_size, "mode": "chapter-stream", "bucket": bucket,
        "profile": profile,
        "root": root, "manifest": f"{root}/chapter-manifest.json",
        "chapter_count": len(manifest["chapters"]),
        "search_index": f"{root}/epub-search-index.json.gz",
    }, uploads


def _validate_work_limits(args):
    if args.limit < 0 or args.max_source_bytes < 0:
        raise ValueError("limit and max-source-bytes must be non-negative")
    if not 1 <= args.workers <= 4:
        raise ValueError("workers must be between 1 and 4")
    if args.shard_count < 1 or not 0 <= args.shard_index < args.shard_count:
        raise ValueError("invalid shard")


def _previous_index(args, token, extension, root_prefix, index_name, *, canonical=None):
    previous = existing_index(args.bucket, token, root_prefix, index_name)
    if args.shard_count > 1:
        canonical = existing_index(args.bucket, token, root_prefix) if canonical is None else canonical
        try:
            from .reader_stream_index import merge_indexes
        except ImportError:
            from reader_stream_index import merge_indexes
        previous = merge_indexes(previous, canonical.get("files", []), canonical.get("failures", []),
                                 "ebook-chapter-stream-index")
        previous = {**previous, **{field: [e for e in previous.get(field, [])
                    if str(e.get("source_extension") or Path(e["key"].split("\0")[-1]).suffix.lstrip(".")).lower() == extension
                    and shard_for(e["key"], args.shard_count) == args.shard_index]
                    for field in ("files", "failures")}}
    return previous


def _verify_prior_chm_profiles(previous, profile_keys, extension, previous_profile_keys=None):
    prior = {entry['key']: entry for entry in previous['files']}
    prior_check = (chm_profile_upgrade if extension == 'chm'
                   else lambda value: ebook_profile_upgrade(extension, value) is not None)
    previous_profile_keys = previous_profile_keys or {}
    if not set(previous_profile_keys) <= set(profile_keys):
        raise ValueError('canonical profile proof changed before conversion')
    if any(not prior_check(prior.get(key, {}).get('profile'))
           or prior[key].get('source_sha256') != previous_profile_keys.get(key, sha)
           or prior[key].get('fallback') or prior[key].get('object') for key, sha in profile_keys.items()):
        raise ValueError('canonical profile proof changed before conversion')


def _chm_profile_keys(args, extension, previous):
    if args.chm_profile_proof is None:
        return {}
    if (extension not in {'chm', 'epub', 'mobi', 'azw3', 'fb2'} or args.shard_count not in (1, 8)
            or not args.apply or not args.strict or args.retry_failures or args.failed_only):
        raise ValueError('profile proof requires a strict, non-retry profile apply')
    proof = json.loads(args.chm_profile_proof.read_text(encoding='utf-8'))
    profile_keys = proof['profile_keys']
    if not isinstance(profile_keys, dict) or any(not isinstance(sha, str) or not re.fullmatch('[0-9a-f]{64}', sha)
                                                for sha in profile_keys.values()):
        raise ValueError('invalid CHM profile proof')
    previous_keys = proof.get('previous_profile_keys', {})
    if (not isinstance(previous_keys, dict)
            or any(key not in profile_keys or not isinstance(sha, str) or not re.fullmatch('[0-9a-f]{64}', sha)
                   for key, sha in previous_keys.items())):
        raise ValueError('invalid CHM profile proof')
    if args.shard_count > 1:
        profile_keys = {key: digest for key, digest in profile_keys.items()
                        if shard_for(key, args.shard_count) == args.shard_index}
        previous_keys = {key: digest for key, digest in previous_keys.items() if key in profile_keys}
    _verify_prior_chm_profiles(previous, profile_keys, extension, previous_keys)
    return profile_keys


def _bind_profile_sources(selected, profile_keys):
    """Bind each selected profile source to its proof-pinned byte digest."""
    bound = []
    for item in selected:
        key = f"{item['repo']}\0{item['path']}"
        if key not in profile_keys:
            raise ValueError('profile upgrade selected a source outside the reviewed proof')
        digest = profile_keys[key]
        if item.get('source_sha256') not in (None, digest):
            raise ValueError('profile upgrade source checksum differs from the pinned proof')
        bound.append({**item, 'source_sha256': digest})
    return bound


def _publish_selected(args, selected, previous, extension, expected_profile, profile_keys, token, index_path,
                      *, lookup=None, retired_keys=(), relocations=None):
    converted, failed, hard_failed = 0, 0, 0
    retirements = set(retired_keys or ())
    hints = relocations or {}
    tombstones = (retired_index_keys(lookup, retirements)
                  | retired_index_keys(previous, retirements))

    def accept(entry):
        return (entry.get('profile') == expected_profile
                and bool(entry.get('root')) and bool(entry.get('manifest')))

    with tempfile.TemporaryDirectory(prefix="reader-epub-") as directory:
        root = Path(directory)

        def build_selected(pair):
            index, item = pair
            item["extension"] = extension
            key = f"{item['repo']}\0{item['path']}"
            base_index = lookup if lookup is not None else previous
            try:
                old = matching_relocation(base_index, item, hint=hints.get(key),
                                          retired_keys=retirements, accept=accept)
                if old is not None:
                    entry, uploads = relocated_entry(old, item), {}
                else:
                    def relocate(_item, digest):
                        match = matching_relocation(base_index, _item, digest=digest,
                                                    retired_keys=retirements, accept=accept)
                        return relocated_entry(match, _item) if match is not None else None
                    options = {}
                    if retirements or hints:
                        options["relocate"] = relocate
                    entry, uploads = build_one(item, root / str(index), token, args.bucket,
                                               profile_upgrade=getattr(args, 'profile_upgrade', False),
                                               kindle_unpacker=getattr(args, 'kindle_unpacker', None),
                                               **options)
                if ((getattr(args, 'profile_upgrade', False) or extension == 'chm')
                        and entry.get('profile') != expected_profile):
                    raise ValueError('converted chapter profile differs from the pinned target')
                if entry['key'] in profile_keys and entry['source_sha256'] != profile_keys[entry['key']]:
                    raise ValueError('profile upgrade source checksum differs from the pinned source')
                return item, entry, uploads, None
            except Exception as error:
                failure = {
                    "key": key,
                    "repo": item["repo"], "path": item["path"],
                    "source_revision": item["revision"],
                    "source_extension": extension,
                    "profile": expected_profile,
                    "error": f"{type(error).__name__}: {error}",
                }
                if getattr(args, 'profile_upgrade', False):
                    digest = profile_keys.get(failure['key'], item.get('source_sha256'))
                    if isinstance(digest, str) and re.fullmatch('[0-9a-f]{64}', digest):
                        failure['source_sha256'] = digest
                if unsupported_ebook_failure(failure):
                    failure['failure_kind'] = 'unsupported-source'
                return item, None, None, failure

        for start in range(0, len(selected), 10):
            uploads, entries, failures = {}, [], []
            pairs = list(enumerate(selected[start:start + 10], start))
            with ThreadPoolExecutor(max_workers=args.workers, thread_name_prefix="chapter-convert") as executor:
                for item, entry, files, failure in executor.map(build_selected, pairs):
                    if failure:
                        failures.append(failure)
                        failed += 1
                        if (failure.get('failure_kind') == 'unsupported-source'
                                or (getattr(args, 'profile_upgrade', False)
                                    and failure['error'].startswith('ProfileValidationError:'))):
                            pass
                        else:
                            hard_failed += 1
                        print(f"failed: {item['repo']}/{item['path']}: {failure['error']}", flush=True)
                    else:
                        if extension == 'chm':
                            entry = preserve_existing_chm_fallback(previous, entry)
                        entries.append(entry)
                        uploads.update(files)
                        converted += 1
                        base_index = lookup if lookup is not None else previous
                        tombstones.update(matching_retired_keys(
                            base_index, item, entry.get('source_sha256'), retirements))
            checkpoint_work = root / f"checkpoint-{start}"
            checkpoint_work.mkdir()
            extra = {}
            if tombstones or previous.get('retired_keys'):
                extra['retired_keys'] = sorted(tombstones)
                extra['persist_tombstones'] = getattr(args, 'shard_count', 1) > 1
            previous = publish_checkpoint(args.bucket, index_path, previous,
                                          entries, failures, uploads, checkpoint_work, token,
                                          apply=args.apply, kind="ebook-chapter-stream-index", **extra)
            print(f"checkpoint={index_path} converted={converted} failures={failed}", flush=True)
            for index, _ in pairs:
                shutil.rmtree(root / str(index), ignore_errors=True)
    return failed, hard_failed


def _plan_selected_sources(args, revisions, extension, previous, token):
    records = [item for item in select_records(args.search_data, revisions, args.max_source_bytes, extension)
               if shard_for(f"{item['repo']}\0{item['path']}", args.shard_count) == args.shard_index]
    selected, plan = pending_chapter_sources(records, previous, extension, token,
        retry_failures=args.retry_failures, failed_only=args.failed_only,
        profile_upgrade=getattr(args, 'profile_upgrade', False))
    if args.limit:
        selected = selected[:args.limit]
    return selected, plan


def main() -> int:
    args = parse_args()
    _validate_work_limits(args)
    token = os.environ.get("HF_TOKEN")
    extension = args.extension.lower().lstrip(".")
    if extension not in SUPPORTED_EXTENSIONS:
        raise ValueError(f"unsupported ebook extension: {extension}")
    profile_upgrade = getattr(args, 'profile_upgrade', False)
    kindle_unpacker = getattr(args, 'kindle_unpacker', None)
    if profile_upgrade and extension not in {'epub', 'mobi', 'azw3', 'fb2'}:
        raise ValueError('profile upgrade supports only epub, mobi, azw3 and fb2')
    if kindle_unpacker is not None and extension in {'mobi', 'azw3'}:
        if not kindle_unpacker.is_file() or kindle_unpacker.is_symlink():
            raise ValueError('kindle unpacker must be an exact local file')
    if profile_upgrade and extension in {'mobi', 'azw3'} and not args.plan_only:
        if kindle_unpacker is None:
            raise ValueError('native MOBI/AZW3 profile upgrade requires --kindle-unpacker')
    revisions = json.loads(args.revisions.read_text(encoding="utf-8"))
    retired_keys, relocations = source_change_metadata(args.search_data)
    root_prefix = OFFICE_ROOT if extension in OFFICE_EXTENSIONS else f"chapters/ebook/{extension}"
    index_name = "index.json" if args.shard_count == 1 else f"index-{args.shard_index:02d}.json"
    canonical = (existing_index(args.bucket, token, root_prefix)
                 if args.shard_count > 1 else None)
    previous = _previous_index(args, token, extension, root_prefix, index_name, canonical=canonical)
    lookup = canonical if canonical is not None else previous
    if args.failed_only and not args.retry_failures:
        raise ValueError("--failed-only requires --retry-failures")
    expected_profile = chapter_profile(extension, profile_upgrade)
    profile_keys = _chm_profile_keys(args, extension, previous)
    if (profile_upgrade and args.apply and args.strict
            and args.chm_profile_proof is None):
        raise ValueError('guarded ebook profile apply requires --profile-proof')
    selected, plan = _plan_selected_sources(args, revisions, extension, previous, token)
    if profile_upgrade and args.chm_profile_proof is not None:
        selected = _bind_profile_sources(selected, profile_keys)
    if args.plan_only:
        print(json.dumps({"kind": "epub-chapter-plan", "extension": extension,
                          "profile": expected_profile, **plan, "selected": len(selected)}, ensure_ascii=False), flush=True)
        return 0
    if not selected:
        if args.chm_profile_proof is not None:
            raise ValueError('guarded CHM apply selected no work; refusing follow-up publication')
        print("no pending chapter sources")
        return 0
    failed, hard_failed = _publish_selected(
        args, selected, previous, extension, expected_profile,
        profile_keys, token, f"{root_prefix}/{index_name}",
        lookup=lookup, retired_keys=retired_keys, relocations=relocations)
    return 1 if args.strict and hard_failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
