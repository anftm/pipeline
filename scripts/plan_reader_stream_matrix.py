#!/usr/bin/env python3
"""Plan only Reader stream workers with pending source records."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path

from huggingface_hub import HfFileSystem

try:
    from .reader_assets import bucket_conversion_contract, decode_search_payload, relative_path
    from .reader_stream_index import merge_shards, reusable_entry, unchanged_sources, validate_index
    from .reader_bucket_store import retry_read
    from .pilot_media_stream import MEDIA_EXTENSIONS
except ImportError:
    from reader_assets import bucket_conversion_contract, decode_search_payload, relative_path
    from reader_stream_index import merge_shards, reusable_entry, unchanged_sources, validate_index
    from reader_bucket_store import retry_read
    from pilot_media_stream import MEDIA_EXTENSIONS


KINDS = {
    "image": {"extensions": ("jpg", "jpeg", "png", "bmp", "webp", "gif", "tif", "tiff"), "sharded": True},
    "media": {"extensions": ("audio", "video", "swf"), "sharded": True},
    "ebook": {"extensions": ("epub", "mobi", "azw3", "fb2", "chm"), "sharded": True},
    "office-chapters": {"extensions": ("doc", "docx", "odt", "rtf"), "sharded": False},
    "converted-ebook": {"extensions": ("mobi", "azw3", "fb2"), "sharded": False},
    "text": {"extensions": ("txt", "md", "markdown", "vcf", "ini"), "sharded": False},
    "office": {"extensions": ("doc", "docx", "odt", "rtf"), "sharded": False},
    "spreadsheet": {"extensions": ("xls", "xlsx", "csv", "ods"), "sharded": False},
    "web": {"extensions": ("html", "htm", "mht", "mhtml"), "sharded": False},
    "static-pdf": {"extensions": ("ppt", "pptx", "pps", "wps", "ps"), "sharded": False},
}


def args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--kind", choices=KINDS)
    p.add_argument("--extension", action="append", dest="extensions")
    p.add_argument("--media-extension", choices=("all", *sorted(MEDIA_EXTENSIONS)), default="all",
                   help="filter media source extension; --extension still selects audio/video/swf")
    p.add_argument("--search-data", type=Path, default=Path("output/search_data.json"))
    p.add_argument("--revisions", type=Path, default=Path("state/commits.json"))
    p.add_argument("--bucket", default="vomebook/reader-assets-v2")
    p.add_argument("--shard-count", type=int, default=8)
    p.add_argument("--shard-index", type=int, help="plan a single shard only")
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--retry-failures", action="store_true")
    p.add_argument("--verify-source-sha", action="store_true")
    p.add_argument("--report", type=Path)
    return p.parse_args()


def read_json(fs: HfFileSystem, bucket: str, path: str) -> dict:
    def load():
        with fs.open(f"hf://buckets/{bucket}/{path}", "rb") as stream:
            value = json.loads(stream.read().decode("utf-8"))
        if not isinstance(value, dict):
            raise ValueError(f"invalid Reader stream index: {bucket}/{path}")
        return validate_index(value, f"{bucket}/{path}")
    try:
        return retry_read(load)
    except FileNotFoundError:
        return {}


def source_extension(record: dict) -> str:
    return str(record.get("Extension") or "").lower().lstrip(".")


def _media_selection(record, ext, repo, rel, media_extension, wanted):
    if ext not in MEDIA_EXTENSIONS or (media_extension != "all" and ext != media_extension):
        return False, None
    contract = bucket_conversion_contract(repo, rel, ext, int(record.get("Size") or 0))
    media_kind = contract[1] if contract else ("swf" if ext == "swf" else "")
    # Media worker names are audio/video/swf, while source extensions vary.
    return media_kind in wanted, media_kind


def _validate_media_selection(kind, media_extension):
    if media_extension != "all" and (kind != "media" or media_extension not in MEDIA_EXTENSIONS):
        raise ValueError(f"unsupported media extension for {kind}: {media_extension}")


def selected_records(path: Path, revisions: dict, kind: str, wanted: set[str],
                     media_extension: str = "all") -> list[dict]:
    _validate_media_selection(kind, media_extension)
    records = decode_search_payload(json.loads(path.read_text(encoding="utf-8")))
    result = []
    for record in records:
        ext = source_extension(record)
        repo = str(record.get("Repo") or "")
        rel = relative_path(record)
        revision = str(revisions.get(repo) or "")
        if not repo or not revision:
            continue
        if kind == 'image' and int(record.get('Size') or 0) <= 0:
            # The image worker verifies the pinned source length before upload.
            continue
        if kind == "media":
            selected, media_kind = _media_selection(record, ext, repo, rel, media_extension, wanted)
            if not selected:
                continue
            ext = media_kind
        elif ext not in wanted:
            continue
        result.append({"key": f"{repo}\0{rel}", "extension": ext, "revision": revision})
    return result


def root_for(kind: str, extension: str) -> str:
    if kind == "image":
        return "pages/image"
    if kind == "media":
        return f"media/{extension}"
    if kind in {"ebook", "converted-ebook"}:
        return f"chapters/ebook/{extension}"
    if kind == "office-chapters":
        # Office sources are normalized to EPUB chapters, so all four source
        # extensions share one canonical index and one GC-visible namespace.
        return "chapters/ebook/epub"
    return {
        "text": "documents/text",
        "office": f"documents/office/{extension}",
        "spreadsheet": f"documents/spreadsheet/{extension}",
        "web": f"documents/web/{extension}",
        "static-pdf": f"documents/pdf/{extension}",
    }[kind]


def _add_completed_entry(completed, entry, field, profile):
    if isinstance(entry, dict) and entry.get("key"):
        if field == "files" and not reusable_entry(entry):
            return
        if profile is not None and entry.get("profile") != profile:
            return
        completed[entry["key"]] = entry.get("source_revision")


def completed_entries(index: dict, retry_failures: bool = False,
                      profile: str | None = None) -> dict[str, str]:
    completed = {}
    fields = ("files",) if retry_failures else ("files", "failures")
    for field in fields:
        for entry in index.get(field, []):
            _add_completed_entry(completed, entry, field, profile)
    if retry_failures:
        for failure in index.get('failures', []):
            if profile is None or failure.get('profile') in (None, profile):
                completed.pop(failure['key'], None)
    return completed


def _wanted_extensions(a):
    if a.shard_count < 1:
        raise ValueError("shard-count must be positive")
    shard_index = getattr(a, 'shard_index', None)
    if shard_index is not None and (not KINDS[a.kind]['sharded'] or not 0 <= shard_index < a.shard_count):
        raise ValueError('shard-index requires a valid sharded format and shard number')
    config = KINDS[a.kind]
    requested = set(a.extensions or config["extensions"])
    wanted = set(config["extensions"]) if "all" in requested else requested
    invalid = wanted - set(config["extensions"])
    if invalid:
        raise ValueError(f"unsupported extensions: {sorted(invalid)}")
    return config, wanted, shard_index


def _image_indexes(fs, a, root):
    try:
        from .pilot_image_page_stream import shard_baseline
    except ImportError:
        from pilot_image_page_stream import shard_baseline
    canonical = read_json(fs, a.bucket, f'{root}/index-v2.json')
    if not canonical:
        raise ValueError('canonical image index is missing')
    indexes = [read_json(fs, a.bucket, f'{root}/index-v2-{shard:02d}.json')
               for shard in range(a.shard_count)]
    baselines = [shard_baseline(index or {'files': []}, canonical, number, a.shard_count)
                 for number, index in enumerate(indexes)]
    combined = {'files': [entry for index in baselines for entry in index['files']],
                'failures': [entry for index in baselines for entry in index.get('failures', [])]}
    return indexes, baselines, combined


def _stream_indexes(fs, a, root, extension, candidates):
    canonical = read_json(fs, a.bucket, f'{root}/index.json')
    indexes = [read_json(fs, a.bucket, f'{root}/index-{shard:02d}.json')
               for shard in range(a.shard_count)]
    source_extensions = {extension}
    if a.kind == "media":
        source_extensions = {str(x["key"].rsplit(".", 1)[-1]).lower() for x in candidates}
    combined = merge_shards(canonical, [(number, index) for number, index in enumerate(indexes) if index],
                            "stream-index", source_extensions, a.shard_count)
    return indexes, combined


def _unchanged_candidates(a, candidates, combined, expected, token):
    if a.verify_source_sha:
        # Reuse must obey the same profile gate as completion: a bundle
        # from another profile is stale even when its bytes match.
        # An explicit or future retry must not be suppressed by a
        # same-SHA success from before the recorded failure.
        failed_keys = {entry['key'] for entry in combined.get('failures', [])}
        reuse = {**combined, "files": [entry for entry in combined.get("files", [])
                 if entry['key'] not in failed_keys
                 and (expected is None or entry.get("profile") == expected)]}
        return unchanged_sources(candidates, reuse, token)
    return set()


def _pending_shards(a, shard_index, indexes, baselines, combined, candidates, expected, unchanged, extension, include):
    pending_count = 0
    for shard in range(a.shard_count):
        if shard_index is not None and shard != shard_index:
            continue
        index = baselines[shard] if a.kind == 'image' else indexes[shard]
        completed = completed_entries(index, a.retry_failures, expected)
        if a.kind != 'image':
            completed.update(completed_entries(combined, a.retry_failures, expected))
        pending = [x for x in candidates if completed.get(x["key"]) != x["revision"] and
                    x["key"] not in unchanged and
                    int.from_bytes(hashlib.sha256(x["key"].encode()).digest()[:8], "big") % a.shard_count == shard]
        pending_count += len(pending)
        if pending:
            include.append({"extension": extension, "shard": shard})
    return pending_count


def _plan_sharded(fs, a, extension, candidates, expected, token, shard_index, include):
    root = root_for(a.kind, extension)
    baselines = None
    if a.kind == 'image':
        indexes, baselines, combined = _image_indexes(fs, a, root)
    else:
        indexes, combined = _stream_indexes(fs, a, root, extension, candidates)
    unchanged = _unchanged_candidates(a, candidates, combined, expected, token)
    pending_count = _pending_shards(a, shard_index, indexes, baselines, combined, candidates,
                                    expected, unchanged, extension, include)
    return {"extension": extension, "sources": len(candidates), "pending": pending_count,
            "unchanged_sha": len(unchanged), "checkpoint_failures": len(combined.get("failures", []))}


def _plan_unsharded(fs, a, extension, candidates, expected, token, include):
    index = read_json(fs, a.bucket, f"{root_for(a.kind, extension)}/index.json")
    if a.kind == 'static-pdf':
        try:
            from .pilot_static_pdf_stream import pending_sources as static_pending
        except ImportError:
            from pilot_static_pdf_stream import pending_sources as static_pending
        pending, unchanged = static_pending(candidates, index, extension, token,
                                             retry_failures=a.retry_failures)
        pending_count = len(pending)
    else:
        completed = completed_entries(index, a.retry_failures, expected)
        pending_count = sum(completed.get(x['key']) != x['revision'] for x in candidates)
    if pending_count:
        include.append({"extension": extension})
    return {"extension": extension, "sources": len(candidates),
            "pending": pending_count, "checkpoint_failures": len(index.get("failures", [])),
            **({'unchanged_sha': len(unchanged)} if a.kind == 'static-pdf' else {})}


def _write_matrix(a, include, summaries):
    a.output.parent.mkdir(parents=True, exist_ok=True)
    a.output.write_text(json.dumps({"include": include}, separators=(",", ":")) + "\n", encoding="utf-8")
    print(json.dumps({"include": include}, ensure_ascii=False))
    if a.report:
        a.report.parent.mkdir(parents=True, exist_ok=True)
        a.report.write_text(json.dumps({"kind": a.kind, "extensions": summaries}, ensure_ascii=False,
                                      indent=2) + "\n", encoding="utf-8")
        for summary in summaries:
            print(json.dumps(summary, ensure_ascii=False))


def main() -> int:
    a = args()
    config, wanted, shard_index = _wanted_extensions(a)
    revisions = json.loads(a.revisions.read_text(encoding="utf-8"))
    records = selected_records(a.search_data, revisions, a.kind, wanted,
                               getattr(a, "media_extension", "all"))
    token = os.environ.get("HF_TOKEN")
    fs = HfFileSystem(token=token)
    chapter_profile = None
    if a.kind in {"ebook", "office-chapters"}:
        try:
            from .pilot_epub_chapters import chapter_profile
        except ImportError:
            from pilot_epub_chapters import chapter_profile
    include = []
    summaries = []
    for extension in sorted(wanted):
        candidates = [item for item in records if item["extension"] == extension]
        expected = chapter_profile(extension) if chapter_profile else None
        if config["sharded"]:
            summary = _plan_sharded(fs, a, extension, candidates, expected, token, shard_index, include)
        else:
            summary = _plan_unsharded(fs, a, extension, candidates, expected, token, include)
        summaries.append(summary)
    _write_matrix(a, include, summaries)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
