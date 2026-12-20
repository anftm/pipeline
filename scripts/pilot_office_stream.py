#!/usr/bin/env python3
"""Build incremental DOC/DOCX/ODT/RTF Reader document streams."""

from __future__ import annotations

import argparse
import html
import hashlib
import json
import os
import signal
import shutil
import subprocess
import tempfile
import urllib.request
from pathlib import Path

from huggingface_hub import HfFileSystem, batch_bucket_files

try:
    from .convert_reader_assets import decode_html_source, sanitize_html
    from .reader_assets import decode_search_payload, relative_path, source_url
    from .reader_stream_index import (matching_relocation, matching_retired_keys,
                                      relocated_entry, source_change_metadata)
except ImportError:
    from convert_reader_assets import decode_html_source, sanitize_html
    from reader_assets import decode_search_payload, relative_path, source_url
    from reader_stream_index import (matching_relocation, matching_retired_keys,
                                     relocated_entry, source_change_metadata)


BUCKET = "vomebook/reader-assets-v2"
EXTENSIONS = {"doc", "docx", "odt", "rtf"}
CHECKPOINT_SIZE = 25
LIBREOFFICE_TIMEOUT_SECONDS = 600


def args():
    p = argparse.ArgumentParser()
    p.add_argument("--search-data", type=Path, default=Path("output/search_data.json"))
    p.add_argument("--revisions", type=Path, default=Path("state/commits.json"))
    p.add_argument("--extension", default="all")
    p.add_argument("--limit", type=int, default=0)
    p.add_argument("--bucket", default=BUCKET)
    p.add_argument("--apply", action="store_true")
    return p.parse_args()


def download(url, target, token):
    request = urllib.request.Request(url)
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(request, timeout=180) as response:
        target.write_bytes(response.read())


def index(bucket, root, token):
    try:
        fs = HfFileSystem(token=token)
        with fs.open(f"hf://buckets/{bucket}/{root}/index.json", "rb") as stream:
            value = json.loads(stream.read().decode())
        return value if isinstance(value, dict) and isinstance(value.get("files"), list) else {"files": []}
    except (FileNotFoundError, OSError, ValueError, json.JSONDecodeError):
        return {"files": []}


def run_libreoffice(command: list[str], profile: Path,
                    timeout_seconds: int | None = None) -> None:
    """Run one conversion in an isolated profile and clean up hung children."""
    timeout_seconds = timeout_seconds or LIBREOFFICE_TIMEOUT_SECONDS
    if timeout_seconds < 1:
        raise ValueError("LibreOffice timeout must be positive")
    profile.mkdir(parents=True, exist_ok=True)
    full_command = [command[0], f"-env:UserInstallation={profile.as_uri()}", *command[1:]]
    process = subprocess.Popen(
        full_command,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        stdout, stderr = process.communicate(timeout=timeout_seconds)
    except subprocess.TimeoutExpired as error:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.communicate()
        raise subprocess.TimeoutExpired(full_command, timeout_seconds) from error
    if process.returncode:
        raise subprocess.CalledProcessError(process.returncode, full_command, stdout, stderr)


def publish_checkpoint(bucket: str, category: str, root: Path, merged: dict,
                       failures: dict, uploads: dict[str, str], token: str | None,
                       apply: bool) -> None:
    index_file = root / "index.json"
    index_file.write_text(json.dumps({
        "version": 1,
        "kind": "office-document-stream-index",
        "files": [merged[key] for key in sorted(merged)],
        "failures": [failures[key] for key in sorted(failures) if key not in merged],
    }, ensure_ascii=False, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    uploads[f"{category}/index.json"] = str(index_file)
    if apply:
        batch_bucket_files(bucket, add=[(local, remote) for remote, local in sorted(uploads.items())], token=token)
        uploads.clear()


def converted_output(directory: Path, extension: str) -> Path:
    """Find LibreOffice's output even when it normalizes the input basename."""
    candidates = sorted(directory.glob(f"*.{extension}"))
    if len(candidates) == 1:
        return candidates[0]
    expected = directory / f"source.{extension}"
    if expected.is_file():
        return expected
    if not candidates:
        raise FileNotFoundError(f"LibreOffice produced no .{extension} output in {directory}")
    raise RuntimeError(f"LibreOffice produced multiple .{extension} outputs: {candidates}")


def looks_like_html(source: Path) -> bool:
    sample = source.read_bytes()[:4096].lstrip(b"\xef\xbb\xbf \t\r\n").lower()
    return sample.startswith((b"<!doctype html", b"<html", b"<body"))


def doc_to_html_fallback(source: Path, output: Path) -> None:
    """Extract readable text from legacy DOC files LibreOffice cannot open."""
    result = subprocess.run(
        ["antiword", "-m", "UTF-8.txt", str(source)],
        check=True,
        capture_output=True,
        timeout=180,
    )
    text = result.stdout.decode("utf-8", "replace")
    if not text.strip():
        raise RuntimeError("antiword produced no DOC text")
    document = "<html><body><pre>" + html.escape(text) + "</pre></body></html>"
    output.write_text(sanitize_html(document, allow_relative=False), encoding="utf-8")


def records(path, revisions, extension):
    rows = decode_search_payload(json.loads(path.read_text(encoding="utf-8")))
    output = []
    for row in rows:
        ext = str(row.get("Extension") or "").lower().lstrip(".")
        if ext not in EXTENSIONS or (extension != "all" and ext != extension):
            continue
        repo = str(row.get("Repo") or "")
        if repo and revisions.get(repo):
            output.append({"repo": repo, "path": relative_path(row), "extension": ext, "revision": revisions[repo]})
    return sorted(output, key=lambda x: (x["extension"], x["repo"], x["path"]))


def build(item, work, token, bucket, *, relocate=None):
    work.mkdir(parents=True, exist_ok=True)
    source = work / f"source.{item['extension']}"
    download(source_url(item["repo"], item["revision"], item["path"]), source, token)
    source_hash = hashlib.sha256(source.read_bytes()).hexdigest()
    if relocate is not None:
        relocated = relocate(item, source_hash)
        if relocated is not None:
            return relocated, {}
    ext = item["extension"]
    if ext == "docx":
        output, name = source, "document.docx"
    elif ext == "doc" and looks_like_html(source):
        output = work / "document.html"
        output.write_text(sanitize_html(decode_html_source(source), allow_relative=False), encoding="utf-8")
        name = "document.html"
    elif ext == "doc":
        out = work / "docx"
        out.mkdir()
        try:
            run_libreoffice(["libreoffice", "--headless", "--convert-to", "docx", "--outdir", str(out), str(source)], work / "libreoffice-profile")
            output, name = converted_output(out, "docx"), "document.docx"
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired, FileNotFoundError):
            output = work / "document.html"
            doc_to_html_fallback(source, output)
            name = "document.html"
    else:
        out = work / "html"
        out.mkdir()
        run_libreoffice(["libreoffice", "--headless", "--convert-to", "html", "--outdir", str(out), str(source)], work / "libreoffice-profile")
        generated = converted_output(out, "html")
        output = work / "document.html"
        output.write_text(sanitize_html(decode_html_source(generated), allow_relative=False), encoding="utf-8")
        name = "document.html"
    digest = hashlib.sha256(output.read_bytes()).hexdigest()
    root = f"documents/office/{ext}/{source_hash}"
    object_path = f"{root}/{name}"
    manifest_path = f"{root}/document-manifest.json"
    manifest = work / "document-manifest.json"
    manifest.write_text(json.dumps({"kind": "office-document-stream", "version": 1, "source_extension": ext, "source_sha256": source_hash, "path": name, "bytes": output.stat().st_size, "sha256": digest}, sort_keys=True, indent=2) + "\n")
    return {"key": f"{item['repo']}\0{item['path']}", "repo": item["repo"], "path": item["path"], "extension": ext, "source_revision": item["revision"], "source_sha256": source_hash, "mode": "document-stream", "bucket": bucket, "object": object_path, "manifest": manifest_path, "bytes": output.stat().st_size, "sha256": digest}, {object_path: str(output), manifest_path: str(manifest)}


def _validate_options(a):
    if a.limit < 0:
        raise ValueError("limit must be non-negative")
    ext = a.extension.lower().lstrip(".")
    if ext != "all" and ext not in EXTENSIONS:
        raise ValueError(f"unsupported office extension: {ext}")
    return ext


def _category(ext):
    if ext == "all":
        raise ValueError("office worker must process one extension")
    return f"documents/office/{ext}"


def _load_published_state(bucket, category, token):
    old = index(bucket, category, token)
    merged = {e.get("key"): e for e in old.get("files", [])
              if isinstance(e, dict) and e.get("key")}
    failures = {e.get("key"): e for e in old.get("failures", [])
                if isinstance(e, dict) and e.get("key")}
    return merged, failures


def _item_key(item):
    return f"{item['repo']}\0{item['path']}"


def _process_item(key, item, number, root, token, bucket, merged, failures, entries, uploads,
                  source_revisions=None, *, relocate=None):
    try:
        from .reader_stream_index import stale_source_update
    except ImportError:
        from reader_stream_index import stale_source_update
    try:
        options = {"relocate": relocate} if relocate is not None else {}
        entry, files = build(item, root / str(number), token, bucket, **options)
    except Exception as error:
        failure = {
            "key": key, "repo": item["repo"], "path": item["path"],
            "source_revision": item["revision"],
            "error": f"{type(error).__name__}: {error}"[:1000],
        }
        if (not stale_source_update(merged.get(key), failure, source_revisions)
                and not stale_source_update(failures.get(key), failure, source_revisions)):
            failures[key] = failure
        print(f"failed: {item['repo']}/{item['path']}: {type(error).__name__}: {error}")
    else:
        if stale_source_update(merged.get(key), entry, source_revisions):
            return
        entries.append(entry)
        merged[key] = entry
        failures.pop(key, None)
        uploads.update(files)


def _report(entries, failures, apply):
    if not entries and not failures:
        print("no pending office sources")
        return 0
    print(f"processed {len(entries)} office stream(s), failures={len(failures)}")
    if not apply:
        print("report-only; pass --apply to publish")
    return 0


def main():
    a = args()
    ext = _validate_options(a)
    token = os.environ.get("HF_TOKEN")
    revisions = json.loads(a.revisions.read_text(encoding="utf-8"))
    retired_keys, relocations = source_change_metadata(a.search_data)
    retirements = set(retired_keys or ())
    hints = relocations or {}
    relocation_enabled = bool(retirements or hints)
    selected = records(a.search_data, revisions, ext)
    entries, uploads = [], {}
    with tempfile.TemporaryDirectory(prefix="reader-office-") as directory:
        root = Path(directory)
        category = _category(ext)
        try:
            from .reader_stream_index import (matching_relocation, matching_retired_keys,
                                              relocated_entry, source_revisions_authority,
                                              stale_source_update)
        except ImportError:
            from reader_stream_index import (matching_relocation, matching_retired_keys,
                                             relocated_entry, source_revisions_authority,
                                             stale_source_update)
        source_revisions = source_revisions_authority()
        merged, failures = _load_published_state(a.bucket, category, token)
        lookup = {"files": list(merged.values()), "failures": list(failures.values())}
        tombstones = retirements & (set(merged) | set(failures))
        for old_key in tombstones:
            merged.pop(old_key, None)
            failures.pop(old_key, None)
        checkpoint_count = 0

        def accept(entry):
            return (entry.get("mode") == "document-stream" and bool(entry.get("object"))
                    and bool(entry.get("manifest"))
                    and entry.get("bucket") in (None, a.bucket))

        for number, item in enumerate(selected):
            if a.limit and len(entries) >= a.limit: break
            key = _item_key(item)
            if merged.get(key, {}).get("source_revision") == item["revision"]:
                continue
            relocated = None
            if relocation_enabled:
                old = matching_relocation(lookup, item, hint=hints.get(key),
                                          retired_keys=retirements, accept=accept)
                if old is not None:
                    relocated = relocated_entry(old, item)
            if relocated is not None:
                if stale_source_update(merged.get(key), relocated, source_revisions):
                    continue
                entries.append(relocated)
                merged[key] = relocated
                failures.pop(key, None)
            else:
                def relocate(_item, digest):
                    match = matching_relocation(lookup, _item, digest=digest,
                                                retired_keys=retirements, accept=accept)
                    return relocated_entry(match, _item) if match is not None else None
                _process_item(key, item, number, root, token, a.bucket, merged, failures, entries, uploads,
                              source_revisions, relocate=relocate if relocation_enabled else None)
            if key in merged and merged[key].get("source_revision") == item["revision"]:
                tombstones.update(matching_retired_keys(
                    lookup, item, merged[key].get("source_sha256"), retirements))
                for old_key in tombstones:
                    merged.pop(old_key, None)
                    failures.pop(old_key, None)
            checkpoint_count += 1
            if checkpoint_count >= CHECKPOINT_SIZE:
                publish_checkpoint(a.bucket, category, root, merged, failures, uploads, token, a.apply)
                checkpoint_count = 0
        if checkpoint_count or entries or failures or tombstones:
            publish_checkpoint(a.bucket, category, root, merged, failures, uploads, token, a.apply)
        return _report(entries, failures, a.apply)


if __name__ == "__main__": raise SystemExit(main())
