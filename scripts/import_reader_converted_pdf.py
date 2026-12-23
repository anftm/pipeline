#!/usr/bin/env python3
"""Import a locally converted PDF into the Reader static-PDF stream format.

Chaoxing PDZ books require the Windows ssReader renderer, so they are converted
locally instead of in CI.  This tool pins the exact source revision and source
bytes, validates the converted PDF, uploads the immutable object and manifest,
and updates the canonical static-pdf index through the normal checkpoint CAS.
Run without --apply first to inspect the planned entry.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import tempfile
from pathlib import Path

try:
    from .reader_assets import CONVERTIBLE_EXTENSIONS, READER_ASSETS_BUCKET, canonical_json
    from .reader_stream_index import publish_checkpoint, read_index
except ImportError:
    from reader_assets import CONVERTIBLE_EXTENSIONS, READER_ASSETS_BUCKET, canonical_json
    from reader_stream_index import publish_checkpoint, read_index


LOCAL_PDF_EXTENSIONS = frozenset({"pdz", "caj", "kdh", "nh"})
REV = re.compile(r"[0-9a-f]{40}\Z")
SHA = re.compile(r"[0-9a-f]{64}\Z")
MAX_CONVERTED_BYTES = 2 * 1024 * 1024 * 1024


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True)
    parser.add_argument("--path", required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--extension", default="")
    parser.add_argument("--source-file", type=Path,
                        help="original downloaded source file used to derive SHA-256/size")
    parser.add_argument("--source-sha256", default="",
                        help="pinned source SHA-256 when the original file is unavailable")
    parser.add_argument("--source-bytes", type=int, default=0)
    parser.add_argument("--pdf", type=Path, required=True, help="locally converted PDF")
    parser.add_argument("--bucket", default=READER_ASSETS_BUCKET)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--output", type=Path, help="optional JSON plan/result path")
    return parser.parse_args()


def hash_file(path: Path) -> tuple[str, int]:
    digest, size = hashlib.sha256(), 0
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def validate_pdf(path: Path) -> tuple[bytes, str, int]:
    size = path.stat().st_size
    if size <= 0 or size > MAX_CONVERTED_BYTES:
        raise ValueError("converted PDF is not a bounded PDF file")
    raw = path.read_bytes()
    if not raw.startswith(b"%PDF-"):
        raise ValueError("converted PDF is not a bounded PDF file")
    from pypdf import PdfReader
    if len(PdfReader(path).pages) < 1:
        raise ValueError("converted PDF has no pages")
    return raw, hashlib.sha256(raw).hexdigest(), len(raw)


def source_identity(args: argparse.Namespace) -> tuple[str, int]:
    if args.source_file is not None:
        digest, size = hash_file(args.source_file)
        if args.source_sha256 and args.source_sha256 != digest:
            raise ValueError("source SHA-256 differs from --source-sha256")
        if args.source_bytes and args.source_bytes != size:
            raise ValueError("source size differs from --source-bytes")
        return digest, size
    if not SHA.fullmatch(args.source_sha256) or type(args.source_bytes) is not int or args.source_bytes <= 0:
        raise ValueError("provide --source-file or exact --source-sha256/--source-bytes")
    return args.source_sha256, args.source_bytes


def make_entry(args: argparse.Namespace, source_sha256: str, source_bytes: int,
               pdf_raw: bytes, pdf_sha256: str) -> tuple[dict, dict, dict[str, bytes]]:
    path_extension = Path(args.path).suffix.lower().lstrip(".")
    extension = str(args.extension or path_extension).lower().lstrip(".")
    if path_extension and path_extension != extension:
        raise ValueError("extension differs from source path suffix")
    if extension not in LOCAL_PDF_EXTENSIONS or extension not in CONVERTIBLE_EXTENSIONS:
        raise ValueError(f"unsupported locally converted PDF extension: {extension}")
    contract = CONVERTIBLE_EXTENSIONS[extension]
    if contract[1:] != ("pdf", "document.pdf"):
        raise ValueError(f"extension {extension} is not a PDF source contract")
    key = f"{args.repo}\0{args.path}"
    root = f"documents/pdf/{extension}/{source_sha256}"
    object_path = f"{root}/document.pdf"
    manifest_path = f"{root}/document-manifest.json"
    manifest = {
        "kind": "static-pdf-document-stream", "version": 1,
        "source_extension": extension, "source_sha256": source_sha256,
        "path": "document.pdf", "bytes": len(pdf_raw), "sha256": pdf_sha256,
        "conversion_profile": contract[0], "conversion_origin": "local-converted-pdf",
    }
    manifest_raw = canonical_json(manifest, pretty=True)
    entry = {
        "key": key, "repo": args.repo, "path": args.path, "extension": extension,
        "source_revision": args.revision, "source_sha256": source_sha256,
        "source_bytes": source_bytes, "profile": contract[0],
        "mode": "pdf", "bucket": args.bucket, "object": object_path,
        "manifest": manifest_path, "bytes": len(pdf_raw), "sha256": pdf_sha256,
    }
    return entry, manifest, {object_path: pdf_raw, manifest_path: manifest_raw}


def run(args: argparse.Namespace) -> dict:
    if (not args.repo or not args.path or "\0" in args.repo or "\0" in args.path
            or args.path.startswith("/") or ".." in args.path.split("/")
            or not REV.fullmatch(args.revision)):
        raise ValueError("exact repo/path and immutable 40-hex revision are required")
    source_sha256, source_bytes = source_identity(args)
    pdf_raw, pdf_sha256, pdf_bytes = validate_pdf(args.pdf)
    if pdf_bytes != len(pdf_raw):
        raise ValueError("converted PDF size mismatch")
    entry, manifest, files = make_entry(args, source_sha256, source_bytes, pdf_raw, pdf_sha256)
    extension = entry["extension"]
    path = f"documents/pdf/{extension}/index.json"
    token = os.environ.get("HF_TOKEN")
    if args.apply and not token:
        raise RuntimeError("HF_TOKEN is required with --apply")
    previous = read_index(args.bucket, path, token, "static-pdf-stream-index")
    with tempfile.TemporaryDirectory(prefix="reader-converted-pdf-") as directory:
        work = Path(directory)
        uploads = {}
        for remote, raw in files.items():
            local = work / remote.replace("/", "_")
            local.write_bytes(raw)
            uploads[remote] = str(local)
        payload = publish_checkpoint(
            args.bucket, path, previous, [entry], [], uploads, work, token,
            apply=args.apply, kind="static-pdf-stream-index",
        )
    result = {
        "version": 1, "kind": "reader-converted-pdf-import",
        "source_key": entry["key"], "extension": extension,
        "source_revision": entry["source_revision"],
        "source_sha256": source_sha256, "source_bytes": source_bytes,
        "object": entry["object"], "manifest": entry["manifest"],
        "pdf_bytes": len(pdf_raw), "pdf_sha256": pdf_sha256,
        "index": path, "profile": entry["profile"],
        "applied": bool(args.apply), "remote_writes": 1 if args.apply else 0,
        "index_entries": len(payload.get("files", [])),
    }
    return result


def main() -> int:
    args = parse_args()
    result = run(args)
    text = json.dumps(result, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    if args.output:
        args.output.write_text(text, encoding="utf-8")
    print(text, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
