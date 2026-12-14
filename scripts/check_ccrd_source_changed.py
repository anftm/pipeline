#!/usr/bin/env python3
"""Check legacy CCRD rebuild inputs only before raw activation."""

from __future__ import annotations

import os
import re
import tempfile
from pathlib import Path

from huggingface_hub import BucketFile, HfApi
from huggingface_hub.utils import get_session

try:
    from .ccrd_index_contract import (
        HUB, LEGACY_SOURCES, decode_legacy_json, read_exact_hub_json, require_legacy_manifest,
        require_legacy_space, require_legacy_space_unchanged,
    )
    from .ccrd_source_override import CORPUS_MIGRATION_VERSION, CORPUS_PATH, download_override
except ImportError:
    from ccrd_index_contract import (
        HUB, LEGACY_SOURCES, decode_legacy_json, read_exact_hub_json, require_legacy_manifest,
        require_legacy_space, require_legacy_space_unchanged,
    )
    from ccrd_source_override import CORPUS_MIGRATION_VERSION, CORPUS_PATH, download_override


BUCKET = 'vomebook/ccrd-index'
CURRENT_PATH = 'current.json'
BUILDER_SHA256 = 'ed3cfbb2af5871c8a5d368512e939aa4164aebd71f43e1ff9af6cde3e0a02fac'
SOURCE_ARCHIVE_SHA256 = 'a6b1615054303740e892e535e3c9a6d4f4805ac572f7f1577b10685249a862f1'


def write_output(changed: bool) -> None:
    output = os.environ.get("GITHUB_OUTPUT", "")
    if output:
        with open(output, "a", encoding="utf-8") as handle:
            handle.write(f"changed={'true' if changed else 'false'}\n")
    print(f"CCRD source changed: {changed}")


def read_current(client, api, token: str, path: Path) -> dict | None:
    try:
        entries = read_exact_hub_json(client, token, 'POST', f'/api/buckets/{BUCKET}/paths-info',
                                      json={'paths': [CURRENT_PATH]})
        if entries == []:
            return None  # Successful exact bucket lookup, not a download/HTTP error.
        if not isinstance(entries, list) or len(entries) != 1:
            raise ValueError('unexpected current pointer lookup')
        item = BucketFile(**entries[0])
        if (item.type != 'file' or item.path != CURRENT_PATH or type(item.size) is not int or item.size <= 0
                or not isinstance(item.xet_hash, str) or not re.fullmatch(r'[0-9a-f]{64}', item.xet_hash)):
            raise ValueError('unexpected current pointer metadata')
        api.download_bucket_files(BUCKET, files=[(item, path)], token=token, raise_on_missing_files=True)
    except Exception:
        raise RuntimeError('cannot verify CCRD current manifest; refusing legacy check') from None
    try:
        raw = path.read_bytes()
        if len(raw) != item.size:
            raise ValueError('unexpected current pointer length')
        manifest = decode_legacy_json(raw)
    except (OSError, ValueError):
        raise RuntimeError('CCRD current manifest is unreadable; refusing legacy check') from None
    if not isinstance(manifest, dict):
        raise ValueError('CCRD current manifest is not an object; refusing legacy check')
    require_legacy_manifest(manifest)
    databases = manifest.get('databases')
    if (type(manifest.get('format')) is not int or manifest['format'] != 1
            or not isinstance(databases, dict) or set(databases) != LEGACY_SOURCES
            or not all(isinstance(value, dict) for value in databases.values())):
        raise ValueError('CCRD current manifest is not a two-source legacy manifest; refusing legacy check')
    return manifest


def needs_rebuild(manifest: dict | None, workdir: Path) -> bool:
    # Builder, corpus and migration changes invalidate the generation even if the
    # override is unchanged. None means a confirmed missing bucket pointer.
    if (manifest is None
            or (manifest.get('builder') or {}).get('sha256') != BUILDER_SHA256
            or (manifest.get('source_archive') or {}).get('sha256') != SOURCE_ARCHIVE_SHA256
            or manifest.get('corpus_migration') != CORPUS_MIGRATION_VERSION):
        return True
    details = download_override(workdir / 'source.txt')
    recorded = manifest.get('source_overrides', {}).get(str(CORPUS_PATH), {}).get('sha256')
    return recorded != details['sha256']


def main() -> int:
    token = os.environ.get('HF_TOKEN', '')
    client = get_session()
    revision = require_legacy_space(client, token)
    api = HfApi(endpoint=HUB, headers={'Cache-Control': 'no-cache'})
    with tempfile.TemporaryDirectory(prefix='ccrd-source-check-') as directory:
        workdir = Path(directory)
        changed = needs_rebuild(read_current(client, api, token, workdir / CURRENT_PATH), workdir)
    require_legacy_space_unchanged(client, token, revision)
    write_output(changed)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
