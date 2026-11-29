"""Offline legacy catalog plan for one missing canonical CHM chapter route. No store or apply."""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import gzip
import hashlib
import json
from pathlib import Path
import re
from typing import BinaryIO

from . import reader_image_history_catalog as catalog, reader_lifecycle as lifecycle

BUCKET = lifecycle.READER_ASSETS_BUCKET
MAX_INDEX_BYTES = 48 * 1024 * 1024


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


@dataclass(frozen=True)
class ChmSelection:
    """Independent SHA-256 pins of the canonical index wire and UTF-8 repo-NUL-path key."""
    index_sha256: str
    key_sha256: str

    def __post_init__(self):
        for value in (self.index_sha256, self.key_sha256):
            if not isinstance(value, str) or not re.fullmatch('[0-9a-f]{64}', value):
                raise ValueError('full CHM selection digests required')


def _selected(index_wire, selection):
    if (not isinstance(selection, ChmSelection) or not isinstance(index_wire, bytes)
            or len(index_wire) > MAX_INDEX_BYTES or _sha(index_wire) != selection.index_sha256):
        raise ValueError('canonical CHM index wire differs')
    index = json.loads(index_wire.decode('utf-8'), object_pairs_hook=catalog._unique)
    if (not isinstance(index, dict) or index.get('kind') != 'ebook-chapter-stream-index'
            or type(index.get('version')) is not int or index['version'] != 1
            or not isinstance(index.get('files'), list) or not isinstance(index.get('failures'), list)):
        raise ValueError('invalid canonical CHM index')
    matches = []
    for row in index['files']:
        if not isinstance(row, dict) or not isinstance(row.get('key'), str):
            raise ValueError('invalid canonical row key')
        if _sha(row['key'].encode()) == selection.key_sha256:
            matches.append(row)
    if len(matches) != 1:
        raise ValueError('CHM selection missing or ambiguous')
    row, = matches
    key = row['key']
    if any(not isinstance(f, dict) or not isinstance(f.get('key'), str) or f['key'] == key
           for f in index['failures']):
        raise ValueError('ambiguous canonical failure')
    repo, sep, path = key.partition('\0')
    if (not sep or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9][A-Za-z0-9._-]*', repo)
            or any(s in ('', '.', '..') for s in path.split('/')) or '\\' in path
            or any(ord(c) < 32 or ord(c) == 127 for c in path) or not path.lower().endswith('.chm')
            or (row.get('repo'), row.get('path')) != (repo, path)
            or (row.get('extension'), row.get('source_extension'), row.get('mode')) != ('chm', 'chm', 'chapter-stream')
            or not isinstance(row.get('source_revision'), str) or not re.fullmatch('[0-9a-f]{40}', row['source_revision'])
            or row.get('bucket') != BUCKET or 'fallback' in row):
        raise ValueError('expected one exact canonical CHM row without fallback')
    root = row.get('root')
    if (not isinstance(root, str) or not re.fullmatch('chapters/ebook/chm/[0-9a-f]{64}/[0-9a-f]{16}', root)
            or root.split('/')[3] != row.get('source_sha256') or row.get('manifest') != root + '/chapter-manifest.json'):
        raise ValueError('CHM manifest does not bind the exact source bundle')
    return row


def _route(row):
    path = row['manifest']
    return {'s': 2, 'm': 'e', 'b': BUCKET, 'p': path, 'cb': BUCKET, 'c': path}


def _add(before, row):
    if row['key'] in before['f']:
        raise ValueError('CHM key already present; not an addition')
    before['f'][row['key']] = _route(row)


def plan(source: BinaryIO, target: BinaryIO, *, selection: ChmSelection, index_wire: bytes,
         before_sidecar: bytes, after_sidecar: bytes, expected_parent_sha256: str, now: str) -> dict:
    """Verify supplied gzip wires, then stream a successor to a caller-owned local sink."""
    if not isinstance(expected_parent_sha256, str) or not re.fullmatch('[0-9a-f]{64}', expected_parent_sha256):
        raise ValueError('exact catalog parent digest required')
    row = _selected(index_wire, selection)
    before, after = map(catalog._sidecar, (before_sidecar, after_sidecar))
    before_sha = _sha(catalog._encode(before, sort_keys=True))
    before_refs = catalog._refs(lifecycle.sidecar_references(before))
    _add(before, row)
    after_sha = _sha(catalog._encode(after, sort_keys=True))
    if _sha(catalog._encode(before, sort_keys=True)) != after_sha:
        raise ValueError('sidecars differ from the exact one-key CHM addition')
    after_refs = catalog._refs(lifecycle.sidecar_references(after))
    del before, after
    result = catalog._stream_successor(source, target, now=now, after_sidecar=after_sidecar,
        change=catalog._ChmManifestAddition((BUCKET, row['manifest'])), expected_parent_sha256=expected_parent_sha256,
        verified_delta=(before_sha, after_sha, before_refs, after_refs))
    return {**result, 'before_packed_sha256': _sha(before_sidecar),
            'index_sha256': selection.index_sha256, 'key_sha256': selection.key_sha256,
            'source_revision': row['source_revision'], 'source_sha256': row['source_sha256'],
            'added_reference': {'bucket': BUCKET, 'path': row['manifest']}, 'publication_authorized': False}


def _wire(path, limit):
    with path.open('rb') as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ValueError('oversized metadata wire')
    return raw


def main():
    parser = argparse.ArgumentParser(description='Offline plan only: stream the local catalog once; discard target.')
    for name in ('parent', 'before', 'index'):
        parser.add_argument('--' + name, type=Path, required=True)
        parser.add_argument('--' + name + '-sha256', required=True)
    parser.add_argument('--key-sha256', required=True)
    parser.add_argument('--now', required=True, help='fixed timezone-aware plan timestamp')
    args = parser.parse_args()
    selection = ChmSelection(args.index_sha256, args.key_sha256)
    index = _wire(args.index, MAX_INDEX_BYTES)
    before = _wire(args.before, catalog.MAX_SIDECAR_BYTES)
    if _sha(before) != args.before_sha256:
        raise ValueError('before-sidecar wire differs')
    candidate = catalog._sidecar(before)
    _add(candidate, _selected(index, selection))
    after = gzip.compress(catalog._encode(candidate, sort_keys=True), compresslevel=9, mtime=0)
    del candidate
    with args.parent.open('rb') as source, open('/dev/null', 'wb') as sink:
        result = plan(source, sink, index_wire=index, selection=selection, before_sidecar=before,
                      after_sidecar=after, expected_parent_sha256=args.parent_sha256, now=args.now)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()
