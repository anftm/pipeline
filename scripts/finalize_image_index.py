#!/usr/bin/env python3
"""Merge owned image shards without dropping or rolling back canonical routes."""
from __future__ import annotations

import argparse
import json
import os
import re

import boto3
from botocore.config import Config

try:
    from .reader_image_avif import keeps_existing_profile
    from .reader_bucket_store import retry_s3
    from .reader_stream_index import (clean_index_tombstones, index_tombstones,
                                      shard_for, source_entry_is_current,
                                      source_revisions_authority, validate_index)
except ImportError:
    from reader_image_avif import keeps_existing_profile
    from reader_bucket_store import retry_s3
    from reader_stream_index import (clean_index_tombstones, index_tombstones,
                                     shard_for, source_entry_is_current,
                                     source_revisions_authority, validate_index)

ROOT = 'pages/image'
CANONICAL = ROOT + '/index-v2.json'


def _canonical_entries(canonical, *, allow_empty=False):
    validate_index(canonical, CANONICAL)
    current = {entry['key']: entry for entry in canonical['files']}
    if not current and not allow_empty:
        raise ValueError('canonical image index is empty')
    if len(current) != len(canonical['files']):
        raise ValueError('duplicate canonical image key')
    return current


def _validate_shard(number, shard, shard_count, seen_shards):
    if type(number) is not int or not 0 <= number < shard_count or number in seen_shards:
        raise ValueError('invalid or duplicate image shard')
    seen_shards.add(number)
    validate_index(shard, f'image shard {number}')


def _entry_supersedes(prior, entry, source_revisions=None):
    if prior is None or prior == entry:
        return True
    # A stale generation's result cannot replace different newer source content.
    if (source_revisions is not None
            and (prior.get('source_revision') != entry.get('source_revision')
                 or prior.get('source_sha256') != entry.get('source_sha256'))
            and not source_entry_is_current(entry, source_revisions)):
        return False
    # Never replace a canaried object with another profile for identical
    # bytes, even if an ordinary shard was re-encoded.
    if keeps_existing_profile(prior, entry):
        return False
    before, after = prior.get('checkpointed_at', ''), entry.get('checkpointed_at', '')
    # A timestamped new checkpoint may supersede an untimestamped
    # legacy row; a legacy or older shard can never roll it back.
    if not after:
        return False
    if before and before == after:
        raise ValueError('conflicting image checkpoint timestamps')
    if before and after < before:
        return False
    return True


def _merge_shard(current, number, shard, shard_count, source_revisions=None):
    seen = set()
    for entry in shard['files']:
        key = entry['key']
        if key in seen or shard_for(key, shard_count) != number:
            raise ValueError('duplicate or foreign key in image shard')
        seen.add(key)
        prior = current.get(key)
        if _entry_supersedes(prior, entry, source_revisions):
            current[key] = entry


def merge(canonical, shards, shard_count=8, *, source_revisions=None, tombstones=None):
    """Only newer, shard-owned checkpoints may replace a canonical mapping."""
    source_revisions = source_revisions_authority(source_revisions)
    retired = set(tombstones or ()) | index_tombstones(canonical)
    for number, shard in shards:
        _validate_shard(number, shard, shard_count, set())
        retired |= index_tombstones(shard)
    current = _canonical_entries(clean_index_tombstones(canonical, retired),
                                 allow_empty=bool(retired))
    seen_shards = set()
    for number, shard in sorted(shards):
        _validate_shard(number, shard, shard_count, seen_shards)
        _merge_shard(current, number, clean_index_tombstones(shard, retired),
                     shard_count, source_revisions)
    if not current:
        raise ValueError('canonical image index is empty')
    return {'version': 1, 'kind': 'image-stream-index',
            'files': [current[key] for key in sorted(current)]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true', help='publish after a successful merge')
    args = parser.parse_args()
    namespace, bucket = os.environ.get('HF_S3_BUCKET', 'vomebook/reader-assets-v2').rsplit('/', 1)
    client = boto3.client('s3', endpoint_url=f'https://s3.hf.co/{namespace}',
        aws_access_key_id=os.environ['HF_S3_ACCESS_KEY_ID'],
        aws_secret_access_key=os.environ['HF_S3_SECRET_ACCESS_KEY'],
        config=Config(region_name='us-east-1', s3={'addressing_style': 'path'},
                      retries={'mode': 'adaptive', 'max_attempts': 8}))

    def read(key):
        def load():
            response = client.get_object(Bucket=bucket, Key=key)
            try:
                return validate_index(json.loads(response['Body'].read()), key)
            finally:
                response['Body'].close()
        return retry_s3(load)

    # Existing canonical data must be readable. A missing or inaccessible index
    # is not an empty baseline and must never clear the active routes.
    canonical = read(CANONICAL)
    keys = []
    for page in client.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix=ROOT + '/index-v2-'):
        keys.extend(item['Key'] for item in page.get('Contents', [])
                    if re.fullmatch(re.escape(ROOT) + r'/index-v2-0[0-7]\.json', item['Key']))
    shards = [(int(key.rsplit('-', 1)[1].split('.')[0]), key, read(key)) for key in sorted(keys)]
    retired = index_tombstones(canonical)
    for _number, _key, payload in shards:
        retired |= index_tombstones(payload)
    cleaned_shards = []
    for number, key, payload in shards:
        cleaned = clean_index_tombstones(payload, retired)
        if args.apply and cleaned != payload:
            body = (json.dumps(cleaned, ensure_ascii=False, sort_keys=True, indent=2) + '\n').encode()
            retry_s3(lambda key=key, body=body: client.put_object(Bucket=bucket, Key=key, Body=body,
                                                                  ContentType='application/json'))
            if read(key) != cleaned:
                raise ValueError(f'image shard index readback failed: {key}')
        cleaned_shards.append((number, cleaned))
    result = merge(clean_index_tombstones(canonical, retired), cleaned_shards, tombstones=retired)
    print(f"image mappings={len(result['files'])} shard_indexes={len(shards)} apply={args.apply}")
    if args.apply and result != canonical:
        body = (json.dumps(result, ensure_ascii=False, sort_keys=True, indent=2) + '\n').encode()
        retry_s3(lambda: client.put_object(Bucket=bucket, Key=CANONICAL, Body=body,
                                          ContentType='application/json'))
        if read(CANONICAL) != result:
            raise ValueError('canonical image index readback failed')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
