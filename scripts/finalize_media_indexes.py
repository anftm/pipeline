#!/usr/bin/env python3
"""Merge media shard indexes into canonical audio/video/SWF indexes."""

from __future__ import annotations

import json
import os
import argparse
import re

import boto3
from botocore.config import Config

try:
    from .reader_stream_index import (clean_index_tombstones, index_tombstones,
                                      merge_shards, validate_index)
    from .pilot_media_stream import MEDIA_EXTENSIONS
    from .reader_assets import bucket_conversion_contract
    from .reader_bucket_store import retry_s3
except ImportError:
    from reader_stream_index import (clean_index_tombstones, index_tombstones,
                                     merge_shards, validate_index)
    from pilot_media_stream import MEDIA_EXTENSIONS
    from reader_assets import bucket_conversion_contract
    from reader_bucket_store import retry_s3


KINDS = ("audio", "video", "swf")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--kind", choices=KINDS, action="append")
    args = parser.parse_args()
    namespace, bucket = os.environ.get("HF_S3_BUCKET", "vomebook/reader-assets-v2").rsplit("/", 1)
    client = boto3.client(
        "s3", endpoint_url=f"https://s3.hf.co/{namespace}",
        aws_access_key_id=os.environ["HF_S3_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["HF_S3_SECRET_ACCESS_KEY"],
        config=Config(region_name="us-east-1", s3={"addressing_style": "path"},
                      retries={"mode": "adaptive", "max_attempts": 8}),
    )
    for kind in args.kind or KINDS:
        root = f"media/{kind}"
        keys = []
        for page in client.get_paginator("list_objects_v2").paginate(
                Bucket=bucket, Prefix=f"{root}/index-"):
            keys.extend(item["Key"] for item in page.get("Contents", [])
                        if re.fullmatch(re.escape(root) + r"/index-0[0-7]\.json", item["Key"]))
        if not keys:
            continue
        def read(key):
            def load():
                response = client.get_object(Bucket=bucket, Key=key)
                try:
                    return validate_index(json.loads(response["Body"].read()), key)
                finally:
                    response["Body"].close()
            try:
                return retry_s3(load)
            except FileNotFoundError:
                if key != f"{root}/index.json":
                    raise
                return {"files": [], "failures": []}

        canonical = read(f"{root}/index.json")
        shards = []
        for key in sorted(keys):
            shards.append((int(key.rsplit("-", 1)[1].split(".")[0]), key, read(key)))
        retired = index_tombstones(canonical)
        for _number, _key, payload in shards:
            retired |= index_tombstones(payload)
        cleaned_canonical = clean_index_tombstones(canonical, retired)
        cleaned_shards = []
        for number, key, payload in shards:
            cleaned = clean_index_tombstones(payload, retired)
            if cleaned != payload:
                body = (json.dumps(cleaned, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()
                retry_s3(lambda key=key, body=body: client.put_object(
                    Bucket=bucket, Key=key, Body=body, ContentType="application/json"))
                if read(key) != cleaned:
                    raise ValueError(f"shard index readback failed: {key}")
            cleaned_shards.append((number, cleaned))
        extensions = {ext for ext in MEDIA_EXTENSIONS
                      if (bucket_conversion_contract("", "", ext) or (None, None))[1] == kind}
        merged = merge_shards(cleaned_canonical, cleaned_shards, "media-stream-index", extensions, tombstones=retired)
        body = (json.dumps(merged, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()
        retry_s3(lambda: client.put_object(Bucket=bucket, Key=f"{root}/index.json", Body=body,
                                          ContentType="application/json"))
        if read(f"{root}/index.json") != merged:
            raise ValueError(f"canonical media index readback failed: {root}")
        print(f"{kind}: merged {len(merged['files'])} files, {len(merged['failures'])} failures from {len(keys)} shard indexes")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
