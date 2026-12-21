#!/usr/bin/env python3
"""S3 adapter for current Reader buckets."""

from __future__ import annotations

import concurrent.futures
import gzip
import json
import os
import posixpath
import random
import re
import tempfile
import time
import threading
from pathlib import Path
from urllib.parse import quote

try:
    from .shared import batch_bucket_files_with_retry
    from .reader_gc_cache import cacheable, configured_cache, RequestPacer
except ImportError:
    from shared import batch_bucket_files_with_retry
    from reader_gc_cache import cacheable, configured_cache, RequestPacer


class S3NotFound(FileNotFoundError):
    pass


# Parsed cache entries depend on graph_json's filtering semantics. Version 1
# omitted nested text references, so it must never be reused by the corrected
# scanner even when the underlying object's ETag is unchanged.
GRAPH_JSON_CACHE_FORMAT = 'graph-json-v2'


def _validate_expected_bytes(expected_bytes: int | None) -> None:
    if expected_bytes is not None and (type(expected_bytes) is not int or expected_bytes <= 0):
        raise ValueError('expected_bytes must be a positive int')


def _identity_encoding(value) -> bool:
    return isinstance(value, str) and value.strip().lower() == 'identity'


def _check_exact_digest_response(status, headers, expected_bytes: int) -> None:
    headers = {name.lower(): value for name, value in headers.items()}
    if (status != 200 or 'content-range' in headers
            or not _identity_encoding(headers.get('content-encoding', 'identity'))
            # Chunked transfer framing does not encode the object bytes.
            or headers.get('transfer-encoding', 'chunked').strip().lower() != 'chunked'
            or headers.get('content-type', '').split(';', 1)[0].strip().lower() == 'multipart/byteranges'):
        raise ValueError('Reader digest requires a full unencoded HTTP 200 GET')
    if 'content-length' in headers:
        length = headers['content-length']
        if not isinstance(length, str) or not re.fullmatch(r'[0-9]+', length) or int(length) != expected_bytes:
            raise ValueError('Reader digest Content-Length disagrees with expected_bytes')


def _exact_digest(chunks, expected_bytes: int) -> str:
    import hashlib
    value = hashlib.sha256()
    remaining = expected_bytes
    for chunk in chunks:
        remaining -= len(chunk)
        if remaining < 0:
            raise ValueError('Reader digest body exceeds expected_bytes')
        value.update(chunk)
    if remaining:
        raise ValueError('Reader digest body is shorter than expected_bytes')
    return value.hexdigest()


def _s3_digest_chunks(body, remaining: int):
    # Probe for EOF without requesting more than one byte beyond the bound.
    while True:
        chunk = body.read(min(1024 * 1024, remaining + 1))
        if chunk == b'':
            return
        remaining -= len(chunk)
        yield chunk


def resolver_retry_delay(error: BaseException, attempt: int) -> int:
    """Use HF's explicit reset countdown, including the response-body form."""
    response = getattr(error, "response", None)
    headers = getattr(response, "headers", {}) or {}
    retry_after = headers.get("Retry-After") or headers.get("retry-after")
    if retry_after:
        try:
            return min(300, max(1, int(float(retry_after))))
        except (OverflowError, TypeError, ValueError):
            pass
    from httpx import ResponseNotRead
    try:
        body = getattr(response, 'text', '')
    except ResponseNotRead:
        # Exact streaming reads never load an error response just for a retry hint.
        body = ''
    details = f"{error} {body}"
    match = re.search(r"\bretry\s+after\s+(\d+(?:\.\d+)?)\s+seconds\b", details, re.IGNORECASE)
    if match:
        return min(300, max(1, int(float(match.group(1)))))
    return min(120, 2 ** min(attempt, 7))


def retry_read(operation):
    import httpx
    from huggingface_hub.errors import HfHubHTTPError
    for attempt in range(12):
        try:
            return operation()
        except (HfHubHTTPError, httpx.HTTPStatusError) as error:
            status = getattr(error.response, "status_code", None)
            if status not in {408, 429, 500, 502, 503, 504} or attempt == 11:
                raise
            delay = resolver_retry_delay(error, attempt)
        except httpx.TransportError:
            if attempt == 11:
                raise
            delay = min(120, 2 ** attempt)
        print(f"transient Reader bucket read error; retrying in {delay}s "
              f"(attempt {attempt + 1}/12)", flush=True)
        time.sleep(delay + random.uniform(0, 1.5))


class HubBucketStore:
    """Current bucket API access with independent credentials for OCR inputs."""

    def __init__(self):
        from huggingface_hub import HfApi
        self.api = HfApi(token=os.environ.get("HF_TOKEN"))
        self.object_sizes = {}
        self.inventory_progress = None
        self.resolver_lock = threading.Lock()
        self.resolver_next = 0.0

    def pace_resolver(self):
        # The resolver quota is shared by concurrent graph readers in one run.
        with self.resolver_lock:
            now = time.monotonic()
            wait = max(0, self.resolver_next - now)
            self.resolver_next = max(now, self.resolver_next) + 0.3
        if wait:
            time.sleep(wait)

    def token(self, bucket):
        if bucket.startswith("melsm/"):
            return os.environ.get("HF_INPUT_TOKEN")
        return os.environ.get("HF_TOKEN")

    def list_files(self, bucket: str, prefixes: tuple[str, ...]) -> set[str]:
        files = set()
        for prefix in prefixes:
            def listing(prefix=prefix):
                return list(self.api.list_bucket_tree(
                    bucket, prefix=prefix or None, recursive=True, token=self.token(bucket)))
            for item in retry_read(listing):
                if item.type == "file":
                    files.add(item.path)
                    size = getattr(item, "size", None)
                    if type(size) is int and size >= 0:
                        self.object_sizes[(bucket, item.path)] = size
                    if self.inventory_progress and len(files) % 50000 == 0:
                        self.inventory_progress(bucket, len(files))
        return files

    def read_bytes(self, bucket: str, path: str) -> bytes:
        from huggingface_hub.utils import get_session, hf_raise_for_status
        token = self.token(bucket)
        def read():
            self.pace_resolver()
            response = get_session().get(
                f"https://huggingface.co/buckets/{bucket}/resolve/{quote(path, safe='/')}",
                headers={"Authorization": f"Bearer {token}"} if token else {},
                follow_redirects=True, timeout=120)
            if response.status_code == 404:
                raise FileNotFoundError(path)
            hf_raise_for_status(response)
            return response.content
        return retry_read(read)

    def put_json(self, bucket: str, path: str, payload: dict) -> None:
        with tempfile.TemporaryDirectory(prefix="reader-gc-state-") as directory:
            target = Path(directory) / "state.json"
            target.write_text(json.dumps(payload, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
            batch_bucket_files_with_retry(bucket, [(str(target), path)], self.token(bucket))

    def read_graph_json(self, bucket: str, path: str, parser=None):
        from huggingface_hub.utils import get_session, hf_raise_for_status
        try:
            from .reader_gc_stream import graph_json
        except ImportError:
            from reader_gc_stream import graph_json
        parser = parser or graph_json
        token = self.token(bucket)
        def read():
            self.pace_resolver()
            with get_session().stream("GET", f"https://huggingface.co/buckets/{bucket}/resolve/{quote(path, safe='/')}",
                    headers={"Authorization": f"Bearer {token}"} if token else {},
                    follow_redirects=True, timeout=120) as response:
                if response.status_code == 404:
                    raise FileNotFoundError(path)
                hf_raise_for_status(response)
                return parser(response.iter_bytes(), path.endswith(".gz"))
        return retry_read(read)

    def digest(self, bucket: str, path: str, *, expected_bytes: int | None = None) -> str:
        """Hash the object; expected_bytes opts into an exact, unencoded GET."""
        import hashlib
        from huggingface_hub.utils import get_session, hf_raise_for_status
        _validate_expected_bytes(expected_bytes)
        token = self.token(bucket)
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        if expected_bytes is not None:
            headers.update({'Accept-Encoding': 'identity', 'Cache-Control': 'no-cache'})

        def read_digest():
            self.pace_resolver()
            with get_session().stream("GET", f"https://huggingface.co/buckets/{bucket}/resolve/{quote(path, safe='/')}",
                    headers=headers, follow_redirects=True, timeout=120) as response:
                if expected_bytes is not None:
                    # Preserve HTTP errors for retry_read without using the Hub
                    # status helper, which may read/decode an error body.
                    if response.status_code >= 400:
                        response.raise_for_status()
                    _check_exact_digest_response(response.status_code, response.headers, expected_bytes)
                    return _exact_digest(response.iter_raw(), expected_bytes)
                hf_raise_for_status(response)
                digest = hashlib.sha256()
                for chunk in response.iter_bytes():
                    digest.update(chunk)
            return digest.hexdigest()
        return retry_read(read_digest)

    def put_bytes(self, bucket: str, path: str, payload: bytes) -> None:
        batch_bucket_files_with_retry(bucket, [(payload, path)], self.token(bucket))

    def stat(self, bucket: str, path: str) -> int:
        key = (bucket, path)
        if key in self.object_sizes:
            return self.object_sizes[key]
        from huggingface_hub.utils import get_session, hf_raise_for_status
        token = self.token(bucket)
        def head():
            response = get_session().head(
                f"https://huggingface.co/buckets/{bucket}/resolve/{quote(path, safe='/')}",
                headers={"Authorization": f"Bearer {token}"} if token else {},
                follow_redirects=True, timeout=120)
            if response.status_code == 404:
                raise FileNotFoundError(path)
            hf_raise_for_status(response)
            size = response.headers.get("Content-Length")
            if size is None or not size.isdigit():
                raise RuntimeError(f"bucket object has no exact size: {bucket}/{path}")
            return int(size)
        return retry_read(head)

    def delete(self, bucket: str, paths: list[str]) -> None:
        if bucket not in {"vomebook/reader-assets-v2", "vomebook/pdf-pages-v2", "melsm/pdf-archive-v2",
                          "vomebook/ccrd-index"}:
            raise ValueError("GC deletion must target a current Reader bucket")
        if any(not path or path.startswith("/") or "\\" in path or "\0" in path
               or any(part in {"", ".", ".."} for part in path.split("/")) for path in paths):
            raise ValueError("invalid GC deletion path")
        # All format collectors use the same idempotent, bounded retry path.
        for start in range(0, len(paths), 500):
            batch_bucket_files_with_retry(bucket, [], self.token(bucket), deletions=paths[start:start + 500])


S3_RETRY_CODES = {"408", "429", "500", "502", "503", "504", "InternalError", "ServiceUnavailable", "SlowDown",
                  "RequestTimeout", "RequestTimeTooSkewed", "Throttling", "ThrottlingException"}


def s3_error_code(error: BaseException):
    response = getattr(error, "response", None)
    if not isinstance(response, dict):
        return None, None
    return (response.get("Error", {}).get("Code"),
            response.get("ResponseMetadata", {}).get("HTTPStatusCode"))


def handle_s3_client_error(error, attempt, attempts):
    code, status = s3_error_code(error)
    if code == 'NoSuchBucket':
        raise
    if code in {"404", "NoSuchKey", "NotFound"} or status == 404:
        raise S3NotFound(str(error)) from error
    if (str(code) not in S3_RETRY_CODES and status not in {408, 429, 500, 502, 503, 504}) \
            or attempt == attempts - 1:
        raise


def retry_s3(operation, attempts: int = 8, sleep=None):
    """Retry transient S3 transport/streaming failures; missing objects stay missing."""
    from botocore.exceptions import BotoCoreError, ClientError
    sleep = sleep or time.sleep
    for attempt in range(attempts):
        try:
            return operation()
        except ClientError as error:
            handle_s3_client_error(error, attempt, attempts)
        except (BotoCoreError, OSError) as error:
            if isinstance(error, FileNotFoundError) or attempt == attempts - 1:
                raise
        delay = min(30, 2 ** attempt) + random.uniform(0, 1)
        print(f"transient Reader S3 request error; retrying in {delay:.1f}s "
              f"(attempt {attempt + 1}/{attempts})", flush=True)
        sleep(delay)


def _validate_exact_version_paths(paths):
    if not isinstance(paths, set) or any(
            not isinstance(path, str) or not path for path in paths):
        raise ValueError('invalid exact object-version inventory')


def _validate_exact_prefix_limit(max_prefixes):
    if type(max_prefixes) is not int or max_prefixes < 1:
        raise ValueError('invalid exact version listing prefix limit')


def _exact_version_prefix(path):
    parts = path.split('/')
    # Large content-addressed ebook trees contain many chapter files
    # between manifests. One prefix per source-hash nibble keeps enough
    # independent shards for parallel verification without exceeding the
    # bounded prefix budget across all formats.
    if (len(parts) >= 5 and parts[0:2] == ['chapters', 'ebook']
            and re.fullmatch(r'[0-9a-f]{64}', parts[3])):
        return '/'.join(parts[:3]) + '/' + parts[3][:1]
    if len(parts) >= 4 and parts[0] == 'objects' and re.fullmatch(r'[0-9a-f]{2}', parts[1]):
        return '/'.join(parts[:2]) + '/'
    if len(parts) == 2:
        # The second component is the filename, not a directory.
        # Appending a slash to it silently misses e.g. reader-index/
        # reader_assets.json.gz and all other top-level controls.
        return parts[0] + '/'
    if len(parts) >= 2:
        return '/'.join(parts[:2]) + '/'
    return path


def _list_exact_objects(client, name, prefix, selected):
    found = {}
    def listing():
        found.clear()  # never combine pages from different retry attempts
        for page in client.get_paginator('list_objects_v2').paginate(Bucket=name, Prefix=prefix):
            for value in page.get('Contents', []):
                key = value['Key']
                if key in selected:
                    tag = value.get('ETag')
                    if key in found and found[key] != tag:
                        raise ValueError('conflicting S3 versions in exact listing: ' + key)
                    found[key] = tag
            if len(found) == len(selected):
                break
    retry_s3(listing)
    return found


def _clear_prefixed_entries(entries, prefixes):
    for key in list(entries):
        if key.startswith(prefixes):
            entries.pop(key)


class S3BucketStore:
    def __init__(self) -> None:
        self._access_key = os.environ.get("HF_S3_ACCESS_KEY_ID")
        self._secret_key = os.environ.get("HF_S3_SECRET_ACCESS_KEY")
        if not self._access_key or not self._secret_key:
            raise RuntimeError("HF_S3_ACCESS_KEY_ID and HF_S3_SECRET_ACCESS_KEY are required")
        try:
            import boto3
            from botocore.config import Config
        except ImportError as error:
            raise RuntimeError("boto3 is required for Reader bucket operations") from error
        self._boto3 = boto3
        # Short socket timeouts turn stalled connections (observed at ~190 s)
        # into quick retries; read_timeout bounds each socket read, not a body.
        self._config = Config(region_name="us-east-1", s3={"addressing_style": "path"},
                              retries={"mode": "adaptive", "max_attempts": 8},
                              connect_timeout=10, read_timeout=20,
                              max_pool_connections=int(os.environ.get("READER_S3_POOL", "128")))
        self._namespace = os.environ.get("HF_S3_NAMESPACE", "vomebook")
        self._input_namespace = os.environ.get("HF_S3_INPUT_NAMESPACE", "melsm")
        self._input_bucket = os.environ.get("HF_S3_INPUT_BUCKET", "pdf-archive-v2")
        self._clients = {}
        self._client_lock = threading.Lock()
        self._pacers = {}
        self.read_cache = configured_cache()
        self.object_etags = {}
        self.object_modified = {}
        self.object_sizes = {}
        # Listing and read-time ETags let the GC graph detect changed roots
        # without re-downloading every root.
        self.root_etags = {}
        self.read_etags = {}
        self.root_predicate = None
        self.list_workers = int(os.environ.get("READER_S3_LIST_WORKERS", "32"))

    def _location(self, bucket: str) -> tuple[str, str]:
        if "/" in bucket:
            return bucket.rsplit("/", 1)
        if bucket == self._input_bucket:
            return self._input_namespace, bucket
        return self._namespace, bucket

    def _client(self, namespace: str):
        separate = namespace == self._input_namespace and namespace != self._namespace
        key = os.environ.get("HF_S3_INPUT_ACCESS_KEY_ID") if separate else self._access_key
        secret = os.environ.get("HF_S3_INPUT_SECRET_ACCESS_KEY") if separate else self._secret_key
        if not key or not secret:
            raise RuntimeError(f"S3 credentials are required for namespace {namespace}")
        cache_key = (namespace, key)
        with self._client_lock:
            if cache_key not in self._clients:
                client = self._boto3.client(
                    "s3", endpoint_url=f"https://s3.hf.co/{namespace}",
                    aws_access_key_id=key, aws_secret_access_key=secret, config=self._config)
                if os.environ.get('READER_GC_S3_RATE'):
                    pacer = RequestPacer(float(os.environ['READER_GC_S3_RATE']))
                    client.meta.events.register('before-send.s3', pacer.before_send)
                    client.meta.events.register('needs-retry.s3', pacer.after_response)
                    self._pacers[namespace] = pacer
                self._clients[cache_key] = client
        return self._clients[cache_key]

    def _remember_etag(self, bucket: str, path: str, response) -> None:
        etag = response.get("ETag") if isinstance(response, dict) else None
        observed = self.__dict__.setdefault("read_etags", {})
        if etag:
            observed[(bucket, path)] = etag
        else:
            # Never let a prior GET's validator stand in for a newer response
            # that omitted it. Consumers require the identity of these bytes.
            observed.pop((bucket, path), None)

    def _shards(self, client, name: str, prefix: str, depth: int = 0):
        """Split a prefix by delimiter so large buckets list in parallel."""
        if depth >= 2:
            return {}, [prefix]
        files, children = {}, []
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=name, Prefix=prefix, Delimiter="/"):
            files.update((item["Key"], item) for item in page.get("Contents", []))
            children.extend(item["Prefix"] for item in page.get("CommonPrefixes", []))
            if len(children) > 256:
                return files, [prefix]
        if not children:
            return files, []
        if len(children) >= 16:
            return files, children
        shards = []
        for child in sorted(children):
            direct, nested = self._shards(client, name, child, depth + 1)
            files.update(direct)
            shards.extend(nested)
        return files, shards

    def _collect_listing_items(self, client, name: str, prefixes: tuple[str, ...]):
        def one(prefix):
            result = {}
            for page in client.get_paginator("list_objects_v2").paginate(Bucket=name, Prefix=prefix):
                result.update((item["Key"], item) for item in page.get("Contents", []))
            return result
        items, shards = {}, []
        for prefix in prefixes:
            # Control trees contain thousands of one-file directories. Listing
            # each directory separately multiplies API calls and can leave a
            # collector throttled in its pre-delete barrier for hours. A flat
            # paginated listing still returns every key, size and current ETag.
            if prefix.startswith(('reader-index/', 'control/')):
                shards.append(prefix)
                continue
            direct, found = retry_s3(lambda prefix=prefix: self._shards(client, name, prefix))
            items.update(direct)
            shards.extend(found)
        workers = getattr(self, "list_workers", 32)
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, min(workers, len(shards) or 1))) as pool:
            for result in pool.map(lambda shard: retry_s3(lambda: one(shard)), shards):
                items.update(result)
        return items

    def _record_listed_items(self, bucket, items, etags, predicate, object_etags, sizes):
        for key, item in items.items():
            size = item.get("Size")
            if type(size) is int and size >= 0:
                sizes[(bucket, key)] = size
            if etags is not None and predicate(key):
                etags[key] = item.get("ETag")
            if cacheable(key):
                object_etags[key] = item.get('ETag')
                self.__dict__.setdefault('object_modified', {})[(bucket, key)] = item.get('LastModified')

    def list_files(self, bucket: str, prefixes: tuple[str, ...]) -> set[str]:
        namespace, name = self._location(bucket)
        client = self._client(namespace)
        items = self._collect_listing_items(client, name, prefixes)
        predicate = getattr(self, "root_predicate", None)
        etags = (self.__dict__.setdefault("root_etags", {}).setdefault(bucket, {}) if predicate else None)
        object_etags = self.__dict__.setdefault('object_etags', {}).setdefault(bucket, {})
        _clear_prefixed_entries(object_etags, prefixes)
        sizes = self.__dict__.setdefault("object_sizes", {})
        if etags is not None:
            _clear_prefixed_entries(etags, prefixes)
        self._record_listed_items(bucket, items, etags, predicate, object_etags, sizes)
        return set(items)

    def _list_root_top(self, client, name: str):
        top, children = {}, []
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=name, Prefix="reader-index/", Delimiter="/"):
            top.update((item["Key"], item) for item in page.get("Contents", []))
            children.extend(item["Prefix"] for item in page.get("CommonPrefixes", []))
        return top, children

    def list_roots(self, bucket: str, parents: set[str]) -> dict[str, str | None]:
        """List only GC root locations: all of reader-index/ plus known index directories."""
        namespace, name = self._location(bucket)
        client = self._client(namespace)
        predicate = getattr(self, "root_predicate", None) or (lambda path: True)
        def flat(prefix):
            items = {}
            for page in client.get_paginator("list_objects_v2").paginate(Bucket=name, Prefix=prefix, Delimiter="/"):
                items.update((item["Key"], item) for item in page.get("Contents", []))
            return items
        def deep(prefix):
            items = {}
            for page in client.get_paginator("list_objects_v2").paginate(Bucket=name, Prefix=prefix):
                items.update((item["Key"], item) for item in page.get("Contents", []))
            return items
        top, children = self._list_root_top(client, name)
        jobs = [(deep, child) for child in children] + [(flat, parent) for parent in sorted(parents)]
        workers = getattr(self, "list_workers", 32)
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, min(workers, len(jobs) or 1))) as pool:
            for result in pool.map(lambda job: retry_s3(lambda: job[0](job[1])), jobs):
                top.update(result)
        roots = {key: item.get("ETag") for key, item in top.items() if predicate(key)}
        self.__dict__.setdefault("root_etags", {}).setdefault(bucket, {}).update(roots)
        self.__dict__.setdefault('object_etags', {}).setdefault(bucket, {}).update(
            (key, item.get('ETag')) for key, item in top.items() if cacheable(key))
        return roots

    def list_exact_versions(self, bucket: str, paths: set[str], *, max_prefixes=1024) -> dict[str, str]:
        """Fresh current ETags for exact keys, using bounded flat S3 listings.

        The caller chooses exact keys; sibling objects are ignored. A missing or
        weak validator is never proof that a previously read document survived.
        """
        _validate_exact_version_paths(paths)
        if not paths:
            return {}
        namespace, name = self._location(bucket)
        client = self._client(namespace)

        _validate_exact_prefix_limit(max_prefixes)
        groups = {}
        for path in paths:
            groups.setdefault(_exact_version_prefix(path), set()).add(path)
        prefixes = sorted(groups.items())
        while len(prefixes) > max_prefixes:
            merged = {}
            for prefix, selected in prefixes:
                trimmed = prefix.rstrip('/')
                parent = trimmed.rsplit('/', 1)[0] + '/' if '/' in trimmed else ''
                merged.setdefault(parent, set()).update(selected)
            if len(merged) >= len(prefixes):
                prefixes = [(os.path.commonprefix(sorted(paths)), paths)]
                break
            prefixes = sorted(merged.items())

        def one(item):
            prefix, selected = item
            return _list_exact_objects(client, name, prefix, selected)

        found = {}
        workers = max(1, min(getattr(self, 'list_workers', 4), len(prefixes)))
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            for values in pool.map(one, prefixes):
                found.update(values)
        if set(found) != paths:
            missing = sorted(paths - set(found))
            raise ValueError('exact graph object disappeared from fresh S3 listing: '
                             + bucket + f' count={len(missing)} sample={missing[:5]!r}')
        if any(not isinstance(etag, str) or not re.fullmatch(r'"[^"\r\n]+"', etag)
               for etag in found.values()):
            raise ValueError('exact graph object lacks a strong S3 validator')
        return found

    def _cached(self, bucket, path, parser):
        cache = getattr(self, 'read_cache', None)
        etag = getattr(self, 'object_etags', {}).get(bucket, {}).get(path)
        if cache and cacheable(path):
            hit = cache.get(bucket, path, parser, etag)
            if hit:
                self._remember_etag(bucket, path, {'ETag': etag})
                return hit
        return None

    def _cache_read(self, bucket, path, parser, raw, digest):
        cache = getattr(self, 'read_cache', None)
        if cache and cacheable(path):
            etag = getattr(self, 'read_etags', {}).get((bucket, path))
            cache.put(bucket, path, parser, etag, raw, digest)

    def read_cached_bytes(self, bucket: str, path: str) -> bytes:
        """Caller must list current identities first; ordinary reads stay fresh."""
        cached = self._cached(bucket, path, 'raw-v1')
        if cached:
            return cached[0]
        return self.read_bytes(bucket, path)

    def read_bytes(self, bucket: str, path: str) -> bytes:
        namespace, name = self._location(bucket)
        def read():
            response = self._client(namespace).get_object(Bucket=name, Key=path)
            body = response["Body"]
            try:
                raw = body.read()
            finally:
                body.close()
            if type(response.get('ContentLength')) is not int or response['ContentLength'] < 0:
                raise ValueError('Reader S3 object has no exact content length')
            if len(raw) != response['ContentLength']:
                raise OSError('short Reader S3 object read')
            self._remember_etag(bucket, path, response)
            import hashlib
            self._cache_read(bucket, path, 'raw-v1', raw, hashlib.sha256(raw).hexdigest())
            return raw
        return retry_s3(read)

    def read_bounded_bytes(self, bucket: str, path: str, *, max_bytes: int) -> tuple[bytes, str | None]:
        """Read a small object once, returning its bytes and ETag without caching."""
        # This read returns its own validator; do not leave an older one cached.
        self.__dict__.setdefault("read_etags", {}).pop((bucket, path), None)
        if type(max_bytes) is not int or max_bytes < 0:
            raise ValueError("invalid Reader S3 byte limit")
        namespace, name = self._location(bucket)

        def read():
            response = self._client(namespace).get_object(Bucket=name, Key=path)
            body = response["Body"]
            try:
                length = response.get("ContentLength")
                if type(length) is int and length > max_bytes:
                    raise ValueError("oversized Reader S3 object")
                raw = bytearray()
                while True:
                    # Read one extra byte to distinguish an exact fit from oversize.
                    chunk = body.read(max_bytes + 1 - len(raw))
                    if not isinstance(chunk, bytes):
                        raise ValueError("invalid Reader S3 object bytes")
                    if not chunk:
                        break
                    if len(raw) + len(chunk) > max_bytes:
                        raise ValueError("oversized Reader S3 object")
                    raw.extend(chunk)
                if type(length) is not int or length < 0:
                    raise ValueError("Reader S3 object has no exact content length")
                if len(raw) != length:
                    raise OSError("short Reader S3 object read")
            finally:
                body.close()
            return bytes(raw), response.get("ETag")

        return retry_s3(read, attempts=1)

    def read_graph_json(self, bucket: str, path: str, parser=None):
        try:
            from .reader_gc_stream import graph_json
        except ImportError:
            from reader_gc_stream import graph_json
        default_parser = parser is None
        if default_parser:
            cached = self._cached(bucket, path, GRAPH_JSON_CACHE_FORMAT)
            if cached:
                return json.loads(cached[0]), cached[1]
            raw = self._cached(bucket, path, 'raw-v1')
            if raw:
                return graph_json([raw[0]], path.endswith('.gz'))
        parser = parser or graph_json
        namespace, name = self._location(bucket)
        def read():
            response = self._client(namespace).get_object(Bucket=name, Key=path)
            body = response["Body"]
            length = 0
            def chunks():
                nonlocal length
                for chunk in iter(lambda: body.read(1024 * 1024), b""):
                    length += len(chunk)
                    yield chunk
            try:
                result = parser(chunks(), path.endswith(".gz"))
            finally:
                body.close()
            if type(response.get('ContentLength')) is not int or response['ContentLength'] < 0:
                raise ValueError('Reader S3 graph object has no exact content length')
            if length != response['ContentLength']:
                raise OSError('short Reader S3 graph object read')
            self._remember_etag(bucket, path, response)
            if default_parser:
                self._cache_read(bucket, path, GRAPH_JSON_CACHE_FORMAT,
                                 json.dumps(result[0], ensure_ascii=False, separators=(',', ':')).encode(), result[1])
            return result
        return retry_s3(read)

    def digest(self, bucket: str, path: str, *, expected_bytes: int | None = None) -> str:
        """Hash the object; expected_bytes opts into an exact, unencoded GET."""
        import hashlib
        _validate_expected_bytes(expected_bytes)
        namespace, name = self._location(bucket)
        def read():
            response = self._client(namespace).get_object(Bucket=name, Key=path)
            body = response["Body"]
            try:
                if expected_bytes is not None:
                    metadata = response.get('ResponseMetadata', {})
                    _check_exact_digest_response(metadata.get('HTTPStatusCode'), metadata.get('HTTPHeaders', {}),
                                                 expected_bytes)
                    if ('ContentRange' in response
                            or not _identity_encoding(response.get('ContentEncoding', 'identity'))):
                        raise ValueError('Reader S3 digest requires a full unencoded GET')
                    if 'ContentLength' in response:
                        length = response['ContentLength']
                        if type(length) is not int or length != expected_bytes:
                            raise ValueError('Reader S3 digest ContentLength disagrees with expected_bytes')
                    return _exact_digest(_s3_digest_chunks(body, expected_bytes), expected_bytes)
                value, size = hashlib.sha256(), 0
                for chunk in iter(lambda: body.read(1024 * 1024), b""):
                    value.update(chunk)
                    size += len(chunk)
            finally:
                body.close()
            if type(response.get('ContentLength')) is not int or response['ContentLength'] < 0:
                raise ValueError('Reader S3 digest object has no exact content length')
            if size != response['ContentLength']:
                raise OSError('short Reader S3 digest object read')
            return value.hexdigest()
        return retry_s3(read)

    def put_json(self, bucket: str, path: str, payload: dict) -> None:
        namespace, name = self._location(bucket)
        raw = (json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()
        retry_s3(lambda: self._client(namespace).put_object(
            Bucket=name, Key=path,
            Body=raw, ContentType="application/json"))

    def existing_files(self, bucket: str, paths: set[str]) -> set[str]:
        namespace, name = self._location(bucket)
        client = self._client(namespace)
        def exists(path):
            try:
                retry_s3(lambda: client.head_object(Bucket=name, Key=path))
                return path
            except FileNotFoundError:
                return None
            except Exception as error:
                response = getattr(error, "response", {})
                code = response.get("Error", {}).get("Code")
                status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
                if code == "NoSuchBucket":
                    raise
                if code in {"404", "NoSuchKey", "NotFound"} or status == 404:
                    return None
                raise
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(64, max(1, len(paths)))) as pool:
            return {path for path in pool.map(exists, sorted(paths)) if path}

    def manifest_references(self, bucket: str, paths: set[str]) -> dict[str, set[str]]:
        try:
            from .reader_image_avif import avif_pages
        except ImportError:
            from reader_image_avif import avif_pages
        manifests = {path for path in paths if path.endswith(("/page-manifest.json", "/chapter-manifest.json"))}
        def load(path):
            raw = self.read_bytes(bucket, path)
            payload = json.loads(gzip.decompress(raw) if raw.startswith(b"\x1f\x8b") else raw)
            root = posixpath.dirname(path)
            if path.endswith("/page-manifest.json"):
                pages = avif_pages(payload, path)
                if pages is not None:
                    return path, {f"{root}/{entry['path']}" for entry in pages}
                count = payload.get("page_count")
                if type(count) is not int or count < 1:
                    raise ValueError(f"invalid page manifest: {path}")
                return path, {f"{root}/pages/page-{number:06d}.webp" for number in range(1, count + 1)}
            chapters = payload.get("chapters")
            if not isinstance(chapters, list):
                raise ValueError(f"invalid chapter manifest: {path}")
            refs = {posixpath.normpath(posixpath.join(root, item["path"]))
                    for item in chapters if isinstance(item, dict) and isinstance(item.get("path"), str)}
            search = payload.get("search_index")
            if isinstance(search, dict) and isinstance(search.get("path"), str):
                refs.add(posixpath.normpath(posixpath.join(root, search["path"])))
            return path, refs
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(16, max(1, len(manifests)))) as pool:
            return dict(pool.map(load, sorted(manifests)))

    def delete(self, bucket: str, paths: list[str]) -> None:
        namespace, name = self._location(bucket)
        client = self._client(namespace)
        for start in range(0, len(paths), 1000):
            batch = paths[start:start + 1000]
            def remove():
                response = client.delete_objects(Bucket=name, Delete={
                    "Objects": [{"Key": path} for path in batch], "Quiet": True})
                errors = response.get('Errors', [])
                if errors and all(error.get('Code') in S3_RETRY_CODES for error in errors):
                    from botocore.exceptions import ClientError
                    raise ClientError({'Error': errors[0]}, 'DeleteObjects')
                if errors:
                    raise RuntimeError(f"S3 delete failed for {len(errors)} object(s)")
            retry_s3(remove)
