"""Publish and verify HF Space static shell assets in vomebook/search-static.

The bucket is a public, content-addressed CDN source for the Search/Reader
shell. This module never updates Space code, search generations or pointers.
It scans an exact production static-assets build, conditionally uploads the
CDN-eligible files, verifies every object by readback, stores one immutable
manifest per Space revision and verifies the live signed-CDN resolution.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import math
import os
import re
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

try:
    from .reader_bucket_store import S3BucketStore, s3_error_code
except ImportError:
    from reader_bucket_store import S3BucketStore, s3_error_code


BUCKET = "vomebook/search-static"
BUCKET_NAMESPACE = "vomebook"
BUCKET_NAME = "search-static"
SPACE = "VoiceOfML/Search"
SPACE_API = "https://huggingface.co/api/spaces/" + SPACE
SITE = "https://voiceofml-search.hf.space"
MANIFEST_PREFIX = "manifests/space/"
MANIFEST_RE = re.compile(r"manifests/space/([0-9a-f]{40})\.json")
SHA_RE = re.compile(r"[0-9a-f]{40}")
GENERATION_RE = re.compile(r"[0-9a-f]{64}")
SHA256_RE = re.compile(r"[0-9a-f]{64}")
HASHED_ASSET_RE = re.compile(r"\.[0-9a-f]{12}\.(?:js|css|mjs)$")
IMMUTABLE_VENDOR_ASSET_RE = re.compile(
    r"^vendor/(?:(?:djvu-rs-reader/release-[0-9a-f]{12}-[0-9a-f]{12})/(?:scalar|simd128)/djvu_rs(?:_bg\.wasm|\.js)"
    r"|ruffle/release-[0-9a-f]{12}/[A-Za-z0-9._-]+\.(?:js|wasm))$"
)
SAFE_ASSET_PATH_RE = re.compile(r"[A-Za-z0-9._/-]+")
MAX_ASSET_BYTES = 64 * 1024 * 1024
MAX_TOTAL_BYTES = 256 * 1024 * 1024
MAX_MANIFEST_BYTES = 2 * 1024 * 1024
MAX_HTTP_BYTES = 8 * 1024 * 1024
STATIC_REF_RE = re.compile(r'(?:src|href)=["\'](/static/[^"\']+)["\']')
GZIP_MAGIC = b"\x1f\x8b"


def is_immutable_static_path(path: str) -> bool:
    """Mirror hf-search backend/site/http/static.py immutable path rules."""
    if not isinstance(path, str) or not path or not SAFE_ASSET_PATH_RE.fullmatch(path):
        return False
    if any(part in (".", "..") for part in path.split("/")):
        return False
    return bool(HASHED_ASSET_RE.search(path) or IMMUTABLE_VENDOR_ASSET_RE.fullmatch(path))


def is_cdn_static_asset_path(path: str) -> bool:
    return path == "reader.html" or is_immutable_static_path(path)


def is_asset_key(key: str) -> bool:
    if key == "reader.html":
        return True
    if is_immutable_static_path(key):
        return True
    return key.endswith(".gz") and is_immutable_static_path(key[:-3])


def is_manifest_key(key: str) -> bool:
    return isinstance(key, str) and MANIFEST_RE.fullmatch(key) is not None


def manifest_key(revision: str) -> str:
    if not isinstance(revision, str) or not SHA_RE.fullmatch(revision):
        raise ValueError("Space revision must be a 40-character lowercase SHA")
    return MANIFEST_PREFIX + revision + ".json"


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def canonical(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode("utf-8")


def content_type_for(key: str) -> str:
    if key.endswith(".gz"):
        return "application/gzip"
    if key.endswith((".js", ".mjs")):
        return "application/javascript; charset=utf-8"
    if key.endswith(".css"):
        return "text/css; charset=utf-8"
    if key.endswith(".wasm"):
        return "application/wasm"
    if key == "reader.html":
        return "text/html; charset=utf-8"
    raise ValueError("unsupported static asset content type: " + key)


def gzip_bytes(data: bytes) -> bytes:
    if not isinstance(data, bytes):
        raise ValueError("static asset bytes required")
    compressed = gzip.compress(data, compresslevel=9, mtime=0)
    if gzip.decompress(compressed) != data:
        raise ValueError("gzip verification failed")
    return compressed


def _validate_asset_name(key: str) -> None:
    if not isinstance(key, str) or not is_asset_key(key):
        raise ValueError("key is outside the static asset namespace: " + repr(key))


def validate_manifest(value: Any, revision: str) -> None:
    if not isinstance(revision, str) or not SHA_RE.fullmatch(revision):
        raise ValueError("invalid manifest Space revision")
    if not isinstance(value, dict) or set(value) != {"version", "kind", "bucket", "space_revision", "assets"}:
        raise ValueError("invalid static asset manifest keys")
    if value["version"] != 1 or value["kind"] != "search-static-assets" or value["bucket"] != BUCKET:
        raise ValueError("invalid static asset manifest identity")
    if value["space_revision"] != revision:
        raise ValueError("static asset manifest revision mismatch")
    assets = value["assets"]
    if not isinstance(assets, dict) or not assets:
        raise ValueError("static asset manifest has no assets")
    if set(assets) != {key for key in assets if isinstance(key, str)}:
        raise ValueError("static asset manifest keys must be strings")
    raw_assets = set()
    for key, entry in assets.items():
        _validate_asset_name(key)
        if key.endswith(".gz"):
            base = key[:-3]
            if base not in assets:
                raise ValueError("gzip asset has no raw counterpart: " + key)
            raw_assets.add(base)
        elif key == "reader.html":
            if key + ".gz" in assets:
                raise ValueError("reader.html must not have a gzip variant")
        else:
            raw_assets.add(key)
        if not isinstance(entry, dict) or set(entry) != {"sha256", "bytes"}:
            raise ValueError("invalid static asset manifest entry: " + key)
        if not isinstance(entry["sha256"], str) or not SHA256_RE.fullmatch(entry["sha256"]):
            raise ValueError("invalid static asset digest: " + key)
        if type(entry["bytes"]) is not int or not 0 < entry["bytes"] <= MAX_ASSET_BYTES:
            raise ValueError("invalid static asset size: " + key)
    if "reader.html" not in assets:
        raise ValueError("static manifest is missing reader.html")
    for base in raw_assets:
        if not is_immutable_static_path(base):
            raise ValueError("static manifest has a mutable asset: " + base)
        if base + ".gz" not in assets:
            raise ValueError("immutable static asset is missing its gzip variant: " + base)
    if not any(re.fullmatch(r"app\.[0-9a-f]{12}\.js", key) for key in raw_assets):
        raise ValueError("static manifest has no app bundle")
    total = sum(entry["bytes"] for entry in assets.values())
    if total > MAX_TOTAL_BYTES * 2:
        raise ValueError("static asset manifest exceeds the total size limit")


def make_manifest(revision: str, objects: dict[str, bytes]) -> dict:
    manifest_key(revision)
    if not isinstance(objects, dict) or not objects:
        raise ValueError("empty static asset objects")
    assets = {}
    for key, data in sorted(objects.items()):
        _validate_asset_name(key)
        if not isinstance(data, bytes) or not 0 < len(data) <= MAX_ASSET_BYTES:
            raise ValueError("invalid static asset bytes: " + key)
        assets[key] = {"sha256": sha256(data), "bytes": len(data)}
    manifest = {
        "version": 1,
        "kind": "search-static-assets",
        "bucket": BUCKET,
        "space_revision": revision,
        "assets": assets,
    }
    validate_manifest(manifest, revision)
    return manifest


def _scan_static_file(path: Path, root: Path) -> tuple[str, int]:
    if path.is_symlink() or not path.is_file():
        raise ValueError("static output contains a non-regular file")
    relative = path.relative_to(root).as_posix()
    stat = path.lstat()
    if not 0 < stat.st_size <= MAX_ASSET_BYTES:
        raise ValueError("static output file has an invalid size: " + relative)
    return relative, stat.st_size


def scan_static_output(root: str | Path) -> dict[str, bytes]:
    root_path = Path(root)
    if root_path.is_symlink() or not root_path.is_dir():
        raise ValueError("static output must be a real directory")
    objects: dict[str, bytes] = {}
    for directory, dirnames, filenames in os.walk(root_path, followlinks=False):
        base = Path(directory)
        for name in dirnames:
            if (base / name).is_symlink():
                raise ValueError("static output contains a symlink directory")
        for name in filenames:
            path = base / name
            relative, size = _scan_static_file(path, root_path)
            if not is_cdn_static_asset_path(relative):
                continue
            raw = path.read_bytes()
            if len(raw) != size:
                raise ValueError("static output file changed during scan: " + relative)
            objects[relative] = raw
            if is_immutable_static_path(relative):
                objects[relative + ".gz"] = gzip_bytes(raw)
    if "reader.html" not in objects:
        raise ValueError("static output is missing reader.html")
    if not any(re.fullmatch(r"app\.[0-9a-f]{12}\.js", key) for key in objects if not key.endswith(".gz")):
        raise ValueError("static output is missing the hashed app bundle")
    total = sum(len(data) for data in objects.values())
    if total > MAX_TOTAL_BYTES:
        raise ValueError("static output exceeds the total upload limit")
    make_manifest("0" * 40, objects)
    return objects


# ---------------------------------------------------------------------------
# S3 adapter (fresh, retry-free conditional writes)

def _metadata(key: str, response: dict, *, listing: bool = False) -> dict:
    modified = response.get("LastModified")
    if not hasattr(modified, "timestamp") or getattr(modified, "tzinfo", None) is None:
        raise ValueError("S3 metadata requires timezone-aware LastModified")
    etag = response.get("ETag")
    if not isinstance(etag, str) or not etag:
        raise ValueError("S3 metadata has no ETag")
    size = response.get("Size" if listing else "ContentLength")
    if type(size) is not int or size < 0:
        raise ValueError("S3 metadata has no exact size")
    return {"key": key, "etag": etag, "size": size, "mtime": math.floor(modified.timestamp())}


def _missing(error: BaseException) -> bool:
    code, status = s3_error_code(error)
    return status == 404 or str(code) in {"404", "NoSuchKey", "NotFound"}


class S3StaticAssetStore:
    """Exact-key S3 adapter for the public search-static bucket only."""

    def __init__(self, client, bucket: str = BUCKET_NAME):
        if bucket != BUCKET_NAME:
            raise ValueError("unexpected static asset bucket")
        self.client = client
        self.bucket = bucket

    @classmethod
    def from_env(cls) -> "S3StaticAssetStore":
        from botocore.config import Config
        base = S3BucketStore()
        namespace, bucket = base._location(BUCKET)
        if (namespace, bucket) != (BUCKET_NAMESPACE, BUCKET_NAME):
            raise ValueError("unexpected search-static bucket mapping")
        if base._clients:
            raise ValueError("static asset store requires a fresh S3BucketStore")
        base._config = base._config.merge(Config(
            retries={"total_max_attempts": 1},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ))
        client = base._client(namespace)
        if client.meta.config.retries.get("total_max_attempts") != 1:
            raise ValueError("static asset S3 retries must be disabled")
        return cls(client, bucket)

    def inventory(self) -> list[dict]:
        token = None
        seen: set[str] = set()
        items: dict[str, dict] = {}
        while True:
            kwargs: dict[str, Any] = {"Bucket": self.bucket, "MaxKeys": 1000}
            if token is not None:
                kwargs["ContinuationToken"] = token
            response = self.client.list_objects_v2(**kwargs)
            if type(response.get("IsTruncated")) is not bool:
                raise ValueError("unknown S3 listing completeness")
            contents = response.get("Contents", [])
            if not isinstance(contents, list):
                raise ValueError("malformed S3 listing")
            for row in contents:
                key = row.get("Key")
                if not isinstance(key, str) or not key:
                    raise ValueError("malformed S3 listing key")
                if key in items:
                    raise ValueError("duplicate S3 inventory key: " + key)
                items[key] = _metadata(key, row, listing=True)
            if not response["IsTruncated"]:
                break
            token = response.get("NextContinuationToken")
            if not isinstance(token, str) or not token or token in seen:
                raise ValueError("missing or repeated S3 pagination token")
            seen.add(token)
            if len(items) > 10000:
                raise ValueError("static bucket inventory exceeds the safety limit")
        return [items[key] for key in sorted(items)]

    def head(self, key: str) -> dict | None:
        _validate_read_key(key)
        try:
            response = self.client.head_object(Bucket=self.bucket, Key=key)
        except Exception as error:
            if _missing(error):
                return None
            raise
        return _metadata(key, response)

    def read(self, key: str, expected: dict | None = None, *, max_bytes: int = MAX_ASSET_BYTES) -> bytes | None:
        _validate_read_key(key)
        if type(max_bytes) is not int or max_bytes <= 0:
            raise ValueError("invalid S3 read limit")
        if expected is None:
            expected = self.head(key)
            if expected is None:
                return None
        _validate_metadata(expected, key)
        if expected["size"] > max_bytes:
            raise ValueError("S3 object exceeds read limit: " + key)
        response = self.client.get_object(Bucket=self.bucket, Key=key, IfMatch=expected["etag"])
        body = response.get("Body")
        if body is None or not hasattr(body, "read"):
            raise ValueError("S3 GET response has no body: " + key)
        try:
            raw = body.read(expected["size"] + 1)
        finally:
            close = getattr(body, "close", None)
            if callable(close):
                close()
        if not isinstance(raw, bytes) or len(raw) != expected["size"]:
            raise ValueError("S3 GET size mismatch: " + key)
        if response.get("ETag") != expected["etag"]:
            raise ValueError("S3 GET ETag changed: " + key)
        length = response.get("ContentLength")
        if length is not None and length != expected["size"]:
            raise ValueError("S3 GET ContentLength mismatch: " + key)
        return raw

    def create(self, key: str, data: bytes, content_type: str) -> None:
        _validate_read_key(key)
        _validate_write_bytes(data)
        if not isinstance(content_type, str) or not content_type:
            raise ValueError("S3 content type required")
        self.client.put_object(Bucket=self.bucket, Key=key, Body=data,
                               ContentType=content_type, IfNoneMatch="*")

    def replace(self, key: str, data: bytes, content_type: str, expected: dict) -> None:
        if key != "reader.html":
            raise ValueError("only reader.html may replace a static bucket object")
        _validate_metadata(expected, key)
        _validate_write_bytes(data)
        if not isinstance(content_type, str) or not content_type:
            raise ValueError("S3 content type required")
        current = self.head(key)
        if current != expected:
            raise ValueError("mutable static object identity changed before replace: " + key)
        self.client.put_object(Bucket=self.bucket, Key=key, Body=data,
                               ContentType=content_type, IfMatch=expected["etag"])

    def delete(self, item: dict) -> None:
        key = item.get("key") if isinstance(item, dict) else None
        if not isinstance(key, str) or not (
                is_immutable_static_path(key) or
                (key.endswith(".gz") and is_immutable_static_path(key[:-3]))):
            raise ValueError("GC may delete only immutable static asset keys")
        _validate_metadata(item, key)
        current = self.head(key)
        if current != item:
            raise ValueError("static object identity changed before delete: " + key)
        self.client.delete_object(Bucket=self.bucket, Key=key, IfMatch=item["etag"])


def _validate_read_key(key: str) -> None:
    if not isinstance(key, str) or not (is_asset_key(key) or is_manifest_key(key)):
        raise ValueError("key is outside the static asset bucket namespace: " + repr(key))


def _validate_write_bytes(data: bytes) -> None:
    if not isinstance(data, bytes) or not 0 < len(data) <= MAX_ASSET_BYTES:
        raise ValueError("invalid static asset bytes")


def _validate_metadata(item: Any, key: str) -> None:
    if not isinstance(item, dict) or set(item) != {"key", "etag", "size", "mtime"}:
        raise ValueError("invalid static object metadata: " + key)
    if item["key"] != key or not isinstance(item["etag"], str) or not item["etag"]:
        raise ValueError("invalid static object identity: " + key)
    if type(item["size"]) is not int or item["size"] < 0 or type(item["mtime"]) is not int:
        raise ValueError("invalid static object metadata values: " + key)


# ---------------------------------------------------------------------------
# Live observation and manifest helpers

def _http_get(url: str, *, max_bytes: int = MAX_HTTP_BYTES, timeout: int = 30) -> bytes:
    request = urllib.request.Request(url, headers={
        "User-Agent": "vomebook-search-static-assets/1",
        "Cache-Control": "no-cache",
        "Accept": "*/*",
    })
    with urllib.request.urlopen(request, timeout=timeout) as response:
        if response.status != 200:
            raise ValueError(f"unexpected HTTP status {response.status} for {url}")
        raw = response.read(max_bytes + 1)
    if len(raw) > max_bytes:
        raise ValueError("HTTP response exceeds safety limit")
    return raw


def _http_json(url: str) -> Any:
    return json.loads(_http_get(url).decode("utf-8"))


def fetch_live_observation() -> dict:
    stamp = str(time.time_ns())
    runtime = _http_json(f"https://huggingface.co/api/spaces/{SPACE}/runtime?t={stamp}")
    info = _http_json(f"https://huggingface.co/api/spaces/{SPACE}?expand%5B%5D=sha&t={stamp}")
    generation = _http_json(f"{SITE}/api/search-data-generation?t={stamp}")
    # Keep the same-origin shell marker: without sw-shell=1 the Space backend
    # rewrites /static/ links to signed CDN URLs, hiding the asset filenames.
    html = _http_get(f"{SITE}/?sw-shell=1&t={stamp}", max_bytes=MAX_HTTP_BYTES).decode("utf-8")
    refs = sorted({match.group(1)[len("/static/"):] for match in STATIC_REF_RE.finditer(html)
                   if is_cdn_static_asset_path(match.group(1)[len("/static/"):])})
    apps = [path for path in refs if re.fullmatch(r"app\.[0-9a-f]{12}\.js", path)]
    stage = runtime.get("stage") if isinstance(runtime, dict) else None
    runtime_sha = runtime.get("sha") if isinstance(runtime, dict) else None
    repo_sha = info.get("sha") if isinstance(info, dict) else None
    gen = generation.get("generation") if isinstance(generation, dict) else None
    verified = generation.get("verified") is True if isinstance(generation, dict) else False
    surface = generation.get("surface") if isinstance(generation, dict) else None
    ready = (stage == "RUNNING" and isinstance(runtime_sha, str) and isinstance(repo_sha, str)
             and SHA_RE.fullmatch(runtime_sha) is not None and runtime_sha == repo_sha
             and verified and surface == "space" and isinstance(gen, str)
             and GENERATION_RE.fullmatch(gen) is not None and bool(apps))
    reason = "ready"
    if not ready:
        if stage != "RUNNING":
            reason = "runtime-not-running"
        elif runtime_sha != repo_sha:
            reason = "runtime-revision-not-current"
        elif not verified or surface != "space" or not isinstance(gen, str) or not GENERATION_RE.fullmatch(gen):
            reason = "generation-not-verified"
        elif not apps:
            reason = "root-app-asset-missing"
        else:
            reason = "live-space-not-ready"
    return {
        "ready": ready,
        "reason": reason,
        "stage": stage,
        "revision": repo_sha if isinstance(repo_sha, str) and SHA_RE.fullmatch(repo_sha) else None,
        "runtime_revision": runtime_sha if isinstance(runtime_sha, str) else None,
        "generation": gen if isinstance(gen, str) and GENERATION_RE.fullmatch(gen) else None,
        "root_assets": refs,
        "current_apps": apps,
    }


TRANSIENT_LIVE_REASONS = frozenset({
    "runtime-not-running", "runtime-revision-not-current",
    "generation-not-verified", "root-app-asset-missing", "live-space-not-ready",
})


def wait_for_ready_observation(timeout_seconds: int = 0, *, fetch=None,
                               monotonic=None, sleep=None) -> dict:
    """Retry read-only live Space observation during a brief rollout window."""
    if type(timeout_seconds) is not int or timeout_seconds < 0 or timeout_seconds > 300:
        raise ValueError("invalid live Space wait")
    fetch = fetch or fetch_live_observation
    monotonic = monotonic or time.monotonic
    sleep = sleep or time.sleep
    deadline = monotonic() + timeout_seconds
    observation = None
    last_error = None
    while True:
        last_error = None
        try:
            observation = fetch()
            if observation.get("ready") or observation.get("reason") not in TRANSIENT_LIVE_REASONS:
                return observation
        except Exception as error:
            last_error = error
        now = monotonic()
        if now >= deadline:
            if last_error is not None:
                raise last_error
            return observation
        sleep(min(5.0, max(0.1, deadline - now)))


def require_live_observation(observation: dict, revision: str, generation: str) -> None:
    if not observation.get("ready"):
        raise ValueError("live Space is not ready: " + str(observation.get("reason")))
    if observation.get("revision") != revision:
        raise ValueError("live Space revision changed from " + revision)
    if observation.get("generation") != generation:
        raise ValueError("live Space data generation changed from " + generation)


def read_manifest(store: Any, revision: str) -> tuple[dict | None, bytes | None]:
    key = manifest_key(revision)
    meta = store.head(key)
    if meta is None:
        return None, None
    if meta["size"] > MAX_MANIFEST_BYTES:
        raise ValueError("static manifest exceeds size limit")
    raw = store.read(key, meta, max_bytes=MAX_MANIFEST_BYTES)
    if raw is None:
        raise ValueError("static manifest disappeared during read")
    if canonical(json.loads(raw.decode("utf-8"))) != raw:
        raise ValueError("static manifest is not canonical JSON")
    value = json.loads(raw.decode("utf-8"))
    validate_manifest(value, revision)
    return value, raw


def _inventory_by_key(store: Any) -> dict[str, dict]:
    inventory = {}
    for item in store.inventory():
        key = item.get("key")
        if not isinstance(key, str) or key in inventory:
            raise ValueError("invalid or duplicate static bucket inventory")
        inventory[key] = item
    return inventory


def build_status(store: Any, observation: dict, *, force: bool = False) -> dict:
    base = {
        "ready": bool(observation.get("ready")),
        "reason": observation.get("reason"),
        "revision": observation.get("revision"),
        "generation": observation.get("generation"),
        "current_apps": observation.get("current_apps", []),
        "should_publish": False,
    }
    if not base["ready"]:
        return base
    revision = base["revision"]
    manifest, _ = read_manifest(store, revision)
    if manifest is None:
        base.update({"should_publish": True, "reason": "manifest-missing"})
        return base
    inventory = _inventory_by_key(store)
    missing = []
    for key, entry in manifest["assets"].items():
        item = inventory.get(key)
        if item is None or item["size"] != entry["bytes"]:
            missing.append(key)
    if missing:
        base.update({"should_publish": True, "reason": "bucket-assets-incomplete",
                     "missing_assets": sorted(missing)})
        return base
    if not set(base["current_apps"]) <= set(manifest["assets"]):
        base.update({"should_publish": True, "reason": "live-app-not-in-manifest"})
        return base
    if "reader.html" not in manifest["assets"]:
        base.update({"should_publish": True, "reason": "reader-html-missing"})
        return base
    if force:
        base.update({"should_publish": True, "reason": "forced"})
        return base
    base.update({"should_publish": False, "reason": "manifest-complete",
                 "asset_count": len(manifest["assets"]),
                 "manifest_key": manifest_key(revision)})
    return base


# ---------------------------------------------------------------------------
# Publishing

def _create_or_verify(store: Any, key: str, data: bytes, content_type: str) -> tuple[dict, str]:
    meta = store.head(key)
    if meta is not None:
        observed = store.read(key, meta)
        if observed != data:
            raise ValueError("immutable static object differs: " + key)
        return meta, "reused"
    try:
        store.create(key, data, content_type)
    except Exception as error:
        # A lost response has an unknown outcome. Inspect the exact key once;
        # never replay a mutation blindly.
        try:
            meta = store.head(key)
            observed = store.read(key, meta) if meta is not None else None
        except Exception:
            raise error
        if observed != data:
            raise error
        return meta, "recovered"
    meta = store.head(key)
    if meta is None:
        raise RuntimeError("created static object is missing on readback: " + key)
    if store.read(key, meta) != data:
        raise RuntimeError("created static object differs on readback: " + key)
    return meta, "uploaded"


def _replace_reader_html(store: Any, data: bytes) -> str:
    key = "reader.html"
    meta = store.head(key)
    if meta is None:
        _, action = _create_or_verify(store, key, data, content_type_for(key))
        return action
    observed = store.read(key, meta)
    if observed == data:
        return "reused"
    try:
        store.replace(key, data, content_type_for(key), meta)
    except Exception as error:
        try:
            current = store.head(key)
            observed = store.read(key, current) if current is not None else None
        except Exception:
            raise error
        if observed != data:
            raise error
        return "recovered"
    current = store.head(key)
    if current is None or store.read(key, current) != data:
        raise RuntimeError("reader.html differs after replace readback")
    return "replaced"


def publish_assets(store: Any, root: str | Path, revision: str, generation: str) -> dict:
    manifest_key(revision)
    if not isinstance(generation, str) or not GENERATION_RE.fullmatch(generation):
        raise ValueError("invalid search generation")
    expected = scan_static_output(root)
    existing_manifest, _ = read_manifest(store, revision)
    planned: dict[str, dict] = {}
    for key in sorted(expected):
        data = expected[key]
        meta = store.head(key)
        if key == "reader.html":
            if meta is None:
                planned[key] = {"action": "create", "bytes": data}
            else:
                observed = store.read(key, meta)
                if observed == data:
                    planned[key] = {"action": "reused", "bytes": data}
                else:
                    planned[key] = {"action": "replace", "bytes": data, "meta": meta}
            continue
        if key.endswith(".gz"):
            base = key[:-3]
            raw = expected[base]
            if meta is None:
                planned[key] = {"action": "create", "bytes": data}
                continue
            observed = store.read(key, meta)
            try:
                decoded = gzip.decompress(observed)
            except Exception as error:
                raise ValueError("immutable gzip object is not valid gzip: " + key) from error
            if decoded != raw:
                raise ValueError("immutable gzip object differs: " + key)
            planned[key] = {"action": "reused", "bytes": observed}
            continue
        if meta is None:
            planned[key] = {"action": "create", "bytes": data}
            continue
        observed = store.read(key, meta)
        if observed != data:
            raise ValueError("immutable static object differs: " + key)
        planned[key] = {"action": "reused", "bytes": data}

    final_objects = {key: entry["bytes"] for key, entry in planned.items()}
    manifest = make_manifest(revision, final_objects)
    raw_manifest = canonical(manifest)
    if existing_manifest is not None and existing_manifest != manifest:
        raise ValueError("existing static manifest differs from the verified build")

    actions: dict[str, str] = {}
    for key in sorted(planned):
        entry = planned[key]
        action = entry["action"]
        if action == "reused":
            actions[key] = "reused"
        elif action == "create":
            _, result = _create_or_verify(store, key, entry["bytes"], content_type_for(key))
            actions[key] = result
        else:
            actions[key] = _replace_reader_html(store, entry["bytes"])

    key = manifest_key(revision)
    meta = store.head(key)
    if meta is None:
        _, manifest_action = _create_or_verify(store, key, raw_manifest, "application/json")
    else:
        observed = store.read(key, meta, max_bytes=MAX_MANIFEST_BYTES)
        if observed != raw_manifest:
            raise ValueError("existing static manifest differs from the verified build")
        manifest_action = "reused"
    stored_manifest, stored_raw = read_manifest(store, revision)
    if stored_manifest != manifest or stored_raw != raw_manifest:
        raise RuntimeError("static manifest readback differs")
    return {
        "kind": "search-static-assets-publish",
        "bucket": BUCKET,
        "space_revision": revision,
        "generation": generation,
        "manifest_key": key,
        "manifest_sha256": sha256(raw_manifest),
        "manifest_action": manifest_action,
        "asset_count": len(manifest["assets"]),
        "actions": actions,
        "uploaded": sorted(k for k, v in actions.items() if v in {"uploaded", "recovered"}),
        "replaced": sorted(k for k, v in actions.items() if v == "replaced"),
        "reused_count": sum(1 for value in actions.values() if value == "reused"),
    }


def _verify_live_cdn_once(store: Any, observation: dict, revision: str, generation: str) -> dict:
    require_live_observation(observation, revision, generation)
    manifest, raw_manifest = read_manifest(store, revision)
    if manifest is None:
        raise ValueError("static asset manifest is missing")
    inventory = _inventory_by_key(store)
    for key, entry in manifest["assets"].items():
        item = inventory.get(key)
        if item is None or item["size"] != entry["bytes"]:
            raise ValueError("static bucket object is missing or changed: " + key)
    refs = sorted(set(observation.get("root_assets", [])) | {"reader.html"})
    for path in refs:
        if path not in manifest["assets"]:
            raise ValueError("live shell asset is missing from the static manifest: " + path)
    query = ",".join(refs)
    url = f"{SITE}/api/static-cdn-manifest?paths={urllib.parse.quote(query, safe=',')}&compressed=true&t={time.time_ns()}"
    payload = _http_json(url)
    assets = payload.get("assets") if isinstance(payload, dict) else None
    if not isinstance(assets, dict):
        raise ValueError("live static CDN manifest response is malformed")
    verified = []
    for path in refs:
        target = assets.get("/static/" + path)
        if not isinstance(target, str) or not target.startswith("https://"):
            raise ValueError("live Space did not resolve the static CDN target: " + path)
        raw = _http_get(target, max_bytes=MAX_ASSET_BYTES)
        entry = manifest["assets"][path]
        observed_sha = sha256(raw)
        if observed_sha != entry["sha256"]:
            if not raw.startswith(GZIP_MAGIC):
                raise ValueError("live CDN object digest differs: " + path)
            try:
                decoded = gzip.decompress(raw)
            except Exception as error:
                raise ValueError("live CDN gzip object is invalid: " + path) from error
            if sha256(decoded) != entry["sha256"] or len(decoded) != entry["bytes"]:
                raise ValueError("live CDN object digest differs: " + path)
        verified.append(path)
    return {
        "kind": "search-static-assets-verify",
        "bucket": BUCKET,
        "space_revision": revision,
        "generation": generation,
        "manifest_key": manifest_key(revision),
        "manifest_sha256": sha256(raw_manifest),
        "current_apps": observation.get("current_apps", []),
        "verified_assets": verified,
        "asset_count": len(manifest["assets"]),
    }


def verify_publication(store: Any, observation: dict, revision: str, generation: str,
                       *, wait_cdn_seconds: int = 0) -> dict:
    """Verify live resolution, tolerating one 300s signed-target cache window.

    Space caches a successful signed redirect for 300 seconds. Immediately
    after replacing the mutable reader.html object, the old signed URL can
    still return the previous bytes until that read-only cache entry expires.
    Waiting here never retries a write; bucket contents were already read back.
    """
    if type(wait_cdn_seconds) is not int or wait_cdn_seconds < 0 or wait_cdn_seconds > 900:
        raise ValueError("invalid CDN verify wait")
    deadline = time.monotonic() + wait_cdn_seconds
    while True:
        try:
            return _verify_live_cdn_once(store, observation, revision, generation)
        except ValueError as error:
            message = str(error)
            retryable = message.startswith("live CDN object digest differs:") or message.startswith("live CDN gzip object is invalid:")
            if not retryable or time.monotonic() >= deadline:
                raise
            remaining = deadline - time.monotonic()
            time.sleep(min(10.0, max(0.1, remaining)))


def _write_json(path: str | Path, value: dict) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + "\n", encoding="utf-8")


def _write_github_output(path: str | None, result: dict) -> None:
    if not path:
        return
    with open(path, "a", encoding="utf-8") as stream:
        for key in ("ready", "should_publish", "revision", "generation", "reason"):
            value = result.get(key, "")
            if isinstance(value, bool):
                value = "true" if value else "false"
            if value is None:
                value = ""
            value = str(value).replace("\n", " ").replace("\r", " ")
            stream.write(f"{key}={value}\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    status = commands.add_parser("status", help="observe live Space and static bucket state")
    status.add_argument("--force", action="store_true", help="request a rebuild even when the manifest is complete")
    status.add_argument("--github-output", help="append step outputs to this GitHub Actions file")
    live_check = commands.add_parser("live-check", help="verify live Space still matches the planned revision and generation")
    live_check.add_argument("--revision", required=True)
    live_check.add_argument("--generation", required=True)
    live_check.add_argument("--wait-live-seconds", type=int, default=0)
    publish = commands.add_parser("publish", help="publish an exact static-assets build to the bucket")
    publish.add_argument("--out", required=True)
    publish.add_argument("--revision", required=True)
    publish.add_argument("--generation", required=True)
    publish.add_argument("--receipt")
    verify = commands.add_parser("verify", help="verify live signed-CDN resolution and object bytes")
    verify.add_argument("--revision", required=True)
    verify.add_argument("--generation", required=True)
    verify.add_argument("--receipt")
    verify.add_argument("--wait-live-seconds", type=int, default=0)
    verify.add_argument("--wait-cdn-seconds", type=int, default=0)
    args = parser.parse_args(argv)

    if args.command == "status":
        observation = fetch_live_observation()
        result = {
            "ready": bool(observation.get("ready")),
            "reason": observation.get("reason"),
            "revision": observation.get("revision"),
            "generation": observation.get("generation"),
            "current_apps": observation.get("current_apps", []),
            "should_publish": False,
        }
        if observation.get("ready"):
            store = S3StaticAssetStore.from_env()
            result = build_status(store, observation, force=args.force)
        _write_github_output(args.github_output, result)
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
        return 0
    if args.command == "live-check":
        observation = wait_for_ready_observation(args.wait_live_seconds)
        require_live_observation(observation, args.revision, args.generation)
        print(json.dumps({"kind": "search-static-assets-live-check", "revision": args.revision,
                          "generation": args.generation, "current_apps": observation.get("current_apps", [])},
                         ensure_ascii=False, sort_keys=True))
        return 0
    if args.command == "publish":
        store = S3StaticAssetStore.from_env()
        receipt = publish_assets(store, args.out, args.revision, args.generation)
        if args.receipt:
            _write_json(args.receipt, receipt)
        print(json.dumps(receipt, ensure_ascii=False, sort_keys=True))
        return 0
    if args.command == "verify":
        observation = wait_for_ready_observation(args.wait_live_seconds)
        store = S3StaticAssetStore.from_env()
        receipt = verify_publication(store, observation, args.revision, args.generation,
                                     wait_cdn_seconds=args.wait_cdn_seconds)
        if args.receipt:
            _write_json(args.receipt, receipt)
        print(json.dumps(receipt, ensure_ascii=False, sort_keys=True))
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
