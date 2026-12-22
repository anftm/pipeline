"""Offline S3 and static-output fixtures for static CDN sync/GC tests."""
from __future__ import annotations

from datetime import UTC, datetime
import io
from pathlib import Path
from typing import Any

from botocore.exceptions import ClientError


class LostResponseError(RuntimeError):
    pass


def client_error(code: str, status: int) -> ClientError:
    return ClientError(
        {"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}},
        "fake-s3",
    )


class FakeS3Client:
    def __init__(self, now: int = 1_800_000_000, page_size: int | None = None):
        self.objects: dict[str, dict[str, Any]] = {}
        self.now = now
        self.page_size = page_size
        self.sequence = 0
        self.puts: list[tuple[str, int, str | None, str | None]] = []
        self.deletes: list[tuple[str, str | None]] = []
        self.fail_after_put: set[str] = set()
        self.fail_after_delete: set[str] = set()

    def _etag(self) -> str:
        self.sequence += 1
        return f'"etag-{self.sequence:08x}"'

    def seed(self, key: str, data: bytes, content_type: str = "application/octet-stream",
             mtime: int | None = None) -> None:
        self.objects[key] = {
            "data": data,
            "content_type": content_type,
            "etag": self._etag(),
            "mtime": self.now if mtime is None else mtime,
        }

    def list_objects_v2(self, *, Bucket: str, MaxKeys: int = 1000, ContinuationToken: str | None = None, **kwargs):
        if kwargs:
            raise AssertionError(f"unexpected list kwargs: {kwargs}")
        keys = sorted(self.objects)
        start = 0 if ContinuationToken is None else int(ContinuationToken)
        page_size = self.page_size if self.page_size is not None else MaxKeys
        chunk = keys[start:start + min(MaxKeys, page_size)]
        last = start + len(chunk)
        truncated = last < len(keys)
        response: dict[str, Any] = {
            "Contents": [
                {
                    "Key": key,
                    "LastModified": datetime.fromtimestamp(self.objects[key]["mtime"], tz=UTC),
                    "ETag": self.objects[key]["etag"],
                    "Size": len(self.objects[key]["data"]),
                }
                for key in chunk
            ],
            "IsTruncated": truncated,
        }
        if truncated:
            response["NextContinuationToken"] = str(last)
        return response

    def head_object(self, *, Bucket: str, Key: str, **kwargs):
        if kwargs:
            raise AssertionError(f"unexpected head kwargs: {kwargs}")
        if Key not in self.objects:
            raise client_error("404", 404)
        item = self.objects[Key]
        return {
            "ETag": item["etag"],
            "ContentLength": len(item["data"]),
            "ContentType": item["content_type"],
            "LastModified": datetime.fromtimestamp(item["mtime"], tz=UTC),
        }

    def get_object(self, *, Bucket: str, Key: str, IfMatch: str | None = None, **kwargs):
        if kwargs:
            raise AssertionError(f"unexpected get kwargs: {kwargs}")
        if Key not in self.objects:
            raise client_error("NoSuchKey", 404)
        item = self.objects[Key]
        if IfMatch is not None and item["etag"] != IfMatch:
            raise client_error("PreconditionFailed", 412)
        return {
            "Body": io.BytesIO(item["data"]),
            "ContentLength": len(item["data"]),
            "ETag": item["etag"],
            "ContentType": item["content_type"],
            "LastModified": datetime.fromtimestamp(item["mtime"], tz=UTC),
        }

    def put_object(self, *, Bucket: str, Key: str, Body: bytes, ContentType: str | None = None,
                   IfNoneMatch: str | None = None, IfMatch: str | None = None, **kwargs):
        if kwargs:
            raise AssertionError(f"unexpected put kwargs: {kwargs}")
        if not isinstance(Body, (bytes, bytearray)):
            raise AssertionError("body must be bytes")
        existing = self.objects.get(Key)
        if IfNoneMatch is not None and IfNoneMatch != "*":
            raise AssertionError("unsupported IfNoneMatch")
        if IfNoneMatch == "*" and existing is not None:
            raise client_error("PreconditionFailed", 412)
        if IfMatch is not None:
            if existing is None:
                raise client_error("NoSuchKey", 404)
            if existing["etag"] != IfMatch:
                raise client_error("PreconditionFailed", 412)
        self.puts.append((Key, len(Body), IfNoneMatch, IfMatch))
        item = {
            "data": bytes(Body),
            "content_type": ContentType or "application/octet-stream",
            "etag": self._etag(),
            "mtime": self.now,
        }
        self.objects[Key] = item
        if Key in self.fail_after_put:
            self.fail_after_put.remove(Key)
            raise LostResponseError("put response lost after write")
        return {"ETag": item["etag"]}

    def delete_object(self, *, Bucket: str, Key: str, IfMatch: str | None = None, **kwargs):
        if kwargs:
            raise AssertionError(f"unexpected delete kwargs: {kwargs}")
        existing = self.objects.get(Key)
        if existing is None:
            raise client_error("NoSuchKey", 404)
        if IfMatch is None:
            raise AssertionError("conditional delete required")
        if existing["etag"] != IfMatch:
            raise client_error("PreconditionFailed", 412)
        self.deletes.append((Key, IfMatch))
        del self.objects[Key]
        if Key in self.fail_after_delete:
            self.fail_after_delete.remove(Key)
            raise LostResponseError("delete response lost after delete")
        return {}


def static_objects(app_hash: str = "0123456789ab", reader: bytes = b"<html>reader shell</html>\n",
                   app: bytes = b"console.log('app');\n") -> dict[str, bytes]:
    return {
        "reader.html": reader,
        f"app.{app_hash}.js": app,
        "style.abcdef123456.css": b"body{color:#111}\n",
        "reader/core/reader-contract.111111111111.js": b"export const contract = 1;\n",
        "reader/pdf/reader-v3.222222222222.mjs": b"export const reader = 2;\n",
        "vendor/pdf.min.3a88402882cf.mjs": b"export const pdf = 3;\n",
        "vendor/djvu-rs-reader/release-0123456789ab-abcdef123456/scalar/djvu_rs.js": b"djvu();\n",
        "vendor/djvu-rs-reader/release-0123456789ab-abcdef123456/scalar/djvu_rs_bg.wasm": b"\0asm\x01\0\0\0",
        "vendor/ruffle/release-0123456789ab/ruffle.js": b"ruffle();\n",
    }


def ignored_static_objects() -> dict[str, bytes]:
    return {
        "index.html": b"<html>index</html>\n",
        "sw.js": b"self.addEventListener('fetch', () => {});\n",
        "manifest.json": b"{}\n",
        "icons/icon-192.png": b"png",
        "data/initial/global.json": b"{}\n",
    }


def write_static_output(root: str | Path, objects: dict[str, bytes] | None = None, *, ignored: bool = True) -> Path:
    target = Path(root)
    target.mkdir(parents=True, exist_ok=True)
    files = dict(static_objects() if objects is None else objects)
    if ignored:
        files.update(ignored_static_objects())
    for relative, data in files.items():
        path = target / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    return target


def live_observation(revision: str = "a" * 40, generation: str = "b" * 64,
                     current_app: str = "app.0123456789ab.js", *, ready: bool = True) -> dict:
    return {
        "ready": ready,
        "reason": "ready" if ready else "runtime-not-running",
        "revision": revision,
        "generation": generation,
        "root_assets": [current_app],
        "current_apps": [current_app],
    }
