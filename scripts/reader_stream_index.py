"""Durable per-format Reader checkpoints and shard-safe canonical merges."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path

from huggingface_hub import HfApi, HfFileSystem

try:
    from . import reader_lifecycle
    from .reader_chapter_profiles import EPUB_PROFILE, ebook_profile_upgrade
    from .shared import batch_bucket_files_with_retry, hash_file
    from .reader_bucket_store import S3_RETRY_CODES, retry_read, retry_s3, s3_error_code
except ImportError:
    import reader_lifecycle
    from reader_chapter_profiles import EPUB_PROFILE, ebook_profile_upgrade
    from shared import batch_bucket_files_with_retry, hash_file
    from reader_bucket_store import S3_RETRY_CODES, retry_read, retry_s3, s3_error_code


S3_READBACK_COOLDOWN_SECONDS = 300
_s3_readback_retry_at = 0.0


def validate_index(value: dict, path: str) -> dict:
    if (not isinstance(value, dict) or not isinstance(value.get("files"), list)
            or not isinstance(value.get("failures", []), list)):
        raise ValueError(f"invalid Reader stream index: {path}")
    for field in ("files", "failures"):
        if any(not isinstance(entry, dict) or not isinstance(entry.get("key"), str)
               or not entry["key"] for entry in value.get(field, [])):
            raise ValueError(f"invalid Reader stream {field}: {path}")
    return value


def read_index(bucket: str, path: str, token: str | None, kind: str) -> dict:
    def load():
        fs = HfFileSystem(token=token)
        uri = f"hf://buckets/{bucket}/{path}"
        fs.invalidate_cache(uri)
        with fs.open(uri, "rb") as stream:
            value = json.loads(stream.read().decode("utf-8"))
        return validate_index(value, f"{bucket}/{path}")
    try:
        return retry_read(load)
    except FileNotFoundError:
        return {"version": 1, "kind": kind, "files": [], "failures": []}


def shard_for(key: str, count: int) -> int:
    return int.from_bytes(hashlib.sha256(key.encode()).digest()[:8], "big") % count


def reusable_entry(entry: dict) -> bool:
    expected = {"ffmpeg-audio-mp3-v1": "audio.mp3",
                "ffmpeg-audio-opus-webm-v2": "audio.webm",
                "ffmpeg-audio-opus-webm-v3": "audio.webm",
                "ffmpeg-video-mp4-h264-aac-v1": "video.mp4",
                "ffmpeg-video-mp4-av1-aac-v2": "video.mp4"}.get(entry.get("profile"))
    return expected is None or str(entry.get("object") or "").endswith("/" + expected)


def _success_clears_failure(entry, failure):
    return (reusable_entry(entry)
            and (failure.get("source_revision") == entry.get("source_revision")
                 or (entry.get("checkpointed_at")
                     and failure.get("checkpointed_at", "") <= entry["checkpointed_at"]))
            and (not failure.get("profile") or failure.get("profile") == entry.get("profile")))


def _preserves_epub_profile(old, entry, kind):
    # The exact EPUB publisher advances the canonical profile without
    # rewriting shards. A subsequent finalizer must not restore a known
    # predecessor for the same source bytes, even if it has a timestamp.
    source = old.get('source_sha256')
    return (kind == 'ebook-chapter-stream-index' and old.get('profile') == EPUB_PROFILE
            and old.get('source_extension', old.get('extension')) == 'epub'
            and entry.get('source_extension', entry.get('extension')) == 'epub'
            and isinstance(source, str) and re.fullmatch(r'[0-9a-f]{64}', source)
            and entry.get('source_sha256') == source
            and ebook_profile_upgrade('epub', entry.get('profile')) == EPUB_PROFILE)


def source_revisions_authority(source_revisions=None):
    if source_revisions is not None:
        return source_revisions
    if os.environ.get('READER_MERGE_SOURCE_GUARD') == 'true':
        try:
            from . import reader_format_backlog as backlog
        except ImportError:
            import reader_format_backlog as backlog
        return backlog.current_source_revisions()
    return None


def source_entry_is_current(entry, source_revisions):
    if source_revisions is None:
        return True
    repo = entry.get('repo')
    if not repo and isinstance(entry.get('key'), str) and '\0' in entry['key']:
        repo = entry['key'].split('\0', 1)[0]
    return repo in source_revisions and entry.get('source_revision') == source_revisions[repo]


def _same_source_content(left, right):
    return (left.get('source_revision') == right.get('source_revision')
            and left.get('source_sha256') == right.get('source_sha256'))


def stale_source_update(current, entry, source_revisions=None):
    """A stale generation result must not replace different newer content."""
    revisions = source_revisions_authority(source_revisions)
    return bool(revisions is not None and current
                and not _same_source_content(current, entry)
                and not source_entry_is_current(entry, revisions))


def _merge_success_entry(files, errors, entry, kind, source_revisions=None):
    old = files.get(entry["key"], {})
    if _preserves_epub_profile(old, entry, kind):
        return
    # Current published-revision results remain authoritative; stale results
    # may only fill missing keys or update identical source content.
    if stale_source_update(old, entry, source_revisions):
        return
    if old.get("checkpointed_at", "") > entry.get("checkpointed_at", ""):
        return
    files[entry["key"]] = entry
    # A successful old revision must not erase a newer revision's failure.
    failure = errors.get(entry["key"], {})
    if _success_clears_failure(entry, failure):
        errors.pop(entry["key"], None)


def _success_blocks_failure(current, failure, failure_time, current_time, kind):
    success_is_newer = bool(current_time) and failure_time <= current_time
    same_success = (current.get('source_revision') == failure.get('source_revision')
                    and (kind != 'image-stream-index' or not failure_time))
    return (reusable_entry(current) and (success_is_newer or same_success)
            and (not failure.get("profile") or current.get("profile") == failure["profile"]))


def _merge_failure_entry(files, errors, failure, kind, source_revisions=None):
    key = failure["key"]
    current = files.get(key, {})
    if (source_revisions is not None and current
            and current.get('source_revision') != failure.get('source_revision')
            and not source_entry_is_current(failure, source_revisions)):
        return
    failure_time, current_time = failure.get('checkpointed_at', ''), current.get('checkpointed_at', '')
    # For image checkpoints, record a failed explicit retry even when an
    # older route for that same source remains usable. Other stream types
    # retain their established same-revision completion semantics.
    if _success_blocks_failure(current, failure, failure_time, current_time, kind):
        return
    if errors.get(key, {}).get("checkpointed_at", "") <= failure_time:
        errors[key] = failure


def merge_indexes(previous: dict, entries: list[dict], failures: list[dict], kind: str, *,
                  source_revisions=None) -> dict:
    source_revisions = source_revisions_authority(source_revisions)
    files = {entry["key"]: entry for entry in previous.get("files", [])}
    errors = {entry["key"]: entry for entry in previous.get("failures", [])}
    for entry in entries:
        _merge_success_entry(files, errors, entry, kind, source_revisions)
    for failure in failures:
        _merge_failure_entry(files, errors, failure, kind, source_revisions)
    return {"version": 1, "kind": kind,
            "files": [files[key] for key in sorted(files)],
            "failures": [errors[key] for key in sorted(errors)]}


def completed_revisions(index: dict, retry_failures: bool = False) -> dict[str, str]:
    result = {entry["key"]: entry.get("source_revision") for entry in index.get("files", []) if reusable_entry(entry)}
    if not retry_failures:
        result.update({entry["key"]: entry.get("source_revision") for entry in index.get("failures", [])})
    return result


def _unchanged_source_groups(records, files):
    groups = {}
    for item in records:
        key = item.get("key") or f"{item['repo']}\0{item['path']}"
        entry = files.get(key, {})
        if (not reusable_entry(entry) or not entry.get("source_sha256")
                or entry.get("source_revision") == item["revision"]):
            continue
        repo, path = key.split("\0", 1)
        groups.setdefault((repo, item["revision"]), []).append((path, key))
    return groups


def _remote_lfs_sha256(remote):
    lfs = getattr(remote, "lfs", None)
    if isinstance(lfs, dict):
        return lfs.get("sha256")
    return getattr(lfs, "sha256", None)


def _mark_unchanged_pairs(api, repo, revision, pairs, files, unchanged):
    for start in range(0, len(pairs), 100):
        batch = pairs[start:start + 100]
        metadata = retry_read(lambda: api.get_paths_info(repo, [path for path, _ in batch],
                                                        revision=revision, repo_type="dataset"))
        by_path = {entry.path: entry for entry in metadata}
        for path, key in batch:
            remote = by_path.get(path)
            digest = _remote_lfs_sha256(remote)
            if digest and digest == files[key]["source_sha256"]:
                unchanged.add(key)


def unchanged_sources(records: list[dict], index: dict, token: str | None) -> set[str]:
    """A repository commit bump alone must not re-download unchanged LFS media/books."""
    files = {entry["key"]: entry for entry in index.get("files", [])}
    groups = _unchanged_source_groups(records, files)
    unchanged = set()
    api = HfApi(token=token)
    for (repo, revision), pairs in groups.items():
        _mark_unchanged_pairs(api, repo, revision, pairs, files, unchanged)
    return unchanged


def source_failure(item: dict, error: Exception) -> dict:
    return {"key": f"{item['repo']}\0{item['path']}", "repo": item["repo"], "path": item["path"],
            "extension": item.get("extension", ""), "source_revision": item["revision"],
            "checkpointed_at": datetime.now(timezone.utc).isoformat(),
            "error": f"{type(error).__name__}: {error}"[:2000]}


@lru_cache(maxsize=1)
def s3_client():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", endpoint_url="https://s3.hf.co/vomebook",
        aws_access_key_id=os.environ["HF_S3_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["HF_S3_SECRET_ACCESS_KEY"],
        config=Config(region_name="us-east-1", s3={"addressing_style": "path"},
                      connect_timeout=10, read_timeout=60, retries={"mode": "adaptive", "max_attempts": 8}))


def remote_identity(fs: HfFileSystem, bucket: str, path: str) -> tuple[str, int] | None:
    global _s3_readback_retry_at
    use_s3 = bool(bucket == "vomebook/reader-assets-v2" and os.environ.get("HF_S3_ACCESS_KEY_ID")
                  and os.environ.get("HF_S3_SECRET_ACCESS_KEY"))
    cooling_down = time.monotonic() < _s3_readback_retry_at
    if use_s3:
        from botocore.exceptions import ClientError

        def read():
            response = s3_client().get_object(Bucket="reader-assets-v2", Key=path)
            body = response["Body"]
            digest, size = hashlib.sha256(), 0
            try:
                while chunk := body.read(1024 * 1024):
                    digest.update(chunk)
                    size += len(chunk)
            finally:
                body.close()
            return digest.hexdigest(), size
        try:
            # During cooldown do not abandon S3: one attempt keeps the fast path
            # available, and Hub is used only if that single read still fails.
            return retry_s3(read, attempts=1) if cooling_down else retry_s3(read)
        except FileNotFoundError:
            return None
        except ClientError as error:
            code, status = s3_error_code(error)
            if str(code) not in S3_RETRY_CODES and status not in {500, 502, 503, 504}:
                raise
            # The upload may already exist. Never advance from an exhausted S3
            # read: independently read the exact same current-bucket object.
            _s3_readback_retry_at = time.monotonic() + S3_READBACK_COOLDOWN_SECONDS
            print("transient S3 readback retries exhausted; verifying exact current-bucket bytes "
                  f"through Hub for {S3_READBACK_COOLDOWN_SECONDS}s", flush=True)

    def read_hub():
        uri = f"hf://buckets/{bucket}/{path}"
        fs.invalidate_cache(uri)
        with fs.open(uri, "rb") as stream:
            digest, size = hashlib.sha256(), 0
            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)
                size += len(chunk)
            return digest.hexdigest(), size

    try:
        return retry_read(read_hub)
    except FileNotFoundError:
        return None


def _is_full_chm_epub(remote):
    return (isinstance(remote, str)
            and re.fullmatch(r'native/ebook/chm/[0-9a-f]{64}/document\.epub', remote) is not None)


def _prohibit_chm_upload(uploads):
    if any(_is_full_chm_epub(remote) for remote in uploads):
        raise ValueError('publishing a full CHM EPUB is prohibited')


def _stamp_failures(failures):
    for failure in failures:
        failure.setdefault("checkpointed_at", datetime.now(timezone.utc).isoformat())


def _prune_entry_roots(resources):
    return {root for root in resources
            if not any(root.startswith(other + "/") for other in resources if other != root)}


def _entry_roots(entry, kind):
    resources = {entry["root"]} if entry.get("root") else set()
    for field in ("object", "manifest", "fallback"):
        if entry.get(field):
            resources.add(str(Path(entry[field]).parent))
    if kind == 'image-stream-index' and entry.get('path'):
        resources.add(str(Path(entry['path']).parent))
    return _prune_entry_roots(resources)


def _stage_processing_entry(bucket, entry, kind, work):
    resources = _entry_roots(entry, kind)
    identity = hashlib.sha256(
        (entry["key"] + "\0" + "\0".join(sorted(resources))).encode()
    ).hexdigest()[:32]
    record_path = f"reader-index/processing/stream-upload-{identity}.json"
    entry["processing_roots"] = sorted(set(entry.get("processing_roots", [])) | {record_path})
    record = reader_lifecycle.processing_record(
        [{"bucket": bucket, "root": root} for root in sorted(resources)],
        "reader-stream-upload", {"repository": os.environ.get("GITHUB_REPOSITORY", ""),
                                 "run_id": os.environ.get("GITHUB_RUN_ID", ""),
                                 "attempt": os.environ.get("GITHUB_RUN_ATTEMPT", "")})
    local = work / "processing" / Path(record_path).name
    local.parent.mkdir(parents=True, exist_ok=True)
    local.write_text(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
    return str(local), record_path


def _stage_entries(bucket, entries, kind, work):
    roots = []
    for entry in entries:
        entry["checkpointed_at"] = datetime.now(timezone.utc).isoformat()
        roots.append(_stage_processing_entry(bucket, entry, kind, work))
    return roots


UPLOAD_VERIFY_WORKERS = 16


def _parallel_remote_identities(bucket, paths, token):
    """Verify immutable objects concurrently; large EPUB bundles can have >10k files."""
    if not paths:
        return {}
    local = threading.local()

    def fs_for_thread():
        fs = getattr(local, "fs", None)
        if fs is None:
            fs = HfFileSystem(token=token)
            local.fs = fs
        return fs

    def verify(remote):
        return remote, remote_identity(fs_for_thread(), bucket, remote)

    workers = min(UPLOAD_VERIFY_WORKERS, len(paths))
    with ThreadPoolExecutor(max_workers=max(1, workers), thread_name_prefix="reader-ole-check") as pool:
        return dict(pool.map(verify, paths))


def _upload_content(bucket, uploads, token):
    def local_identity(item):
        remote, local = item
        return remote, hash_file(Path(local))

    if uploads:
        with ThreadPoolExecutor(max_workers=min(UPLOAD_VERIFY_WORKERS, len(uploads)),
                                 thread_name_prefix="reader-ole-hash") as pool:
            identities = dict(pool.map(local_identity, uploads.items()))
    else:
        identities = {}
    current = _parallel_remote_identities(bucket, sorted(uploads), token)
    additions = []
    for remote, local in sorted(uploads.items()):
        existing = current[remote]
        if existing is None:
            additions.append((local, remote))
        elif existing != identities[remote]:
            raise ValueError(f"immutable Reader stream object has different bytes: {remote}")
    if additions:
        batch_bucket_files_with_retry(bucket, additions, token, reset_xet_on_retry=True)
    if uploads:
        # Reopen after upload, never infer completeness from upload success.
        readback = _parallel_remote_identities(bucket, list(uploads), token)
        for remote in uploads:
            if readback[remote] != identities[remote]:
                raise ValueError(f"Reader stream object readback failed: {remote}")


def _commit_checkpoint(bucket, path, checkpoint, payload, token, kind):
    batch_bucket_files_with_retry(bucket, [(str(checkpoint), path)], token, reset_xet_on_retry=True)
    if read_index(bucket, path, token, kind) != payload:
        raise ValueError(f"Reader stream checkpoint readback failed: {path}")


def publish_checkpoint(bucket: str, path: str, previous: dict, entries: list[dict],
                       failures: list[dict], uploads: dict[str, str], work: Path,
                       token: str | None, *, apply: bool, kind: str, source_revisions=None) -> dict:
    """Protect/upload content before the index; even all-failed batches persist."""
    # No chapter producer, including repair jobs, may recreate the retired
    # CHM full-book EPUB namespace. Check before writing processing roots or
    # any other remote control. Existing legacy references remain untouched
    # until the explicitly guarded retirement has handed off both Readers.
    _prohibit_chm_upload(uploads)
    _stamp_failures(failures)
    roots = _stage_entries(bucket, entries, kind, work)
    payload = merge_indexes(previous, entries, failures, kind, source_revisions=source_revisions)
    checkpoint = work / "checkpoint.json"
    checkpoint.write_text(json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    if apply:
        if roots:
            batch_bucket_files_with_retry(bucket, roots, token, reset_xet_on_retry=True)
        _upload_content(bucket, uploads, token)
        _commit_checkpoint(bucket, path, checkpoint, payload, token, kind)
    return payload


def _entry_extension(entry):
    return str(entry.get("source_extension") or
               Path(entry["key"].split("\0")[-1]).suffix.lstrip(".")).lower()


def _owned_shard_entry(entry, source_extensions, shard_count, shard):
    return (_entry_extension(entry) in source_extensions
            and shard_for(entry["key"], shard_count) == shard)


def _sanitize_chm_entry(kind, previous, entry):
    # Once a canonical CHM chapter route has explicitly dropped its
    # legacy EPUB, an old pending shard must not reintroduce it. Keep
    # every chapter field unchanged; other ebook formats are unaffected.
    if (kind == 'ebook-chapter-stream-index' and _entry_extension(entry) == 'chm'
            and previous and not previous.get('fallback') and not previous.get('object')):
        if entry.get('fallback') or entry.get('object'):
            # A stale shard must not restore either the EPUB or its
            # old chapter version over a sanitized canonical route.
            return previous
        entry = dict(entry)
        for field in ('fallback_sha256', 'fallback_bytes', 'fallback_source_sha256'):
            entry.pop(field, None)
    return entry


def _merge_shard_payload(kind, result, payload, shard, source_extensions, shard_count,
                         source_revisions=None):
    current_files = {entry['key']: entry for entry in result.get('files', [])}
    selected = []
    for entry in payload.get('files', []):
        if not _owned_shard_entry(entry, source_extensions, shard_count, shard):
            continue
        previous = current_files.get(entry['key'])
        selected.append(_sanitize_chm_entry(kind, previous, entry))
    return merge_indexes(result, selected,
                         [e for e in payload.get("failures", [])
                          if _owned_shard_entry(e, source_extensions, shard_count, shard)], kind,
                         source_revisions=source_revisions)


def merge_shards(canonical: dict, shards: list[tuple[int, dict]], kind: str,
                 source_extensions: set[str], shard_count: int = 8, *,
                 source_revisions=None) -> dict:
    """Ignore stale full-index copies belonging to other extensions/shards."""
    source_revisions = source_revisions_authority(source_revisions)
    result = canonical
    for shard, payload in shards:
        validate_index(payload, f"shard {shard}")
        result = _merge_shard_payload(kind, result, payload, shard, source_extensions,
                                      shard_count, source_revisions)
    return result


def run_documents(selected: list[dict], *, bucket: str, token: str | None, limit: int,
                  retry_failures: bool, strict: bool, apply: bool, prefix: str,
                  kind: str, build, work: Path, checkpoint_every: int = 10) -> int:
    attempts, converted, failed = 0, 0, 0
    categories = sorted({f"{prefix}/{item['extension']}" for item in selected})
    for category in categories:
        path = f"{category}/index.json"
        previous = read_index(bucket, path, token, kind)
        completed = completed_revisions(previous, retry_failures)
        pending = [item for item in selected if f"{prefix}/{item['extension']}" == category
                   and completed.get(f"{item['repo']}\0{item['path']}") != item["revision"]]
        if limit:
            pending = pending[:max(0, limit - attempts)]
        for start in range(0, len(pending), checkpoint_every):
            entries, failures, uploads = [], [], {}
            batch_work = work / category.replace("/", "_") / str(start)
            batch_work.mkdir(parents=True, exist_ok=True)
            for number, item in enumerate(pending[start:start + checkpoint_every]):
                attempts += 1
                try:
                    entry, files = build(item, batch_work / str(number), token, bucket)
                    entries.append(entry)
                    uploads.update(files)
                    converted += 1
                except Exception as error:
                    failures.append(source_failure(item, error))
                    failed += 1
                    print(f"failed: {item['repo']}/{item['path']}: {type(error).__name__}: {error}", flush=True)
            previous = publish_checkpoint(bucket, path, previous, entries, failures, uploads,
                                          batch_work, token, apply=apply, kind=kind)
            print(f"checkpoint={path} converted={len(entries)} failures={len(failures)} apply={apply}", flush=True)
            shutil.rmtree(batch_work)
    print(f"attempted={attempts} converted={converted} failures={failed}", flush=True)
    return 1 if strict and failed else 0
