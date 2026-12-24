#!/usr/bin/env python3
"""Build and publish sharded native/transcoded media assets."""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import os
import shutil
import tempfile
from pathlib import Path

try:
    from .convert_reader_assets import convert_item
    from .reader_assets import (AUDIO_OPUS_PROFILE, NATIVE_MEDIA_PROFILE, VIDEO_AV1_PROFILE,
                                bucket_conversion_contract, decode_search_payload,
                                eligible_native_media_direct_checkpoint,
                                is_native_browser_media_extension, native_media_direct_allowed,
                                relative_path, source_url, valid_native_media_direct_checkpoint)
    from .reader_stream_index import (
        completed_revisions, matching_relocation, matching_retired_keys, merge_indexes,
        publish_checkpoint, read_index, relocated_entry, retired_index_keys, reusable_entry,
        source_change_metadata, source_failure, unchanged_sources,
    )
except ImportError:
    from convert_reader_assets import convert_item
    from reader_assets import (AUDIO_OPUS_PROFILE, NATIVE_MEDIA_PROFILE, VIDEO_AV1_PROFILE,
                               bucket_conversion_contract, decode_search_payload,
                               eligible_native_media_direct_checkpoint,
                               is_native_browser_media_extension, native_media_direct_allowed,
                               relative_path, source_url, valid_native_media_direct_checkpoint)
    from reader_stream_index import (
        completed_revisions, matching_relocation, matching_retired_keys, merge_indexes,
        publish_checkpoint, read_index, relocated_entry, retired_index_keys, reusable_entry,
        source_change_metadata, source_failure, unchanged_sources,
    )


TARGET_BUCKET = "vomebook/reader-assets-v2"
MEDIA_EXTENSIONS = {
    "mp3", "wav", "m4a", "flac", "mpga", "ape", "wma", "amr", "aac",
    "mp4", "mov", "asx", "asf", "flv", "f4v", "rm", "rmvb", "mkv", "avi",
    "mpg", "mpeg", "mts", "ts", "wmv", "swf",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--search-data", type=Path, default=Path("output/search_data.json"))
    parser.add_argument("--revisions", type=Path, default=Path("state/commits.json"))
    parser.add_argument("--kind", choices=("audio", "video", "swf"), required=True)
    parser.add_argument("--extension", choices=("all", *sorted(MEDIA_EXTENSIONS)), default="all",
                        help="filter source extension within the selected media kind")
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--shard-count", type=int, default=1)
    parser.add_argument("--shard-index", type=int, default=0)
    parser.add_argument("--bucket", default=TARGET_BUCKET)
    parser.add_argument("--boost-canary", action="store_true")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--retry-failures", action="store_true")
    parser.add_argument("--upgrade-profiles", action="store_true",
                        help="re-encode previously native or legacy media into the modern profile")
    parser.add_argument("--strict", action="store_true")
    parser.add_argument("--workers", type=int, default=1,
                        help="concurrent source downloads/transcodes inside one shard (1-8)")
    parser.add_argument("--checkpoint-every", type=int, default=1,
                        help="publish one index checkpoint per group of attempts (1-200)")
    return parser.parse_args()


def existing_index(bucket: str, token: str | None, root: str, name: str) -> dict:
    return read_index(bucket, f"{root}/{name}", token, "media-stream-index")


def shard_for(key: str, count: int) -> int:
    return int.from_bytes(hashlib.sha256(key.encode()).digest()[:8], "big") % count


def _extension_selected(extension: str, wanted_extension: str) -> bool:
    if extension not in MEDIA_EXTENSIONS:
        return False
    return wanted_extension == "all" or extension == wanted_extension


def _record_contract(record: dict, extension: str):
    return bucket_conversion_contract(
        str(record.get("Repo") or ""), relative_path(record), extension,
        int(record.get("Size") or 0),
    )


def _contract_matches(contract, kind: str, extension: str) -> bool:
    if not contract or contract[1] != kind:
        return kind == "swf" and extension == "swf"
    return True


def _media_entry(record: dict, revisions: dict, kind: str, wanted_extension: str) -> dict | None:
    extension = str(record.get("Extension") or "").lower().lstrip(".")
    if not _extension_selected(extension, wanted_extension):
        return None
    contract = _record_contract(record, extension)
    if not _contract_matches(contract, kind, extension):
        return None
    repo = str(record.get("Repo") or "")
    revision = str(revisions.get(repo) or "")
    if not (repo and revision):
        return None
    return {
        "repo": repo, "path": relative_path(record), "extension": extension,
        "revision": revision, "source_bytes": int(record.get("Size") or 0),
    }


def select_records(path: Path, revisions: dict, kind: str, extension: str = "all") -> list[dict]:
    if extension != "all" and extension not in MEDIA_EXTENSIONS:
        raise ValueError(f"unsupported media extension: {extension}")
    wanted_extension = extension
    records = decode_search_payload(json.loads(path.read_text(encoding="utf-8")))
    selected = []
    for record in records:
        entry = _media_entry(record, revisions, kind, wanted_extension)
        if entry is not None:
            selected.append(entry)
    selected.sort(key=lambda item: (item["extension"], item["repo"], item["path"]))
    return selected


def modern_contract(kind: str) -> tuple[str, str, str] | None:
    if kind == "audio":
        return AUDIO_OPUS_PROFILE, "audio", "audio.webm"
    if kind == "video":
        return VIDEO_AV1_PROFILE, "video", "video.mp4"
    return None


def build_one(item: dict, work: Path, bucket: str, *, boost_canary: bool = False,
              force_contract: tuple[str, str, str] | None = None) -> tuple[dict, dict[str, str]]:
    extension = item["extension"]
    contract = bucket_conversion_contract(item["repo"], item["path"], extension, item["source_bytes"])
    if contract is None:
        raise ValueError(f"no media contract for {extension}")
    if force_contract is not None:
        contract = force_contract
    profile, mode, output_name = contract
    source_url_value = source_url(item["repo"], item["revision"], item["path"])
    queue_item = {
        "key": f"{item['repo']}\0{item['path']}", "repo": item["repo"], "path": item["path"],
        "extension": extension, "source_revision": item["revision"], "source_url": source_url_value,
        "source_bytes": item["source_bytes"], "profile": profile, "reader_mode": mode,
        "output_name": output_name,
    }
    bundle = work / "bundle"
    options = {"exact_source_bytes": item["source_bytes"]} if boost_canary else {}
    result = convert_item(queue_item, bundle, **options)
    artifact = bundle / result["path"]
    if not artifact.is_file():
        raise ValueError(f"converted artifact missing: {result['path']}")
    source_digest = result["source_sha256"]
    # Codec probing can change the format, filename and even ASX's media kind.
    # Publish the converter's actual artifact rather than the input contract.
    mode = result["reader_mode"]
    output_name = artifact.name
    root_kind = "swf" if mode == "swf" else mode
    remote_root = f"media/{root_kind}/{extension}/{result['sha256']}"
    remote_path = f"{remote_root}/{output_name}"
    target = work / output_name
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(artifact, target)
    entry = {
        "key": queue_item["key"], "repo": item["repo"], "path": item["path"],
        "extension": extension, "source_revision": item["revision"],
        "source_sha256": source_digest, "source_bytes": result.get("source_bytes", item["source_bytes"]),
        "mode": mode, "profile": result["profile"], "bucket": bucket,
        "object": remote_path, "bytes": target.stat().st_size,
        "sha256": result["sha256"],
    }
    return entry, {remote_path: str(target)}


def _native_direct_proof(item: dict, entry: dict) -> dict | None:
    extension = item["extension"]
    contract = bucket_conversion_contract(item["repo"], item["path"], extension, item["source_bytes"])
    if contract is None or contract[0] != NATIVE_MEDIA_PROFILE:
        return None
    if not native_media_direct_allowed(extension, item.get("source_bytes")):
        return None
    profile, mode, output_name = contract
    if (entry.get("profile") != profile or entry.get("mode") != mode
            or entry.get("sha256") != entry.get("source_sha256")
            or entry.get("bytes") != entry.get("source_bytes")
            or entry.get("source_bytes") != item["source_bytes"]
            or not str(entry.get("object") or "").endswith("/" + output_name)):
        return None
    proof = {
        "key": f"{item['repo']}\0{item['path']}", "repo": item["repo"], "path": item["path"],
        "extension": extension, "mode": mode, "profile": profile,
        "proof": "native-browser-media-codec-v1",
        "source_revision": item["revision"],
        "source_sha256": entry["source_sha256"], "source_bytes": entry["source_bytes"],
    }
    if not valid_native_media_direct_checkpoint(proof):
        return None
    return proof


def _validate_args(args: argparse.Namespace) -> None:
    if args.limit < 0 or args.shard_count < 1 or not 0 <= args.shard_index < args.shard_count:
        raise ValueError("invalid limit or shard")
    workers, checkpoint_every = getattr(args, "workers", 1), getattr(args, "checkpoint_every", 1)
    if type(workers) is not int or not 1 <= workers <= 8:
        raise ValueError("workers must be between 1 and 8")
    if type(checkpoint_every) is not int or not 1 <= checkpoint_every <= 200:
        raise ValueError("checkpoint-every must be between 1 and 200")


def _shard_index(bucket: str, token: str | None, root: str, index_name: str,
                 shard_count: int, shard_index: int, *, canonical: dict | None = None) -> dict:
    previous = existing_index(bucket, token, root, index_name)
    canonical = existing_index(bucket, token, root, "index.json") if canonical is None else canonical
    # Historical shards contained complete canonical copies; retain only this
    # shard's keys and let the canonical newer checkpoint win on conflicts.
    direct = [entry for entry in canonical.get("native_direct", [])
              if shard_for(entry["key"], shard_count) == shard_index]
    previous = merge_indexes(previous, canonical.get("files", []), canonical.get("failures", []),
                             "media-stream-index", native_direct_entries=direct)
    return {**previous, **{field: [e for e in previous.get(field, [])
                if shard_for(e["key"], shard_count) == shard_index]
                for field in ("files", "failures", "native_direct")}}


def _pending_items(args: argparse.Namespace, revisions: dict, previous: dict,
                   token: str | None) -> tuple[list[dict], set]:
    direct_entries = [entry for entry in previous.get('native_direct', [])
                      if valid_native_media_direct_checkpoint(entry)]
    if any(not valid_native_media_direct_checkpoint(entry) for entry in previous.get('native_direct', [])):
        raise ValueError('invalid native direct media checkpoint')
    eligible_direct = [entry for entry in direct_entries
                       if eligible_native_media_direct_checkpoint(entry)]
    completed = completed_revisions(previous, args.retry_failures, include_native_direct=False)
    completed.update({entry['key']: entry.get('source_revision') for entry in eligible_direct})
    failed_keys = {entry['key'] for entry in previous.get('failures', [])}
    reuse_files = [entry for entry in previous.get('files', []) if entry['key'] not in failed_keys]
    if getattr(args, "upgrade_profiles", False):
        target = modern_contract(args.kind)
        if target is not None:
            profile = target[0]
            completed = {entry['key']: entry.get('source_revision') for entry in previous.get('files', [])
                         if entry.get('profile') == profile}
            if not args.retry_failures:
                completed.update({entry['key']: entry.get('source_revision')
                                  for entry in previous.get('failures', [])})
            completed.update({entry['key']: entry.get('source_revision') for entry in eligible_direct})
            reuse_files = [entry for entry in previous.get('files', [])
                           if entry['key'] not in failed_keys and entry.get('profile') == profile]
    candidates = [item for item in select_records(args.search_data, revisions, args.kind,
                                                 getattr(args, "extension", "all"))
                  if shard_for(f"{item['repo']}\0{item['path']}", args.shard_count) == args.shard_index]
    reuse = {**previous, 'files': reuse_files + eligible_direct}
    unchanged = unchanged_sources(candidates, reuse, token)
    selected = [item for item in candidates if f"{item['repo']}\0{item['path']}" not in unchanged
                and completed.get(f"{item['repo']}\0{item['path']}") != item["revision"]]
    return selected, unchanged


def _media_relocation_accept(args):
    target = modern_contract(args.kind) if getattr(args, "upgrade_profiles", False) else None
    def accept(entry):
        if not reusable_entry(entry) or not entry.get("object"):
            return False
        if entry.get("bucket") not in (None, args.bucket):
            return False
        if target is not None and entry.get("profile") != target[0]:
            return False
        return True
    return accept


def _publish_selected(args: argparse.Namespace, selected: list[dict], previous: dict,
                      root: str, index_name: str, token: str | None, *,
                      lookup: dict | None = None, retired_keys=(),
                      relocations: dict | None = None) -> int:
    converted, failed = 0, 0
    workers = getattr(args, "workers", 1)
    checkpoint_every = getattr(args, "checkpoint_every", 1)
    retirements = set(retired_keys or ())
    hints = relocations or {}
    accepted = _media_relocation_accept(args)
    tombstones = (retired_index_keys(lookup, retirements)
                  | retired_index_keys(previous, retirements))
    options = {"boost_canary": True} if getattr(args, "boost_canary", False) else {}
    if getattr(args, "upgrade_profiles", False):
        force_contract = modern_contract(args.kind)
        if force_contract is not None:
            options["force_contract"] = force_contract
    with tempfile.TemporaryDirectory(prefix=f"reader-{args.kind}-") as directory:
        work = Path(directory)
        # A large or broken later source must not lose earlier successful work.
        for start in range(0, len(selected), checkpoint_every):
            chunk = list(enumerate(selected[start:start + checkpoint_every], start=start))
            base_index = lookup if lookup is not None else previous

            def build_item(pair, chunk=chunk, base_index=base_index):
                index, item = pair
                checkpoint_work = work / str(index)
                checkpoint_work.mkdir(parents=True, exist_ok=True)
                try:
                    key = f"{item['repo']}\0{item['path']}"
                    old = matching_relocation(base_index, item, hint=hints.get(key),
                                              retired_keys=retirements, accept=accepted)
                    if old is not None:
                        return checkpoint_work, item, (relocated_entry(old, item), {}), None
                    return checkpoint_work, item, build_one(item, checkpoint_work, args.bucket, **options), None
                except Exception as error:
                    return checkpoint_work, item, None, error

            if workers > 1 and len(chunk) > 1:
                with concurrent.futures.ThreadPoolExecutor(
                        max_workers=min(workers, len(chunk))) as pool:
                    built = list(pool.map(build_item, chunk))
            else:
                built = [build_item(pair) for pair in chunk]
            entries, failures, uploads, direct_entries = [], [], {}, []
            for checkpoint_work, item, result, error in built:
                if error is None:
                    entry, item_uploads = result
                    proof = _native_direct_proof(item, entry) if entry.get("key") else None
                    if proof is not None:
                        direct_entries.append(proof)
                    else:
                        entries.append(entry)
                        uploads.update(item_uploads)
                    converted += 1
                else:
                    failures.append(source_failure(item, error))
                    failed += 1
                    print(f"failed: {item['repo']}/{item['path']}: {type(error).__name__}: {error}", flush=True)
            if entries or failures or direct_entries:
                for entry in entries:
                    tombstones.update(matching_retired_keys(
                        base_index, {"repo": entry.get("repo", ""), "extension": entry.get("extension", "")},
                        entry.get("source_sha256"), retirements))
                checkpoint_dir = work / f"checkpoint-{start}"
                checkpoint_dir.mkdir(parents=True, exist_ok=True)
                extra = {}
                if tombstones or previous.get("retired_keys"):
                    extra["retired_keys"] = sorted(tombstones)
                    extra["persist_tombstones"] = getattr(args, "shard_count", 1) > 1
                if direct_entries:
                    extra["native_direct_entries"] = direct_entries
                previous = publish_checkpoint(args.bucket, f"{root}/{index_name}", previous,
                                              entries, failures, uploads, checkpoint_dir, token,
                                              apply=args.apply, kind="media-stream-index", **extra)
                print(f"checkpoint={root}/{index_name} converted={converted} failures={failed}", flush=True)
                shutil.rmtree(checkpoint_dir, ignore_errors=True)
            for index, _item in chunk:
                shutil.rmtree(work / str(index), ignore_errors=True)
    return failed


def main() -> int:
    args = parse_args()
    _validate_args(args)
    token = os.environ.get("HF_TOKEN")
    revisions = json.loads(args.revisions.read_text(encoding="utf-8"))
    retired_keys, relocations = source_change_metadata(args.search_data)
    root = f"media/{args.kind}"
    index_name = "index.json" if args.shard_count == 1 else f"index-{args.shard_index:02d}.json"
    canonical = existing_index(args.bucket, token, root, "index.json") if args.shard_count > 1 else None
    previous = _shard_index(args.bucket, token, root, index_name, args.shard_count, args.shard_index,
                            canonical=canonical)
    selected, unchanged = _pending_items(args, revisions, previous, token)
    print(f"unchanged_by_source_sha={len(unchanged)} pending={len(selected)}", flush=True)
    if args.limit:
        selected = selected[:args.limit]
    if not selected:
        print(f"no pending {args.kind} media sources")
        return 0
    failed = _publish_selected(args, selected, previous, root, index_name, token,
                               lookup=canonical if canonical is not None else previous,
                               retired_keys=retired_keys, relocations=relocations)
    return 1 if args.strict and failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
