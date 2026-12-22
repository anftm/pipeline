#!/usr/bin/env python3
"""Read-only codec audit for browser-native media in the published corpus.

The audit deliberately checks the actual container/codec reported by ffprobe,
not only the file extension: ALAC-in-m4a, WAV with non-PCM codecs, MP2-in-mp3
and non-H.264/AAC mp4/mov must not be served as direct browser-native playback.
It never writes to any bucket, catalog, pointer or consumer.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import re
import subprocess
import threading
import time
from pathlib import Path

try:
    from . import reader_assets, reader_format_backlog as backlog
    from .reader_bucket_store import HubBucketStore
except ImportError:
    import reader_assets
    import reader_format_backlog as backlog
    from reader_bucket_store import HubBucketStore


AUDIO_EXTENSIONS = frozenset({"mp3", "wav", "m4a", "flac", "mpga"})
VIDEO_EXTENSIONS = frozenset({"mp4", "mov"})
NATIVE_EXTENSIONS = AUDIO_EXTENSIONS | VIDEO_EXTENSIONS
FFPROBE_READ_TIMEOUT_US = "30000000"
FFPROBE_PROBE_BYTES = "262144"
FFPROBE_ANALYZE_US = "2000000"


def _mode_for(extension: str) -> str:
    return "audio" if extension in AUDIO_EXTENSIONS else "video"


def select_native_records(records: dict) -> list[dict]:
    selected = []
    for row in records.values():
        extension = str(row.get("extension") or "").lower().lstrip(".")
        if extension not in NATIVE_EXTENSIONS:
            continue
        key = row.get("key")
        repo = row.get("repo")
        path = row.get("path")
        revision = row.get("revision")
        if (not isinstance(key, str) or key.count("\0") != 1
                or not isinstance(repo, str) or not repo
                or not isinstance(path, str) or not path
                or not isinstance(revision, str) or not re.fullmatch(r"[0-9a-f]{40}", revision)):
            raise ValueError("published native media record lacks exact source identity")
        source_bytes = row.get("bytes")
        selected.append({
            "key": key, "repo": repo, "path": path, "extension": extension,
            "mode": _mode_for(extension), "source_revision": revision,
            "source_bytes": source_bytes if type(source_bytes) is int and source_bytes >= 0 else None,
        })
    selected.sort(key=lambda item: (item["extension"], item["repo"], item["path"]))
    return selected


def _format_names(value) -> set[str]:
    if not isinstance(value, dict):
        return set()
    raw = value.get("format_name")
    if not isinstance(raw, str):
        return set()
    return {part.strip().lower() for part in raw.split(",") if part.strip()}


def _is_attached_picture(stream: dict) -> bool:
    disposition = stream.get("disposition")
    return isinstance(disposition, dict) and bool(disposition.get("attached_pic"))


def classify_probe(extension: str, mode: str, probe: dict) -> dict:
    """Return a deterministic compatibility verdict for one ffprobe result."""
    extension = str(extension).lower().lstrip(".")
    streams = probe.get("streams") if isinstance(probe, dict) else None
    if not isinstance(streams, list) or not streams:
        return {"supported": False, "reason": "ffprobe returned no streams", "streams": []}
    audio = [stream for stream in streams
             if isinstance(stream, dict) and stream.get("codec_type") == "audio"]
    video = [stream for stream in streams
             if isinstance(stream, dict) and stream.get("codec_type") == "video"
             and not _is_attached_picture(stream)]
    formats = _format_names(probe.get("format"))
    summary = []
    for stream in streams:
        if not isinstance(stream, dict):
            continue
        summary.append({
            "type": stream.get("codec_type"),
            "codec": stream.get("codec_name"),
            "profile": stream.get("profile"),
            "pix_fmt": stream.get("pix_fmt"),
            "attached_pic": _is_attached_picture(stream),
        })
    base = {"format_names": sorted(formats), "streams": summary}

    if extension not in NATIVE_EXTENSIONS or mode != _mode_for(extension):
        return {**base, "supported": False, "reason": "extension/mode is not browser-native media"}

    if mode == "audio":
        if not audio or video:
            return {**base, "supported": False,
                    "reason": "audio asset must contain audio streams only"}
        codec = str(audio[0].get("codec_name") or "")
        if extension == "wav":
            compatible = "wav" in formats and codec.startswith("pcm_")
            expected = "wav container with PCM audio"
        else:
            wanted = {"mp3": "mp3", "mpga": "mp3", "flac": "flac", "m4a": "aac"}[extension]
            compatible = codec == wanted
            expected = f"{wanted} audio codec"
        if not compatible:
            return {**base, "supported": False,
                    "reason": f"{extension} requires {expected}; got {codec or 'unknown'}"}
        return {**base, "supported": True, "reason": "verified native audio codec"}

    if len(video) != 1 or len(audio) > 1:
        return {**base, "supported": False,
                "reason": "video asset must contain one video and at most one audio stream"}
    video_codec = str(video[0].get("codec_name") or "")
    pix_fmt = str(video[0].get("pix_fmt") or "")
    audio_codec = str(audio[0].get("codec_name") or "") if audio else ""
    compatible = (bool(formats.intersection({"mov", "mp4", "m4a", "3gp", "3g2", "mj2"}))
                  and video_codec == "h264" and pix_fmt == "yuv420p"
                  and (not audio or audio_codec == "aac"))
    if not compatible:
        return {**base, "supported": False,
                "reason": ("video requires H.264 yuv420p with AAC or silent audio; "
                           f"got {video_codec}/{pix_fmt}" + (f" + {audio_codec}" if audio else ""))}
    return {**base, "supported": True, "reason": "verified native H.264/AAC video codec"}


def _sanitize_error(text: str, limit: int = 400) -> str:
    text = " ".join(str(text or "").replace("\x00", " ").split())
    # Error text starts with the request URL followed by ": <reason>". Keep the
    # reason instead of truncating inside a long percent-encoded public path.
    if text.startswith(("http://", "https://")):
        marker = text.find(": ", 8)
        if marker != -1:
            text = "<url>" + text[marker:]
    # Error text may echo a redirect URL; never keep query credentials.
    text = re.sub(r"(https?://[^\s?]+)\?[^\s]*", r"\1?<redacted>", text)
    return text[:limit]


class _RateLimiter:
    def __init__(self, requests_per_second: float):
        self.interval = 1.0 / requests_per_second
        self.lock = threading.Lock()
        self.next_at = 0.0

    def wait(self) -> None:
        with self.lock:
            now = time.monotonic()
            at = max(now, self.next_at)
            self.next_at = at + self.interval
        if at > now:
            time.sleep(at - now)


def probe_remote(url: str, extension: str, mode: str, *, ffprobe: str = "ffprobe",
                 timeout: int = 60, rate_limiter: "_RateLimiter | None" = None,
                 attempts: int = 2) -> dict:
    command = [
        ffprobe, "-v", "error", "-rw_timeout", FFPROBE_READ_TIMEOUT_US,
        "-probesize", FFPROBE_PROBE_BYTES, "-analyzeduration", FFPROBE_ANALYZE_US,
        "-show_streams", "-show_format", "-of", "json", url,
    ]
    failure = ""
    for attempt in range(attempts):
        if rate_limiter is not None:
            rate_limiter.wait()
        try:
            completed = subprocess.run(command, capture_output=True, text=True, timeout=timeout)
        except subprocess.TimeoutExpired:
            failure = "ffprobe timeout"
            completed = None
        except OSError as error:
            return {"supported": False, "reason": f"ffprobe unavailable: {_sanitize_error(str(error))}",
                    "streams": []}
        if completed is not None:
            if completed.returncode == 0:
                try:
                    probe = json.loads(completed.stdout)
                except (TypeError, json.JSONDecodeError):
                    return {"supported": False, "reason": "ffprobe returned invalid JSON", "streams": []}
                return classify_probe(extension, mode, probe)
            failure = "ffprobe failed: " + _sanitize_error(completed.stderr or completed.stdout)
        if attempt + 1 < attempts and re.search(
                r"4XX Client Error|5XX Server Error|429|Connection|timed out|Timeout", failure):
            time.sleep(min(15, 3 * (attempt + 1)))
            continue
        break
    return {"supported": False, "reason": failure, "streams": []}


def _audit_one(item: dict, *, ffprobe: str, timeout: int, rate_limiter=None) -> dict:
    url = reader_assets.source_url(item["repo"], item["source_revision"], item["path"])
    verdict = probe_remote(url, item["extension"], item["mode"], ffprobe=ffprobe,
                           timeout=timeout, rate_limiter=rate_limiter)
    status = "supported" if verdict.get("supported") else "unsupported"
    if verdict.get("reason", "").startswith(("ffprobe timeout", "ffprobe unavailable", "ffprobe failed")):
        status = "error"
    return {**item, "status": status, "reason": verdict.get("reason", ""),
            "format_names": verdict.get("format_names", []),
            "streams": verdict.get("streams", [])}


def _parse_options(raw: str | None) -> dict:
    if raw is None or not str(raw).strip():
        return {"workers": 16, "sample_per_extension": 0, "requests_per_second": 8.0}
    value = json.loads(raw)
    if not isinstance(value, dict) or set(value) - {"workers", "sample_per_extension",
                                                     "requests_per_second"}:
        raise ValueError("audit options require exact keys workers/sample_per_extension/requests_per_second")
    workers = value.get("workers", 16)
    sample = value.get("sample_per_extension", 0)
    rate = value.get("requests_per_second", 8.0)
    if type(workers) is not int or not 1 <= workers <= 32:
        raise ValueError("workers must be between 1 and 32")
    if type(sample) is not int or sample < 0:
        raise ValueError("sample_per_extension must be a nonnegative int")
    if type(rate) not in (int, float) or not 0.1 <= float(rate) <= 32:
        raise ValueError("requests_per_second must be between 0.1 and 32")
    return {"workers": workers, "sample_per_extension": sample,
            "requests_per_second": float(rate)}


def _sample_records(records: list[dict], sample: int) -> list[dict]:
    if sample == 0:
        return records
    counts: dict[str, int] = {}
    result = []
    for item in records:
        extension = item["extension"]
        if counts.get(extension, 0) >= sample:
            continue
        counts[extension] = counts.get(extension, 0) + 1
        result.append(item)
    return result


def run(*, store=None, options: dict | None = None, ffprobe: str = "ffprobe",
        timeout: int = 60) -> dict:
    if options is None:
        options = {"workers": 16, "sample_per_extension": 0, "requests_per_second": 8.0}
    workers = options.get("workers")
    sample = options.get("sample_per_extension", 0)
    rate = options.get("requests_per_second", 8.0)
    if type(workers) is not int or not 1 <= workers <= 32:
        raise ValueError("workers must be between 1 and 32")
    if type(sample) is not int or sample < 0:
        raise ValueError("sample_per_extension must be a nonnegative int")
    if type(rate) not in (int, float) or not 0.1 <= float(rate) <= 32:
        raise ValueError("requests_per_second must be between 0.1 and 32")
    rate_limiter = _RateLimiter(float(rate))
    store = HubBucketStore() if store is None else store
    pointer_raw = store.read_bytes(backlog.SEARCH_BUCKET, backlog.CURRENT)
    generation = backlog.search_publication_pointer.decode_pointer(pointer_raw)["desired"]
    manifest_raw, corpus, revisions = backlog.capture_generation(store, generation)
    records = backlog.source_records(corpus, revisions)
    selected = _sample_records(select_native_records(records), sample)
    results = []
    start = time.monotonic()
    if workers == 1 or len(selected) <= 1:
        for item in selected:
            results.append(_audit_one(item, ffprobe=ffprobe, timeout=timeout,
                                      rate_limiter=rate_limiter))
    else:
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(_audit_one, item, ffprobe=ffprobe, timeout=timeout,
                                   rate_limiter=rate_limiter)
                       for item in selected]
            for index, future in enumerate(futures, start=1):
                results.append(future.result())
                if index % 500 == 0:
                    print(f"probed {index}/{len(selected)}", flush=True)
    # Re-read the exact immutable inputs and pointer: an in-flight publication
    # invalidates the point-in-time audit instead of mixing generations.
    if store.read_bytes(backlog.SEARCH_BUCKET, backlog.CURRENT) != pointer_raw:
        raise ValueError("search pointer changed during native media codec audit")
    if store.read_bytes(backlog.SEARCH_BUCKET, f"generations/{generation}/manifest.json") != manifest_raw:
        raise ValueError("search manifest changed during native media codec audit")
    by_extension = {}
    for extension in sorted(NATIVE_EXTENSIONS):
        subset = [row for row in results if row["extension"] == extension]
        by_extension[extension] = {
            "checked": len(subset),
            "supported": sum(row["status"] == "supported" for row in subset),
            "unsupported": sum(row["status"] == "unsupported" for row in subset),
            "errors": sum(row["status"] == "error" for row in subset),
        }
    return {
        "version": 1,
        "kind": "reader-native-media-codec-audit",
        "search_generation": generation,
        "record_count": len(records),
        "native_media_records": len(select_native_records(records)),
        "sampled_records": len(selected),
        "supported": sum(row["status"] == "supported" for row in results),
        "unsupported": sum(row["status"] == "unsupported" for row in results),
        "errors": sum(row["status"] == "error" for row in results),
        "by_extension": by_extension,
        "results": results,
        "unsupported_keys": [row["key"] for row in results if row["status"] == "unsupported"],
        "error_keys": [row["key"] for row in results if row["status"] == "error"],
        "workers": workers,
        "requests_per_second": float(rate),
        "elapsed_seconds": round(time.monotonic() - start, 1),
        "remote_writes": 0,
        "publication_ready": False,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--resource-json", default="")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--ffprobe", default="ffprobe")
    parser.add_argument("--probe-timeout", type=int, default=60)
    args = parser.parse_args()
    options = _parse_options(args.resource_json)
    report = run(options=options, ffprobe=args.ffprobe, timeout=args.probe_timeout)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
                           encoding="utf-8")
    print(json.dumps({key: report[key] for key in (
        "search_generation", "native_media_records", "sampled_records", "supported",
        "unsupported", "errors", "by_extension", "elapsed_seconds")}, ensure_ascii=False), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
