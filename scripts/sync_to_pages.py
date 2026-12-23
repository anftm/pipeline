#!/usr/bin/env python3
"""Shared compact search payload and first-screen payload adapters for Pages staging."""

import json
import shutil
import urllib.parse
from pathlib import Path

# ═══════════════════════════════════════════════════════════
# 配置
# ═══════════════════════════════════════════════════════════

SEARCH_DATA_VERSION = 2
INITIAL_PAGE_SIZE = 100



def _decode_search_record(item, repos, folders):
    if not isinstance(item, list) or len(item) not in (6, 7):
        raise ValueError("invalid compact search record")
    if (type(item[0]) is not int or not 0 <= item[0] < len(repos)
            or not isinstance(item[1], str) or not isinstance(item[2], str)
            or type(item[3]) is not int or not 0 <= item[3] < len(folders)
            or type(item[5]) is not int or item[5] not in (0, 1)):
        raise ValueError("invalid compact search record")
    if len(item) == 7 and (not isinstance(item[6], str) or not item[6]):
        raise ValueError("invalid compact search record storage path")
    record = {
        "Repo": repos[item[0]],
        "File": item[1],
        "Extension": item[2],
        "Folder": folders[item[3]],
        "Size": item[4],
        "HasTxt": bool(item[5]),
    }
    if len(item) == 7:
        record["Storage"] = item[6]
    return record


def decode_search_payload(data):
    if (not isinstance(data, dict) or data.get("v") != SEARCH_DATA_VERSION
            or not isinstance(data.get("rp"), list) or not isinstance(data.get("fd"), list)
            or not isinstance(data.get("rc"), list)
            or not all(isinstance(repo, str) for repo in data["rp"])
            or not all(isinstance(folder, list) and all(isinstance(part, str) for part in folder)
                       for folder in data["fd"])):
        raise ValueError("expected a v2 compact search corpus")
    repos, folders = data["rp"], data["fd"]
    return [_decode_search_record(item, repos, folders) for item in data["rc"]]


def encode_search_payload(records: list[dict]) -> dict:
    repo_ids = {}
    repos = []
    folder_ids = {}
    folders = []
    encoded_records = []

    for record in records:
        repo = record.get("Repo", "")
        if repo not in repo_ids:
            repo_ids[repo] = len(repos)
            repos.append(repo)

        folder_tuple = tuple(record.get("Folder", []) or [])
        if folder_tuple not in folder_ids:
            folder_ids[folder_tuple] = len(folders)
            folders.append(list(folder_tuple))

        encoded = [
            repo_ids[repo],
            record.get("File", ""),
            record.get("Extension", ""),
            folder_ids[folder_tuple],
            record.get("Size", ""),
            1 if record.get("HasTxt", False) else 0,
        ]
        storage = record.get("Storage")
        if isinstance(storage, str) and storage:
            encoded.append(storage)
        encoded_records.append(encoded)

    return {
        "v": SEARCH_DATA_VERSION,
        "rp": repos,
        "fd": folders,
        "rc": encoded_records,
    }


def trim_initial_results(records: list[dict]) -> list[dict]:
    keys = ("Repo", "File", "Extension", "Folder", "Size", "HasTxt")
    results = []
    for record in records:
        item = {key: record.get(key, [] if key == "Folder" else "") for key in keys}
        storage = record.get("Storage")
        if isinstance(storage, str) and storage:
            item["Storage"] = storage
        results.append(item)
    return results


def build_initial_payload(records: list[dict], repo: str | None = None) -> dict:
    if repo:
        filtered = [record for record in records if record.get("Repo") == repo]
        mode = "repo"
    else:
        filtered = records
        mode = "global"
    return {
        "version": SEARCH_DATA_VERSION,
        "mode": mode,
        "repo": repo,
        "sort": "relevance",
        "page": 1,
        "page_size": INITIAL_PAGE_SIZE,
        "total": len(filtered),
        "results": trim_initial_results(filtered[:INITIAL_PAGE_SIZE]),
    }


def write_initial_payloads(data_dir: Path, records: list[dict]) -> list[str]:
    initial_dir = data_dir / "initial"
    repos_dir = initial_dir / "repos"
    if initial_dir.exists():
        shutil.rmtree(initial_dir)
    repos_dir.mkdir(parents=True, exist_ok=True)

    urls = ["/search/data/initial/global.json"]
    (initial_dir / "global.json").write_text(
        json.dumps(build_initial_payload(records), ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )

    repos = sorted({record.get("Repo", "") for record in records if record.get("Repo")})
    for repo in repos:
        short = repo.split("/")[-1]
        safe_short = urllib.parse.quote(short, safe="")
        (repos_dir / f"{safe_short}.json").write_text(
            json.dumps(build_initial_payload(records, repo), ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )
        urls.append(f"/search/data/initial/repos/{safe_short}.json")

    (initial_dir / "manifest.json").write_text(
        json.dumps({"version": SEARCH_DATA_VERSION, "urls": urls}, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    return urls


def normalize_browser_entry(entry: dict | None, repo: str, path: str = "") -> dict:
    entry = entry or {}
    return {
        "repo": repo,
        "path": path,
        "folders": entry.get("d") or [],
        "files": entry.get("f") or [],
    }


def write_sidebar_payloads(data_dir: Path, records: list[dict], browser_data: dict) -> list[str]:
    sidebar_dir = data_dir / "sidebar"
    repos_dir = sidebar_dir / "repos"
    if sidebar_dir.exists():
        shutil.rmtree(sidebar_dir)
    repos_dir.mkdir(parents=True, exist_ok=True)

    repo_counts = {}
    for record in records:
        repo = record.get("Repo")
        if repo:
            repo_counts[repo] = repo_counts.get(repo, 0) + 1
    repos = [{"name": repo, "count": repo_counts[repo]} for repo in sorted(repo_counts)]
    urls = ["/search/data/sidebar/global.json"]
    (sidebar_dir / "global.json").write_text(
        json.dumps({"repos": repos}, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    for repo in sorted(repo_counts):
        short = repo.split("/")[-1]
        safe_short = urllib.parse.quote(short, safe="")
        payload = normalize_browser_entry((browser_data.get(repo) or {}).get(""), repo, "")
        (repos_dir / f"{safe_short}.json").write_text(
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )
        urls.append(f"/search/data/sidebar/repos/{safe_short}.json")
    (sidebar_dir / "manifest.json").write_text(
        json.dumps({"version": SEARCH_DATA_VERSION, "urls": urls}, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    return urls


def clear_legacy_ocr_flags(records: list[dict], browser_data: dict) -> None:
    """Keep the v2 schema but never republish retired Space-txt OCR links."""
    for record in records:
        record["HasTxt"] = False
    for repo in browser_data.values():
        for entry in repo.values():
            for item in entry.get("f", []) or []:
                item["t"] = False
