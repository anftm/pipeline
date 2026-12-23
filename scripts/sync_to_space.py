#!/usr/bin/env python3
"""Shared compact search payload, index and first-screen payload adapters for Space staging."""

import json
import hashlib
import re
import shutil
import urllib.parse
from pathlib import Path
from collections import defaultdict
import jieba

# ═══════════════════════════════════════════════════════════
# 配置
# ═══════════════════════════════════════════════════════════

SEARCH_DATA_VERSION = 2
INITIAL_PAGE_SIZE = 100
NGRAM_MAGIC = b"VNG3"
WORD_INDEX_MAGIC = b"VWI2"
WORD_INDEX_TOKENIZER = "jieba-0.42.1-cjk-char-v1"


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


def encode_varint(value: int) -> bytes:
    output = bytearray()
    while value >= 0x80:
        output.append((value & 0x7F) | 0x80)
        value >>= 7
    output.append(value)
    return bytes(output)


def tokenize(text: str) -> set[str]:
    text_lower = text.lower()
    tokens = re.findall(r"[a-z0-9]+", text_lower)
    chinese_text = re.sub(r"[a-z0-9\s]+", " ", text_lower)
    chinese_text = re.sub(r"[^\u4e00-\u9fff\u3400-\u4dbf\s]+", " ", chinese_text)
    chinese_tokens = jieba.lcut(chinese_text)
    tokens.extend(token.strip() for token in chinese_tokens if token.strip())
    chinese_token_set = set(chinese_tokens)
    tokens.extend(
        char for char in text_lower
        if ("\u4e00" <= char <= "\u9fff" or "\u3400" <= char <= "\u4dbf")
        and char not in chinese_token_set
    )
    return set(tokens)


def search_fields(records: list[dict]) -> list[tuple[str, str, str]]:
    return [
        (
            str(record.get("File") or "").lower(),
            str(record.get("Repo") or "").lower(),
            "/".join(str(item).lower() for item in (record.get("Folder") or [])),
        )
        for record in records
    ]


def search_fields_digest(fields: list[tuple[str, str, str]]) -> bytes:
    digest = hashlib.sha256()
    for values in fields:
        for value in values:
            digest.update(value.encode("utf-8"))
            digest.update(b"\0")
    return digest.digest()


def encode_postings(record_ids) -> bytes:
    output = bytearray()
    previous = 0
    for record_id in record_ids:
        output.extend(encode_varint(record_id - previous))
        previous = record_id
    return bytes(output)


def append_postings(output: bytearray, postings: dict[str, list[int]]) -> None:
    output.extend(encode_varint(len(postings)))
    for term in sorted(postings):
        key = term.encode("utf-8")
        encoded = encode_postings(postings[term])
        output.extend(encode_varint(len(key)))
        output.extend(key)
        output.extend(encode_varint(len(postings[term])))
        output.extend(encode_varint(len(encoded)))
        output.extend(encoded)


def write_ngram_index(path: Path, fields: list[tuple[str, str, str]], digest: bytes, width: int) -> None:
    postings: dict[str, list[int]] = defaultdict(list)
    for record_id, values in enumerate(fields):
        grams = set()
        for value in values:
            grams.update(value[index:index + width] for index in range(len(value) - width + 1))
        for gram in grams:
            postings[gram].append(record_id)

    output = bytearray(NGRAM_MAGIC)
    output.append(width)
    output.extend(digest)
    output.extend(encode_varint(len(fields)))
    append_postings(output, postings)
    import gzip
    path.write_bytes(gzip.compress(bytes(output), compresslevel=9, mtime=0))


def write_word_index(path: Path, records: list[dict], digest: bytes) -> None:
    postings: dict[str, list[int]] = defaultdict(list)
    for record_id, record in enumerate(records):
        text = " ".join([str(record.get("File") or "")] + [str(item) for item in (record.get("Folder") or [])])
        for token in tokenize(text):
            postings[token].append(record_id)

    output = bytearray(WORD_INDEX_MAGIC)
    tokenizer = WORD_INDEX_TOKENIZER.encode("utf-8")
    output.extend(encode_varint(len(tokenizer)))
    output.extend(tokenizer)
    output.extend(digest)
    output.extend(encode_varint(len(records)))
    append_postings(output, postings)
    import gzip
    path.write_bytes(gzip.compress(bytes(output), compresslevel=9, mtime=0))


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

    urls = ["/data/initial/global.json"]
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
        urls.append(f"/data/initial/repos/{safe_short}.json")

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
    urls = ["/data/sidebar/global.json"]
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
        urls.append(f"/data/sidebar/repos/{safe_short}.json")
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
