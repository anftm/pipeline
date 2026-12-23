#!/usr/bin/env python3
"""
从只读来源快照读取目录与固定版本，生成 search_data.json。
固定快照模式不会查询或等待源仓库当前 HEAD；只有未提供快照时才检查实时 HEAD 变化。

用法:
  python scripts/fetch_and_parse.py
  可选环境变量: HF_TOKEN（提升 API 频率限制）
  FORCE_SYNC=true 可在来源未变化时强制重新生成
  SEARCH_BASELINE_FILE 指定用于比较的已发布来源版本；不可写回此文件。
  DIRECTORY_REVISIONS_FILE 指定只读快照的精确来源版本映射
  SOURCE_CATALOGS_DIR 指定只读快照生成的本地目录文件目录
"""

import json
import os
import re
import sys
import time
import gzip
from concurrent.futures import ThreadPoolExecutor
from datetime import timezone
from email.utils import parsedate_to_datetime
import urllib.parse
import posixpath
import urllib.error
import urllib.request
from pathlib import Path

try:
    from scripts.search_source_registry import (
        CATALOG_TREE_SOURCES, MZDBL, REVISION, SOURCES, TREE_SOURCES,
        accepts_baseline, snapshot_catalog_name, valid_revisions,
    )
except ModuleNotFoundError as error:
    if error.name != 'scripts':
        raise
    from search_source_registry import (
        CATALOG_TREE_SOURCES, MZDBL, REVISION, SOURCES, TREE_SOURCES,
        accepts_baseline, snapshot_catalog_name, valid_revisions,
    )

# ═══════════════════════════════════════════════════════════
# 配置
# ═══════════════════════════════════════════════════════════

REPOS = list(SOURCES)

STATE_FILE = Path("state/commits.json")
OUTPUT_DIR = Path("output")
OUTPUT_FILE = OUTPUT_DIR / "search_data.json"
FOLDER_TREE_FILE = OUTPUT_DIR / "folder_tree.json"
FOLDER_BROWSER_FILE = OUTPUT_DIR / "folder_browser.json"

API_DATASETS = "https://huggingface.co/api/datasets"
RAW_BASE = "https://huggingface.co/datasets"

RECORD_KEY_MAP = {
    "Repo": "r",
    "File": "f",
    "Extension": "e",
    "Folder": "d",
    "Size": "s",
    "HasTxt": "t",
    "Storage": "p",
}

TREE_KEY_MAP = {
    "name": "n",
    "count": "c",
    "hasDirectFiles": "df",
    "children": "ch",
}

BROWSER_KEY_MAP = {
    "folders": "d",
    "files": "f",
    "name": "n",
    "count": "c",
    "ext": "e",
    "hasTxt": "t",
    "size": "s",
    "storage": "p",
}

SEARCH_DATA_VERSION = 2
TRANSIENT_HTTP_CODES = frozenset({408, 425, 429, 500, 502, 503, 504})
HTTP_RETRY_DELAYS = (1, 2, 4, 8, 16, 32, 64, 120)
HTTP_RETRY_AFTER_CAP_SECONDS = 300


# ═══════════════════════════════════════════════════════════
# 工具函数
# ═══════════════════════════════════════════════════════════

def _make_request(url: str, token: str) -> urllib.request.Request:
    """构造带 User-Agent 和可选 Bearer token 的 HTTP 请求。"""
    req = urllib.request.Request(url)
    req.add_header("User-Agent", "VoiceOfML-Search-Pipeline/1.0")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    return req


def _retry_delay(attempt: int, error: urllib.error.HTTPError | None = None) -> int:
    if error is not None:
        retry_after = error.headers.get("Retry-After") if error.headers else None
        if retry_after:
            try:
                return max(0, min(HTTP_RETRY_AFTER_CAP_SECONDS, int(float(retry_after))))
            except (OverflowError, ValueError):
                try:
                    retry_at = parsedate_to_datetime(retry_after)
                    if retry_at.tzinfo is None:
                        retry_at = retry_at.replace(tzinfo=timezone.utc)
                    return max(0, min(HTTP_RETRY_AFTER_CAP_SECONDS, int(retry_at.timestamp() - time.time())))
                except (OverflowError, TypeError, ValueError):
                    pass
        try:
            body = error.read(8192).decode("utf-8", "replace")
        except Exception:
            body = ""
        match = re.search(r"\bretry\s+after\s+(\d+(?:\.\d+)?)\s+seconds\b", body, re.IGNORECASE)
        if match:
            return max(1, min(HTTP_RETRY_AFTER_CAP_SECONDS, int(float(match.group(1)))))
    return HTTP_RETRY_DELAYS[min(attempt, len(HTTP_RETRY_DELAYS) - 1)]


def _open_with_retries(req: urllib.request.Request, timeout: int):
    """Open an HF request, retrying only errors that may resolve by themselves."""
    for attempt in range(len(HTTP_RETRY_DELAYS) + 1):
        try:
            return urllib.request.urlopen(req, timeout=timeout)
        except urllib.error.HTTPError as error:
            if error.code not in TRANSIENT_HTTP_CODES or attempt >= len(HTTP_RETRY_DELAYS):
                raise
            delay = _retry_delay(attempt, error)
            print(f"  ⚠ HTTP {error.code}，{delay}s 后重试 ({attempt + 1}/{len(HTTP_RETRY_DELAYS)})...")
            time.sleep(delay)
        except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
            if attempt >= len(HTTP_RETRY_DELAYS):
                raise
            delay = _retry_delay(attempt)
            print(f"  ⚠ 网络请求失败 [{error}]，{delay}s 后重试 ({attempt + 1}/{len(HTTP_RETRY_DELAYS)})...")
            time.sleep(delay)


def http_get_json(url: str, token: str = "") -> dict | list:
    """GET JSON, retrying transient HF/API failures before returning empty data."""
    try:
        with _open_with_retries(_make_request(url, token), timeout=30) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception as error:
        print(f"  ⚠ HTTP GET JSON 失败 [{url}]: {error}")
        return {}


def http_get_text(url: str, token: str = "") -> str:
    """GET text, retrying transient HF/API failures before returning empty text."""
    try:
        with _open_with_retries(_make_request(url, token), timeout=30) as resp:
            return resp.read().decode("utf-8")
    except Exception as error:
        print(f"  ⚠ HTTP GET TEXT 失败 [{url}]: {error}")
        return ""


def encode_url_path(raw_path: str) -> str:
    """
    对路径进行 URL 百分号编码 (UTF-8)，保留 '/' 不编码。

    示例:
      •重要资料/《国际歌》.pdf
      → %E2%80%A2%E9%87%8D%E8%A6%81%E8%B5%84%E6%96%99/%E3%80%8A%E5%9B%BD%E9%99%85%E6%AD%8C%E3%80%8B.pdf
    """
    return urllib.parse.quote(raw_path, safe="/")


def build_relative_path(record: dict) -> str:
    storage = record.get("Storage")
    if isinstance(storage, str) and storage:
        return storage
    filename = record.get("File", "")
    extension = record.get("Extension", "")
    full_name = f"{filename}.{extension}" if extension else filename
    folders = record.get("Folder", []) or []
    return posixpath.join(*folders, full_name) if folders else full_name


def encode_record(record: dict) -> dict:
    encoded = {
        RECORD_KEY_MAP["Repo"]: record.get("Repo", ""),
        RECORD_KEY_MAP["File"]: record.get("File", ""),
        RECORD_KEY_MAP["Extension"]: record.get("Extension", ""),
        RECORD_KEY_MAP["Folder"]: record.get("Folder", []) or [],
        RECORD_KEY_MAP["Size"]: record.get("Size", ""),
        RECORD_KEY_MAP["HasTxt"]: record.get("HasTxt", False),
    }
    storage = record.get("Storage")
    if isinstance(storage, str) and storage:
        encoded[RECORD_KEY_MAP["Storage"]] = storage
    return encoded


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


def encode_tree_node(node: dict) -> dict:
    encoded = {
        TREE_KEY_MAP["name"]: node.get("name", ""),
        TREE_KEY_MAP["count"]: node.get("count", 0),
        TREE_KEY_MAP["hasDirectFiles"]: node.get("hasDirectFiles", False),
        TREE_KEY_MAP["children"]: [encode_tree_node(child) for child in node.get("children", [])],
    }
    return encoded


def encode_folder_tree(tree_by_repo: dict) -> dict:
    return {
        repo: [encode_tree_node(node) for node in nodes]
        for repo, nodes in tree_by_repo.items()
    }


def encode_browser_folder_item(item: dict) -> dict:
    return {
        BROWSER_KEY_MAP["name"]: item.get("name", ""),
        BROWSER_KEY_MAP["count"]: item.get("count", 0),
    }


def encode_browser_file_item(item: dict) -> dict:
    encoded = {
        BROWSER_KEY_MAP["name"]: item.get("name", ""),
        BROWSER_KEY_MAP["ext"]: item.get("ext", ""),
        BROWSER_KEY_MAP["hasTxt"]: item.get("hasTxt", False),
        BROWSER_KEY_MAP["size"]: item.get("size", ""),
    }
    storage = item.get("storage")
    if isinstance(storage, str) and storage:
        encoded[BROWSER_KEY_MAP["storage"]] = storage
    return encoded


def encode_folder_browser(browser_by_repo: dict) -> dict:
    encoded = {}
    for repo, repo_browser in browser_by_repo.items():
        encoded[repo] = {}
        for path, entry in repo_browser.items():
            encoded[repo][path] = {
                BROWSER_KEY_MAP["folders"]: [encode_browser_folder_item(item) for item in entry.get("folders", [])],
                BROWSER_KEY_MAP["files"]: [encode_browser_file_item(item) for item in entry.get("files", [])],
            }
    return encoded

def batch_get_sizes(repo: str, revision: str, paths: list[str], token: str, max_bytes: int = 80000) -> dict:
    url = f"https://huggingface.co/api/datasets/{repo}/paths-info/{revision}"
    size_map = {}
    total = len(paths)
    idx = 0
    batch_num = 0

    while idx < total:
        # 动态取一批，控制 payload 不超过 max_bytes
        batch = []
        payload_size = 0
        overhead = 30  # {"paths":[]} 的固定开销

        while idx < total and payload_size + overhead + len(paths[idx].encode('utf-8')) + 5 < max_bytes:
            batch.append(paths[idx])
            payload_size += len(paths[idx].encode('utf-8')) + 3  # 每条加引号和逗号
            idx += 1

        if not batch:
            # 单条路径就超长（罕见），强制单独发送
            batch = [paths[idx]]
            idx += 1

        batch_num += 1
        payload = json.dumps({"paths": batch}).encode("utf-8")

        req = urllib.request.Request(url, data=payload, method="POST")
        req.add_header("User-Agent", "VoiceOfML-Search-Pipeline/1.0")
        req.add_header("Content-Type", "application/json")
        if token:
            req.add_header("Authorization", f"Bearer {token}")

        try:
            with _open_with_retries(req, timeout=60) as resp:
                results = json.loads(resp.read().decode("utf-8"))
                for item in results:
                    p = item.get("path", "")
                    s = item.get("size", 0)
                    if p and s:
                        size_map[p] = s
        except Exception as e:
            print(f"  ⚠ paths-info 失败 (batch {batch_num}, {len(batch)}条): {e}")
            # A single malformed/unsupported path can make the whole request
            # return 400. Split the batch so valid siblings still get sizes.
            if len(batch) > 1:
                midpoint = len(batch) // 2
                size_map.update(batch_get_sizes(repo, revision, batch[:midpoint], token,
                                                max_bytes=max(1000, max_bytes // 2)))
                size_map.update(batch_get_sizes(repo, revision, batch[midpoint:], token,
                                                max_bytes=max(1000, max_bytes // 2)))

        if idx < total:
            time.sleep(0.3)

    return size_map

def http_get_json_page(url: str, token: str = "") -> tuple[object, str]:
    """GET one Hub tree page and its ``rel=next`` link."""
    try:
        with _open_with_retries(_make_request(url, token), timeout=60) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            link = resp.headers.get("Link", "") or ""
    except Exception as error:
        print(f"  ⚠ HTTP GET JSON 失败 [{url}]: {error}")
        return {}, ""
    match = re.search(r'<([^>]+)>;\s*rel="next"', link)
    return data, match.group(1) if match else ""


MZDBL_LAYOUT_DIRS = ("故事", "毛泽东著作/文献", "毛泽东著作/汇编")


def _mzdbl_page_allowed(base_url: str, url: str, seen_pages: set[str]) -> bool:
    page_root, _, query = url.partition("?")
    query = urllib.parse.parse_qs(query)
    page_url, base = urllib.parse.urlsplit(page_root), urllib.parse.urlsplit(base_url)
    same_pinned_path = (page_url.scheme == base.scheme and page_url.netloc == base.netloc
                        and urllib.parse.unquote(page_url.path) == urllib.parse.unquote(base.path))
    if (not same_pinned_path or url in seen_pages
            or query.get("recursive", ["false"]) != ["false"]):
        return False
    return True


def _mzdbl_listing(base_url: str, token: str, seen_pages: set[str]) -> list[dict] | None:
    """Read one pinned non-recursive tree directory, following its pagination."""
    url = f"{base_url}?recursive=false&limit=1000"
    items = []
    while url:
        if not _mzdbl_page_allowed(base_url, url, seen_pages):
            return None
        seen_pages.add(url)
        data, next_url = http_get_json_page(url, token)
        if not isinstance(data, list):
            return None
        for item in data:
            if (not isinstance(item, dict) or not isinstance(item.get("path"), str)
                    or item.get("type") not in ("file", "directory")):
                return None
            items.append(item)
        url = urllib.parse.urljoin(url, next_url) if next_url else ""
    return items


def _mzdbl_item_relative(item: dict, directory: str, prefix: str):
    path = item["path"]
    if directory:
        if not path.startswith(prefix):
            return None, False
        relative = path[len(prefix):]
        if not relative or "/" in relative:
            return None, False
        if item.get("type") != "file":
            # Existing PDF/CHM subdirectories remain beside the mapped Markdown.
            return None, True
        return relative, True
    if item.get("type") != "file":
        return None, True
    if "/" in path:
        return None, True
    return path, True


def _mzdbl_markdown_stem(relative: str, metadata: set[str]):
    stem, dot, extension = relative.rpartition(".")
    folded_stem = stem.casefold()
    if (not dot or not stem or extension.lower() not in {"md", "markdown"}
            or folded_stem in metadata or folded_stem.startswith("readme.")):
        return None
    return stem, extension


def _mzdbl_records_from_items(items: list[dict], directory: str,
                             seen_paths: set[str]) -> list[dict] | None:
    records = []
    metadata = {"readme", "license", "notice", "changelog", "contributing", "code_of_conduct", "security"}
    prefix = f"{directory}/" if directory else ""
    for item in items:
        path = item["path"]
        relative, valid = _mzdbl_item_relative(item, directory, prefix)
        if not valid:
            return None
        if relative is None or relative.startswith("."):
            continue
        markdown = _mzdbl_markdown_stem(relative, metadata)
        if markdown is None:
            continue
        stem, extension = markdown
        size = item.get("size")
        if path in seen_paths or type(size) is not int or size < 0:
            return None
        seen_paths.add(path)
        # Exact suffix casing is needed to reconstruct the HF download path.
        records.append({"Repo": MZDBL, "File": stem, "Extension": extension,
                        "Folder": directory.split("/") if directory else [],
                        "Size": size, "HasTxt": False})
    return records


def mzdbl_records(revision: str, token: str) -> list[dict] | None:
    """Read pinned Markdown metadata from either flat root or nested categories."""
    if not isinstance(revision, str) or not REVISION.fullmatch(revision):
        return None
    root = f"{API_DATASETS}/{MZDBL}/tree/{revision}"
    seen_pages, seen_paths = set(), set()
    root_items = _mzdbl_listing(root, token, seen_pages)
    if root_items is None:
        return None
    root_records = _mzdbl_records_from_items(root_items, "", seen_paths)
    if root_records is None:
        return None
    if root_records:
        return root_records
    records = []
    for directory in MZDBL_LAYOUT_DIRS:
        base_url = f"{root}/{urllib.parse.quote(directory, safe='/')}"
        items = _mzdbl_listing(base_url, token, seen_pages)
        if items is None:
            return None
        rows = _mzdbl_records_from_items(items, directory, seen_paths)
        if rows is None:
            return None
        records.extend(rows)
    return records


def _tree_record(repo,item):
    if item.get("type")!="file":
        return None
    path=str(item.get("path") or "")
    name=path.rsplit("/",1)[-1]
    if not path or name in {"README.md","直接目录.txt","树形目录.txt","mul.py"}:
        return None
    folders,_,filename=path.rpartition("/")
    stem,dot,extension=filename.rpartition(".")
    if dot and extension.lower() in {"gitattributes"}:
        return None
    return {"Repo":repo,"File":stem if dot else filename,
            "Extension":extension.lower() if dot else "",
            "Folder":folders.split("/") if folders else [],
            "Size":item.get("size") or "","HasTxt":False}


def tree_records(repo: str, revision: str, token: str) -> list[dict]:
    """Rebuild catalogue records from the Hub file tree.

    A source commit can delete the generated ``直接目录.txt`` (its LFS copies
    are occasionally pruned); the search build must still describe the
    repository instead of failing the whole daily sync.
    """
    records, url, skipped = [], f"{API_DATASETS}/{repo}/tree/{revision}?recursive=true&limit=1000", set()
    while url:
        data, url = http_get_json_page(url, token)
        if not isinstance(data, list):
            return []
        for item in data:
            record=_tree_record(repo,item)
            if record is not None:
                records.append(record)
    return records


TREE_METADATA_NAMES = frozenset({"README.md", ".gitattributes", "直接目录.txt", "树形目录.txt", "mul.py", "names.txt"})


def _pinned_tree_page_allowed(base_url: str, url: str, seen_pages: set[str], recursive: str) -> bool:
    page_root, _, query = url.partition("?")
    parsed_query = urllib.parse.parse_qs(query)
    page_url, base = urllib.parse.urlsplit(page_root), urllib.parse.urlsplit(base_url)
    same_pinned_path = (page_url.scheme == base.scheme and page_url.netloc == base.netloc
                        and urllib.parse.unquote(page_url.path) == urllib.parse.unquote(base.path))
    return (same_pinned_path and url not in seen_pages
            and parsed_query.get("recursive", ["false"]) == [recursive])


def _source_tree_listing(repo: str, revision: str, token: str) -> list[dict] | None:
    base = f"{API_DATASETS}/{repo}/tree/{revision}"
    url = f"{base}?recursive=true&limit=1000"
    seen_pages: set[str] = set()
    items: list[dict] = []
    while url:
        if not _pinned_tree_page_allowed(base, url, seen_pages, "true"):
            return None
        seen_pages.add(url)
        data, next_url = http_get_json_page(url, token)
        if not isinstance(data, list):
            return None
        for item in data:
            path = item.get("path") if isinstance(item, dict) else None
            if (not isinstance(path, str) or not path or path.startswith("/") or "\\" in path
                    or item.get("type") not in ("file", "directory")
                    or any(part in {"", ".", ".."} for part in path.split("/"))):
                return None
            items.append(item)
        url = urllib.parse.urljoin(url, next_url) if next_url else ""
    return items


def _tree_file_text(url: str, token: str) -> str:
    req = _make_request(url, token)
    with _open_with_retries(req, timeout=60) as response:
        raw = response.read()
    if raw.startswith(b"version https://git-lfs.github.com/spec"):
        raise ValueError("names.txt was not served as file contents")
    return raw.decode("utf-8-sig")


def _fetch_names_file(repo: str, revision: str, path: str, token: str) -> list[str]:
    url = f"{RAW_BASE}/{repo}/resolve/{revision}/{urllib.parse.quote(path, safe='/')}"
    text = _tree_file_text(url, token)
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    return lines


def _display_folder_name(name: str) -> str:
    cleaned = "".join(" " if ord(char) < 32 or ord(char) == 127 else char for char in name).strip()
    cleaned = cleaned.replace("/", "／").replace("\\", "＼")
    return cleaned if cleaned and cleaned not in {".", ".."} else "_"


def _split_tree_filename(filename: str) -> tuple[str, str]:
    stem, dot, extension = filename.rpartition(".")
    if dot and stem:
        return stem, extension.lower()
    return filename, ""


def tree_source_records(repo: str, revision: str, token: str) -> list[dict] | None:
    """Build records from a pinned Hub tree, applying generic names.txt displays."""
    if not isinstance(revision, str) or not REVISION.fullmatch(revision):
        return None
    items = _source_tree_listing(repo, revision, token)
    if items is None:
        return None
    children_by_dir: dict[str, list[tuple[str, dict]]] = {}
    directory_paths: set[str] = {""}
    names_paths: dict[str, str] = {}
    for item in items:
        path = item["path"]
        parent, _, name = path.rpartition("/")
        if item["type"] == "directory":
            directory_paths.add(path)
        if path.startswith(".") or any(part.startswith(".") for part in path.split("/")):
            continue
        if item["type"] == "file" and name == "names.txt":
            names_paths[parent] = path
            continue
        children_by_dir.setdefault(parent, []).append((name, item))
    names_by_dir: dict[str, list[str]] = {}
    if names_paths:
        with ThreadPoolExecutor(max_workers=min(8, len(names_paths))) as pool:
            futures = {pool.submit(_fetch_names_file, repo, revision, path, token): directory
                       for directory, path in names_paths.items()}
            for future, directory in futures.items():
                try:
                    names_by_dir[directory] = future.result()
                except Exception as error:
                    print(f"   ❌ names.txt 读取失败 [{names_paths[directory]}]: {error}")
                    return None
    mapped_names: dict[tuple[str, str], str] = {}
    for directory, lines in names_by_dir.items():
        claimed: set[int] = set()
        for child_name, item in children_by_dir.get(directory, []):
            if child_name in TREE_METADATA_NAMES:
                continue
            if item["type"] == "directory":
                raw_stem = child_name
            else:
                raw_stem, _ = _split_tree_filename(child_name)
            if not raw_stem.isdigit():
                continue
            index = int(raw_stem)
            if index < 0 or index >= len(lines) or index in claimed:
                return None
            claimed.add(index)
            mapped_names[(directory, child_name)] = lines[index]
    display_dirs: dict[str, list[str]] = {"": []}
    for path in sorted(directory_paths, key=lambda value: (value.count("/") if value else -1, value)):
        if not path:
            continue
        parent, _, name = path.rpartition("/")
        parent_display = display_dirs.get(parent)
        if parent_display is None:
            return None
        mapped = mapped_names.get((parent, name))
        display_dirs[path] = parent_display + [_display_folder_name(mapped if mapped is not None else name)]
    records: list[dict] = []
    for parent, children in children_by_dir.items():
        if parent and parent not in display_dirs:
            return None
        parent_display = display_dirs.get(parent, [])
        for name, item in children:
            if item["type"] != "file" or name in TREE_METADATA_NAMES or name.startswith("."):
                continue
            raw_stem, extension = _split_tree_filename(name)
            display_stem = _display_folder_name(mapped_names.get((parent, name), raw_stem))
            display_filename = f"{display_stem}.{extension}" if extension else display_stem
            display_path = "/".join([*parent_display, display_filename]) if parent_display else display_filename
            storage_path = item["path"]
            record = {
                "Repo": repo, "File": display_stem, "Extension": extension,
                "Folder": list(parent_display), "Size": item.get("size") or "", "HasTxt": False,
            }
            if display_path != storage_path:
                record["Storage"] = storage_path
            records.append(record)
    if not records:
        return None
    records.sort(key=lambda record: (record["Folder"], record["File"], record["Extension"], record.get("Storage", "")))
    return records


def _directory_line_path(line):
    line=line.strip()
    if not line or line.startswith("#"):
        return None
    if line.startswith("version https://git-lfs") or line.startswith("oid sha256:") or line.startswith("size "):
        return None
    if line.startswith("./"):
        return line[2:] or None
    if line.startswith("/"):
        return line[1:] or None
    return line


def _split_directory_filename(filename_part):
    if "." in filename_part and not filename_part.startswith("."):
        last_dot=filename_part.rfind(".")
        return filename_part[:last_dot],filename_part[last_dot+1:]
    if filename_part.startswith(".") and filename_part.count(".")>=2:
        last_dot=filename_part.rfind(".")
        return filename_part[:last_dot],filename_part[last_dot+1:]
    return filename_part,""


def parse_one_line(line: str, repo: str, size_map: dict) -> dict | None:
    """
    解析 txt 中的一行路径，返回一条 JSON 记录。不合法则返回 None。

    输入示例:
      ./•重要资料/《国际歌》在中国——国际歌的译本、底本与传播.pdf

    返回:
      {
        "Repo": "VoiceOfML/MLMRL-Hub",
        "File": "《国际歌》在中国——国际歌的译本、底本与传播",
        "Extension": "pdf",
        "Link": "https://huggingface.co/datasets/VoiceOfML/MLMRL-Hub/resolve/main/%E2%80%A2...",
        "Path": "https://huggingface.co/datasets/VoiceOfML/MLMRL-Hub/blob/main/%E2%80%A2...",
        "Folder": ["•重要资料"],
        "Size": 12345,
        "HasTxt": false
      }
    """
    rel_path=_directory_line_path(line)
    if not rel_path:
        return None

    # 拆分文件夹部分和文件名部分
    parts = rel_path.split("/")
    filename_part = parts[-1] if parts else ""
    folder_parts = parts[:-1] if len(parts) > 1 else []

    # 提取文件名和扩展名
    file_name,extension=_split_directory_filename(filename_part)

    # 文件大小（可能为空字符串）
    size = size_map.get(rel_path, "")

    return {
        "Repo": repo,
        "File": file_name,
        "Extension": extension,
        "Folder": folder_parts,
        "Size": size,
        "HasTxt": False,
    }


def get_repo_sha(repo: str, token: str) -> str:
    """
    通过 HF API 获取仓库最新 commit SHA。

    HF API 被限流时，解析默认分支目录文件的响应头。该响应由同一
    revision 提供，仍然能保证后续目录下载使用已确认的 commit。
    MZDBL 仅通过仓库元数据确认版本。返回空字符串表示获取失败。
    """
    url = f"{API_DATASETS}/{repo}"
    tree_source = repo in TREE_SOURCES
    if tree_source:
        url += "?expand=sha"
    data = http_get_json(url, token)
    sha = data.get("sha", "") if isinstance(data, dict) else ""
    if tree_source:
        return sha if isinstance(sha, str) and REVISION.fullmatch(sha) else ""
    if sha:
        return sha

    fallback_url = (
        f"{RAW_BASE}/{repo}/resolve/main/"
        f"{urllib.parse.quote('直接目录.txt')}"
    )
    request = _make_request(fallback_url, token)
    request.method = "HEAD"
    try:
        with _open_with_retries(request, timeout=30) as response:
            sha = response.headers.get("X-Repo-Commit", "")
            if sha:
                print(f"  ↪ API 限流，使用目录响应头确认版本: {sha[:8]}")
                return sha
    except Exception as error:
        print(f"  ⚠ 目录响应头也无法确认版本 [{error}]")
    return ""


def build_folder_tree(records: list[dict]) -> dict:
    tree_by_repo = {}
    browser_by_repo = {}

    for rec in records:
        repo = rec.get("Repo", "")
        folders = rec.get("Folder", []) or []
        dir_path = "/".join(folders)

        if repo not in tree_by_repo:
            short = repo.split("/")[-1] if repo else ""
            tree_by_repo[repo] = [{
                "name": short,
                "path": "",
                "count": 0,
                "hasDirectFiles": False,
                "hasChildren": False,
                "showSelfToggle": False,
                "children": [],
            }]
            browser_by_repo[repo] = {}

        root = tree_by_repo[repo][0]
        root["count"] += 1

        if dir_path not in browser_by_repo[repo]:
            browser_by_repo[repo][dir_path] = {"folders": [], "files": [], "current_path": dir_path}

        browser_file = {
            "name": rec.get("File", ""),
            "ext": rec.get("Extension", ""),
            "hasTxt": rec.get("HasTxt", False),
            "size": rec.get("Size", ""),
        }
        if rec.get("Storage"):
            browser_file["storage"] = rec["Storage"]
        browser_by_repo[repo][dir_path]["files"].append(browser_file)

        node = root
        parent_path = ""
        for depth, part in enumerate(folders, start=1):
            path = "/".join(folders[:depth])
            child = next((c for c in node["children"] if c["path"] == path), None)
            if child is None:
                child = {
                    "name": part,
                    "path": path,
                    "count": 0,
                    "hasDirectFiles": False,
                    "hasChildren": False,
                    "showSelfToggle": False,
                    "children": [],
                }
                node["children"].append(child)
                parent_entry = browser_by_repo[repo].setdefault(parent_path, {"folders": [], "files": [], "current_path": parent_path})
                parent_entry["folders"].append({"name": part, "path": path, "count": 0})
            child["count"] += 1
            node = child
            parent_path = path

        if folders:
            node["hasDirectFiles"] = True
        else:
            root["hasDirectFiles"] = True

    for repo, roots in tree_by_repo.items():
        def finalize(node: dict) -> None:
            node["children"].sort(key=lambda x: x["name"])
            node["hasChildren"] = len(node["children"]) > 0
            node["showSelfToggle"] = bool(node["hasDirectFiles"] and node["hasChildren"] and node["path"] != "")
            browser_entry = browser_by_repo[repo].setdefault(node["path"], {"folders": [], "files": [], "current_path": node["path"]})
            browser_entry["folders"].sort(key=lambda x: x["name"])
            browser_entry["files"].sort(key=lambda x: x["name"])
            for folder_item in browser_entry["folders"]:
                child_node = next((c for c in node["children"] if c["path"] == folder_item["path"]), None)
                if child_node:
                    folder_item["count"] = child_node["count"]
            for child in node["children"]:
                finalize(child)

        finalize(roots[0])

    return {"tree": tree_by_repo, "browser": browser_by_repo}


def write_json_gz(path: Path, data) -> None:
    json_text = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    path.write_text(json_text, encoding="utf-8")
    path.with_suffix(path.suffix + ".gz").write_bytes(gzip.compress(json_text.encode("utf-8"), compresslevel=9, mtime=0))


def write_action_output(name: str, value: str) -> None:
    output_path = os.environ.get("GITHUB_OUTPUT", "")
    if output_path:
        with open(output_path, "a", encoding="utf-8") as output:
            output.write(f"{name}={value}\n")

def _load_verified_revisions(path):
    if not path:
        return None
    revisions=json.loads(Path(path).read_text(encoding="utf-8"))
    if not valid_revisions(revisions, REPOS):
        raise ValueError("invalid directory revision snapshot")
    return revisions


def _load_old_state(baseline):
    old_state={}
    if baseline:
        try:
            baseline_path=Path(baseline)
            if baseline_path.resolve()==STATE_FILE.resolve():
                raise ValueError("published baseline cannot be the writable output state")
            old_state=json.loads(baseline_path.read_text(encoding="utf-8"))
            if not accepts_baseline(old_state, REPOS):
                raise ValueError("invalid published source revision map")
        except (OSError,ValueError,UnicodeError) as error:
            print(f"❌ 无法读取已发布来源版本: {error}")
            write_action_output("data_changed","false")
            return None,1
        print(f"📖 已读取已发布状态: {len(old_state)} 个仓库")
    elif STATE_FILE.exists():
        try:
            old_state=json.loads(STATE_FILE.read_text(encoding="utf-8"))
            print(f"📖 已读取上次状态: {len(old_state)} 个仓库")
        except json.JSONDecodeError:
            print("⚠ 状态文件损坏，将全量重新生成")
    else:
        print("📖 无历史状态文件，将全量生成")
    return old_state,0


def _published_generation(generation):
    """Read the exact corpus and revisions of one immutable published generation."""
    if not isinstance(generation, str) or not re.fullmatch(r'[0-9a-f]{64}', generation):
        raise ValueError('invalid published search generation')
    try:
        from scripts import reader_format_backlog as backlog
    except ModuleNotFoundError as error:
        if error.name != 'scripts':
            raise
        import reader_format_backlog as backlog
    _manifest_raw, corpus, revisions = backlog.capture_generation(
        backlog.HubBucketStore(), generation)
    if not valid_revisions(revisions, REPOS):
        raise ValueError('published search generation source revisions are invalid')
    return corpus, dict(revisions)


def _decode_generation_records(corpus):
    if isinstance(corpus, list):
        return corpus
    if not isinstance(corpus, dict):
        raise ValueError('invalid published search corpus')
    repos, folders = corpus.get('rp', []), corpus.get('fd', [])
    records = []
    for item in corpus.get('rc', []):
        if not isinstance(item, list) or len(item) < 6:
            raise ValueError('invalid published search corpus record')
        repo = repos[item[0]] if isinstance(item[0], int) and 0 <= item[0] < len(repos) else ''
        folder = folders[item[3]] if isinstance(item[3], int) and 0 <= item[3] < len(folders) else []
        record = {'Repo': repo, 'File': item[1], 'Extension': item[2],
                  'Folder': folder, 'Size': item[4], 'HasTxt': bool(item[5])}
        if len(item) > 6 and isinstance(item[6], str) and item[6]:
            record['Storage'] = item[6]
        records.append(record)
    return records


def _write_generation_outputs(corpus, revisions):
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    json_text = json.dumps(corpus, ensure_ascii=False, separators=(',', ':'))
    OUTPUT_FILE.write_text(json_text, encoding='utf-8')
    OUTPUT_FILE.with_suffix('.json.gz').write_bytes(
        gzip.compress(json_text.encode('utf-8'), compresslevel=9, mtime=0))
    folder_meta = build_folder_tree(_decode_generation_records(corpus))
    write_json_gz(FOLDER_TREE_FILE, encode_folder_tree(folder_meta['tree']))
    write_json_gz(FOLDER_BROWSER_FILE, encode_folder_browser(folder_meta['browser']))
    _write_unchanged_state(revisions)
    print(f'💾 已写入 {OUTPUT_FILE} ({len(json_text.encode("utf-8")) / 1024 / 1024:.1f} MB)')
    print('💾 使用已发布 Search generation 的精确语料，未重新下载来源目录')


def _check_repository_states(old_state,token):
    new_state={};changed_repos=[];failed_repos=[]
    for repo in REPOS:
        print(f"\n🔍 检查仓库: {repo}")
        old_sha=old_state.get(repo,"")
        sha=get_repo_sha(repo,token)
        new_state[repo]=sha or old_sha
        if not sha:
            print("  ⚠ 无法获取 SHA")
            failed_repos.append(repo)
            continue
        if sha!=old_sha or not old_sha:
            print(f"  🔄 有变更: {old_sha[:8] if old_sha else '(新)'} → {sha[:8]}")
            changed_repos.append(repo)
        else:
            print(f"  ✅ 无变更: {sha[:8]}")
    return new_state,changed_repos,failed_repos


def _parse_catalog_records(repo,txt_content):
    repo_records=[];all_paths=[]
    for line in txt_content.split("\n"):
        rec=parse_one_line(line,repo,{})
        if rec:
            repo_records.append(rec)
            all_paths.append(build_relative_path(rec))
    return repo_records,all_paths


def _fill_catalog_sizes(repo,revision,token,repo_records,all_paths,skip_sizes):
    print(f"   ✅ 解析到 {len(repo_records)} 条记录")
    if skip_sizes:
        print(f"   ⏭ 跳过文件大小查询 ({len(all_paths)} 个文件)")
        size_map={}
    else:
        print(f"   📏 批量获取文件大小 ({len(all_paths)} 个文件)...")
        size_map=batch_get_sizes(repo,revision,all_paths,token)
    filled=0
    for i,rec in enumerate(repo_records):
        sz=size_map.get(all_paths[i],"")
        if sz:
            rec["Size"]=sz
            filled+=1
    print(f"   ✅ 补全了 {filled} 个文件的大小")
    return repo_records


def _process_repo_catalog(repo,revision,token,verified_revisions,skip_sizes,articles,catalog_dir=None):
    print(f"\n📥 处理仓库: {repo}")
    if repo in CATALOG_TREE_SOURCES:
        records = tree_source_records(repo, revision, token)
        if records is None:
            print("   ❌ 固定版本的文件树或 names.txt 无法完整读取，停止同步")
            return [], True
        print(f"   ✅ 文件树重建 {len(records)} 条记录")
        return records, False
    if catalog_dir is not None and repo not in TREE_SOURCES:
        catalog_path=catalog_dir/snapshot_catalog_name(repo)
        print(f"   📄 读取快照目录: {catalog_path}")
        try:
            txt_content=catalog_path.read_text(encoding="utf-8")
        except OSError as error:
            print(f"   ❌ 无法读取快照目录: {error}")
            return [],True
    else:
        txt_url=f"{RAW_BASE}/{repo}/resolve/{revision}/{urllib.parse.quote('直接目录.txt')}"
        print(f"   📄 下载: {txt_url}")
        txt_content=http_get_text(txt_url,token)
    if not txt_content:
        if repo == MZDBL or verified_revisions is not None:
            print("   ❌ 固定版本的目录无法读取，停止同步")
            return [],True
        print("   ⚠ 目录文件缺失，改用仓库文件树重建")
        rebuilt=tree_records(repo,revision,token)
        if not rebuilt:
            print("   ❌ 无法下载且文件树为空，停止生成")
            return [],True
        print(f"   ✅ 文件树重建 {len(rebuilt)} 条记录")
        time.sleep(0.5)
        return rebuilt,False
    records,all_paths=_parse_catalog_records(repo,txt_content)
    if repo == MZDBL and not records:
        print("   ❌ MZDBL base catalogue has no readable records")
        return [],True
    records=_fill_catalog_sizes(repo,revision,token,records,all_paths,skip_sizes)
    if repo == MZDBL:
        # Keep the existing catalogue intact; the pinned tree only supplies missing articles.
        listed=set(all_paths)
        records.extend(article for article in articles if build_relative_path(article) not in listed)
    time.sleep(0.5)
    return records,False


def _collect_repo_records(new_state,verified_revisions,skip_sizes,token,articles,catalog_dir=None):
    all_records=[];failed_catalogs=[]
    for repo in REPOS:
        records,failed=_process_repo_catalog(repo,new_state[repo],token,verified_revisions,skip_sizes,articles,catalog_dir)
        if failed:
            failed_catalogs.append(repo)
        else:
            all_records.extend(records)
    return all_records,failed_catalogs


def _write_unchanged_state(new_state):
    STATE_FILE.parent.mkdir(parents=True,exist_ok=True)
    STATE_FILE.write_text(json.dumps(new_state,ensure_ascii=False,separators=(",",":")),encoding="utf-8")


def _write_search_outputs(new_state,all_records):
    OUTPUT_DIR.mkdir(parents=True,exist_ok=True)
    json_text=json.dumps(encode_search_payload(all_records),ensure_ascii=False,separators=(",",":"))
    OUTPUT_FILE.write_text(json_text,encoding="utf-8")
    OUTPUT_FILE.with_suffix(".json.gz").write_bytes(
        gzip.compress(json_text.encode("utf-8"),compresslevel=9,mtime=0))
    folder_meta=build_folder_tree(all_records)
    write_json_gz(FOLDER_TREE_FILE,encode_folder_tree(folder_meta["tree"]))
    write_json_gz(FOLDER_BROWSER_FILE,encode_folder_browser(folder_meta["browser"]))
    file_size_mb=len(json_text.encode("utf-8"))/1024/1024
    print(f"💾 已写入 {OUTPUT_FILE} ({file_size_mb:.1f} MB)")
    print(f"💾 已写入 {FOLDER_TREE_FILE} / {FOLDER_TREE_FILE.name}.gz")
    print(f"💾 已写入 {FOLDER_BROWSER_FILE} / {FOLDER_BROWSER_FILE.name}.gz")
    STATE_FILE.parent.mkdir(parents=True,exist_ok=True)
    STATE_FILE.write_text(json.dumps(new_state,ensure_ascii=False,separators=(",",":")),encoding="utf-8")
    print(f"💾 已更新 {STATE_FILE}")


# ═══════════════════════════════════════════════════════════
# 主流程
# ═══════════════════════════════════════════════════════════

def main():
    token = os.environ.get("HF_TOKEN", "")
    force_sync = os.environ.get("FORCE_SYNC", "false").lower() == "true"
    skip_sizes = os.environ.get("SKIP_SIZES", "false").lower() == "true"
    verified_file=os.environ.get("DIRECTORY_REVISIONS_FILE","")
    pinned_generation=os.environ.get("SEARCH_GENERATION","").strip()
    catalogs_value=os.environ.get("SOURCE_CATALOGS_DIR","").strip()
    catalog_dir=Path(catalogs_value) if catalogs_value else None
    generation_corpus=None
    try:
        verified_revisions=_load_verified_revisions(verified_file)
        if pinned_generation:
            generation_corpus,pinned_revisions=_published_generation(pinned_generation)
            if verified_revisions is not None and verified_revisions != pinned_revisions:
                raise ValueError("published generation differs from verified directory revisions")
            if catalog_dir is not None:
                raise ValueError("published generation cannot be combined with source catalogue snapshots")
            verified_revisions=pinned_revisions
        if catalog_dir is not None:
            if verified_revisions is None:
                raise ValueError("source catalogue snapshots require verified revisions")
            if not catalog_dir.is_dir():
                raise ValueError("source catalogue snapshot directory is unavailable")
            missing=[repo for repo in REPOS if repo not in TREE_SOURCES
                     and not (catalog_dir/snapshot_catalog_name(repo)).is_file()]
            if missing:
                raise ValueError("source catalogue snapshot is incomplete: " + ", ".join(missing))
    except (OSError,ValueError,UnicodeError) as error:
        print(f"❌ 无法读取已验证的目录版本: {error}")
        write_action_output("data_changed","false")
        return 1

    if generation_corpus is not None:
        write_action_output("data_changed","true")
        _write_generation_outputs(generation_corpus, verified_revisions)
        print("\n✅ fetch_and_parse 完成（已发布 generation 语料）！")
        return 0

    print("=" * 60)
    print("📂 VoiceOfML Search Pipeline — fetch_and_parse")
    print("=" * 60)

    # ── 1. 读取已发布来源版本；输出状态仍写到独立的 STATE_FILE ──
    baseline=os.environ.get("SEARCH_BASELINE_FILE","")
    old_state,state_error=_load_old_state(baseline)
    if state_error:
        return state_error

    # ── 2. 固定快照与源仓库 HEAD 解耦；只有未提供快照时才查询实时 HEAD ──────────
    if verified_revisions is not None:
        new_state=dict(verified_revisions)
        changed_repos=[repo for repo in REPOS if new_state[repo]!=old_state.get(repo)]
        failed_repos=[]
    else:
        new_state,changed_repos,failed_repos=_check_repository_states(old_state,token)

    # ── 3. 判断是否需要重新生成 ─────────────────────────
    if failed_repos:
        write_action_output("data_changed", "false")
        print("\n❌ 无法确认全部来源版本，停止同步: " + ", ".join(failed_repos))
        return 1

    if not changed_repos and not force_sync:
        write_action_output("data_changed", "false")
        print("\n✅ 所有仓库无变更，跳过生成。")
        _write_unchanged_state(new_state)
        return 0

    articles = []
    if MZDBL in new_state:
        articles = mzdbl_records(new_state[MZDBL], token)
        if articles is None:
            print(f"❌ {MZDBL} pinned tree is unreadable or incomplete")
            write_action_output("data_changed", "false")
            return 1

    write_action_output("data_changed", "true")
    if force_sync and not changed_repos:
        print("\n🔄 已要求强制同步，重新生成当前数据...")
    else:
        print(f"\n🔄 {len(changed_repos)} 个仓库有变更，开始重新生成...")

    # ── 4. 读取固定版本的来源目录 ─────────────────────────
    all_records,failed_catalogs=_collect_repo_records(
        new_state,verified_revisions,skip_sizes,token,articles,catalog_dir)
    if failed_catalogs:
        print("\n❌ 无法生成完整搜索数据: "+", ".join(failed_catalogs))
        return 1
    # ── 5. 写入 output/*.json(+gz) ─────────────────────
    _write_search_outputs(new_state,all_records)

    print("\n✅ fetch_and_parse 完成！")
    return 0


if __name__ == "__main__":
    sys.exit(main())
