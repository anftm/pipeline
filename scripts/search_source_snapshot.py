#!/usr/bin/env python3
"""Capture read-only immutable source revisions and directory catalogues."""
from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

try:
    from scripts import update_dirs
    from scripts.search_source_registry import (
        REVISION, SOURCES, TREE_SOURCES, snapshot_catalog_name,
    )
except ModuleNotFoundError as error:
    if error.name != 'scripts':
        raise
    import update_dirs
    from search_source_registry import (
        REVISION, SOURCES, TREE_SOURCES, snapshot_catalog_name,
    )

CLONE_ATTEMPTS = 3


def _clone_read_only(clone_url: str, repo_dir: Path) -> bool:
    for attempt in range(CLONE_ATTEMPTS):
        shutil.rmtree(repo_dir, ignore_errors=True)
        result = update_dirs.run_cmd(
            ["git", "clone", "--depth", "1", clone_url, str(repo_dir)])
        if result.returncode == 0:
            return True
        print(f"  clone 失败 ({attempt + 1}/{CLONE_ATTEMPTS}): "
              f"{result.stderr.strip()[:300]}")
        if attempt + 1 < CLONE_ATTEMPTS:
            time.sleep(2)
    return False


def capture_repo(repo: str, catalog_dir: Path, clone_url: str | None = None) -> str | None:
    """Capture one source at its cloned commit without committing or pushing."""
    clone_url = clone_url or f"https://huggingface.co/datasets/{repo}"
    print(f"\n=== [{repo.split('/')[-1]}] ===")
    if repo in TREE_SOURCES:
        # Pinned tree sources have no catalogue writer; only their exact head
        # belongs in the snapshot map, and fetch reads their pinned records at it.
        result = update_dirs.run_cmd(["git", "ls-remote", clone_url, "HEAD"])
        if result.returncode != 0:
            print(f"  ls-remote 失败: {result.stderr.strip()[:300]}")
            return None
        return update_dirs._read_only_revision(result)

    with tempfile.TemporaryDirectory() as tmpdir:
        repo_dir = Path(tmpdir) / "repo"
        if not _clone_read_only(clone_url, repo_dir):
            return None
        revision = update_dirs.run_cmd(["git", "rev-parse", "HEAD"], cwd=repo_dir)
        sha = revision.stdout.strip() if revision.returncode == 0 else ""
        if not REVISION.fullmatch(sha):
            print("  无法确认克隆版本")
            return None
        if update_dirs._generate_directory_files(str(repo_dir)) is None:
            return None
        try:
            catalog = (repo_dir / "直接目录.txt").read_text(encoding="utf-8")
        except OSError as error:
            print(f"  无法读取生成的目录: {error}")
            return None
        catalog_dir.mkdir(parents=True, exist_ok=True)
        (catalog_dir / snapshot_catalog_name(repo)).write_text(catalog, encoding="utf-8")
        print(f"  已捕获只读来源版本: {sha}")
        return sha


def main() -> int:
    output = os.environ.get("DIRECTORY_REVISIONS_FILE", "")
    catalogs_value = os.environ.get("SOURCE_CATALOGS_DIR", "").strip()
    catalogs = Path(catalogs_value) if catalogs_value else None
    # Never leave a previous successful snapshot usable after a failure.
    if output and os.path.exists(output):
        os.remove(output)
    if catalogs is not None:
        if catalogs.exists():
            for path in catalogs.glob("*.txt"):
                if path.is_file():
                    path.unlink()
        else:
            catalogs.mkdir(parents=True, exist_ok=True)
    token = os.environ.get("HF_TOKEN", "")
    if not token:
        print("HF_TOKEN 未设置")
        return 1
    if catalogs is None:
        print("SOURCE_CATALOGS_DIR 未设置")
        return 1
    update_dirs.HF_TOKEN = token

    failed: list[str] = []
    revisions: dict[str, str] = {}
    for repo in SOURCES:
        try:
            revision = capture_repo(repo, catalogs)
        except Exception as exc:
            print(f"  未预期异常: {exc}")
            revision = None
        if not revision:
            failed.append(repo)
        else:
            revisions[repo] = revision
    if failed:
        print("失败仓库: " + ", ".join(failed))
        return 1
    if output:
        Path(output).write_text(
            json.dumps(revisions, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8")
        print(f"已写入 {len(revisions)} 个只读来源版本快照: {output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
