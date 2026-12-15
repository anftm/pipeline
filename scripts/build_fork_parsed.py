#!/usr/bin/env python3
"""Build parsed branches for anftm archives whose source branches changed."""

import base64
import hashlib
import html
import json
import os
import re
import subprocess
import shutil
import sys
import tempfile
import urllib.parse
import urllib.request
from pathlib import Path

try:
    from .github_read import json_request
except ImportError:
    from github_read import json_request


GITHUB_API = "https://api.github.com"
MIRROR_OWNER = os.environ.get("MIRROR_OWNER", "anftm")
UPSTREAM_OWNER = os.environ.get("UPSTREAM_OWNER", "banned-historical-archives")
REPOSITORY_PREFIX = os.environ.get("BHA_REPOSITORY_PREFIX", "banned-historical-archives")
STATE_PATH = Path(os.environ.get("BHA_PARSED_INPUT_STATE", "state/bha-parsed-inputs.json"))
CANDIDATE_PATH = Path(os.environ.get("BHA_PARSED_INPUT_CANDIDATE", "/tmp/bha-parsed-inputs.json"))
ARCHIVE_ID = os.environ.get("ARCHIVE_ID", "all")
FORCE_REBUILD = os.environ.get("FORCE_REBUILD", "false").lower() == "true"
INPUT_BRANCHES = ("main", "config", "ocr_cache", "ocr_patch")
PARSED_BRANCH = "parsed"
PATCH_LAYOUT_VERSION = 2
LEGACY_IMAGE_TAG_RE = re.compile(r"<img\b[^>]*>", re.IGNORECASE)
LEGACY_FONT_TAG_RE = re.compile(r"</?font\b[^>]*>", re.IGNORECASE)
LEGACY_HTML_TAG_RE = re.compile(
    r"</?(?:html|head|body|title|img|font|br|span|b|strong|em|i|u|p|pre|div|a|sup|sub|hr|blockquote|h[1-6]|ul|ol|li|table|thead|tbody|tr|td|th)\b[^>]*>",
    re.IGNORECASE,
)
ZERO_WIDTH_RE = re.compile(r"[\u200b-\u200f\u202a-\u202e\ufeff]")
CONTROL_CHARACTER_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
WRAPPED_AUTHOR_RE = re.compile(r"^\s*(?:\((.*)\)|（(.*)）)\s*$", re.DOTALL)
AUTHOR_IMAGE_RE = re.compile(r"^\s*(?:<\s*[,，]?\s*)?img\s*=\s*[0-9a-z]+>?\s*$", re.IGNORECASE)
AUTHOR_IMAGE_FRAGMENT_RE = re.compile(r"<?\s*img\s*=\s*[0-9a-z]+>?", re.IGNORECASE)
NON_AUTHOR_BRACKET_SEGMENT_RE = re.compile(
    r"\s*[；;、,，]?\s*[\[［]\s*(?:机密|绝密|收时\s*\d+|\d+)\s*[\]］]",
    re.IGNORECASE,
)
SQUARE_BRACKET_RE = re.compile(r"[\[\]［］]")
TRUNCATED_LATIN_ANNOTATION_RE = re.compile(r"\s*[（(][A-Za-z][^）)]*$")
OCR_MARKUP_RE = re.compile(r"〖-?[A-Za-z]{2}[/；;][^〗]{1,80}〗")
OCR_MARKUP_UNCLOSED_RE = re.compile(r"〖-?[A-Za-z]{2}[/；;][^〗\r\n]{1,80}$")
AUTHOR_LAYOUT_MARK_RE = re.compile(r"〖HH/换行〗\s*DW：.*$", re.IGNORECASE)
AUTHOR_LAYOUT_RESIDUE_RE = re.compile(r"^\s*DW\s*[:：]?\s*$", re.IGNORECASE)
RAW_RECORD_AUTHOR_RE = re.compile(r"〖-(?:ZQ|RQ|BH|TH|BT|FT|YT)/", re.IGNORECASE)
AUTHOR_ANGLE_NOTE_RE = re.compile(r"<([^<>]{1,80})>")
AUTHOR_ANGLE_RESIDUE_RE = re.compile(r"^\s*(?:/ct|ct)?\s*[<>]+\s*$", re.IGNORECASE)
NON_AUTHOR_ANGLE_NOTE_RE = re.compile(r"^\s*传达记录要点\s*$")
AUTHOR_PLACEHOLDER_RE = re.compile(r"[�□]|^\?|(?:锟斤拷|烫烫烫|Ã.|Â.)")
AUTHOR_TITLE_PREFIX_RE = re.compile(r"^[—─━-]{2,}")
AUTHOR_DATE_STATEMENT_RE = re.compile(
    r"^(?:19\d{2}年.+(?:批准|公布|通过|起草)|[—─]{2,}一九\S+年)"
)
AUTHOR_PURE_NOISE_RE = re.compile(r"^(?:\d|[《？])$")
AUTHOR_OCR_RESIDUE_RE = re.compile(r"^\s*/?ct\s*$", re.IGNORECASE)
AUTHOR_MISSING_BOOK_OPEN_RE = re.compile(r"^(人民日报|解放军报)》(.*)$")
AUTHOR_PUBLISHER_CREDIT_RE = re.compile(r"^军事译文出版社出版）（([^（）]+)）$")
AUTHOR_REVIEW_NOTE_RE = re.compile(r"；阅办文件；?$")
AUTHOR_MISPARSED_PROSE_RE = re.compile(r"(?:^事由：|简介：.*简介：|图为.+[。！？])")
AUTHOR_DELIMITER_PAIRS = (("《", "》"), ("【", "】"), ("『", "』"), ("「", "」"), ("“", "”"))
ARCHIVE9_JOINED_CREDIT = "王性尧/胡子婴/胡厥文/郭棣活/盛丕华/汤蒂因/荣毅仁/刘靖基/魏如代表的联合发言"
CLEANUP_ARCHIVE_IDS = {3, 9, 10, 12, 14, 20, 24, 31}
DROP_EMPTY_CONTENT_ARCHIVE_IDS = {10, 20, 24}


def api_request(token: str, method: str, path: str, payload: dict | None = None):
    body = json.dumps(payload).encode("utf-8") if payload is not None else None
    request = urllib.request.Request(f"{GITHUB_API}{path}", data=body, method=method)
    request.add_header("Accept", "application/vnd.github+json")
    request.add_header("X-GitHub-Api-Version", "2022-11-28")
    request.add_header("User-Agent", "anftm-pipeline-build-parsed/1.0")
    request.add_header("Authorization", f"Bearer {token}")
    if body is not None:
        request.add_header("Content-Type", "application/json")
    return json_request(request)


def repo_path(owner: str, repo: str) -> str:
    return f"/repos/{urllib.parse.quote(owner)}/{urllib.parse.quote(repo)}"


def branch_revisions(token: str, owner: str, repo: str) -> dict[str, str]:
    required = (*INPUT_BRANCHES, PARSED_BRANCH)
    revisions = {}
    page = 1
    while True:
        status, data = api_request(
            token, "GET", f"{repo_path(owner, repo)}/branches?per_page=100&page={page}",
        )
        if status != 200 or not isinstance(data, list):
            raise RuntimeError(f"cannot list {owner}/{repo} branches: HTTP {status}")
        revisions.update({
            str(item.get("name")): str(item.get("commit", {}).get("sha") or "")
            for item in data if isinstance(item, dict)
        })
        if all(revisions.get(branch) for branch in required) or len(data) < 100:
            break
        page += 1
    return _require_branch_revisions(owner, repo, required, revisions)


def _require_branch_revisions(owner, repo, required, revisions):
    missing = [branch for branch in required if not revisions.get(branch)]
    if missing:
        raise RuntimeError(f"{owner}/{repo} is missing branches: {', '.join(missing)}")
    return {branch: revisions[branch] for branch in required}


def ref_revision(token: str, owner: str, repo: str, branch: str) -> str:
    path = f"{repo_path(owner, repo)}/git/ref/heads/{urllib.parse.quote(branch, safe='')}"
    status, data = api_request(token, "GET", path)
    revision = str(data.get("object", {}).get("sha") or "") if isinstance(data, dict) else ""
    if status != 200 or not revision:
        raise RuntimeError(f"cannot read {owner}/{repo}:{branch}: HTTP {status}")
    return revision


def selected_archive_ids() -> list[int]:
    if ARCHIVE_ID == "all":
        return list(range(32))
    try:
        archive_ids = sorted({int(value.strip()) for value in ARCHIVE_ID.split(",") if value.strip()})
    except ValueError as exc:
        raise RuntimeError("ARCHIVE_ID must be all or comma-separated integers from 0 through 31") from exc
    if not archive_ids or archive_ids[0] < 0 or archive_ids[-1] > 31:
        raise RuntimeError("ARCHIVE_ID must be all or comma-separated integers from 0 through 31")
    return archive_ids


def load_state() -> dict:
    try:
        state = json.loads(STATE_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {"version": 1, "archives": {}}
    if not isinstance(state, dict) or state.get("version") != 1 or not isinstance(state.get("archives"), dict):
        raise RuntimeError("invalid BHA parsed input state")
    return state


def source_snapshot(revisions: dict[str, str], helper_revision: str) -> dict[str, str]:
    return {
        **{branch: revisions[branch] for branch in INPUT_BRANCHES},
        "helper": helper_revision,
        "patch_layout": str(PATCH_LAYOUT_VERSION),
    }


def needs_local_build(mirror: dict[str, str], upstream: dict[str, str]) -> bool:
    return any(mirror[branch] != upstream[branch] for branch in INPUT_BRANCHES)


def git_environment(token: str) -> dict[str, str]:
    encoded = base64.b64encode(f"x-access-token:{token}".encode()).decode()
    env = os.environ.copy()
    env.update({
        "GIT_CONFIG_COUNT": "1",
        "GIT_CONFIG_KEY_0": "http.https://github.com/.extraheader",
        "GIT_CONFIG_VALUE_0": f"AUTHORIZATION: basic {encoded}",
        "GIT_TERMINAL_PROMPT": "0",
    })
    return env


def clean_environment() -> dict[str, str]:
    env = os.environ.copy()
    for key in ("GH_PAT", "GITHUB_TOKEN", "GIT_CONFIG_COUNT", "GIT_CONFIG_KEY_0", "GIT_CONFIG_VALUE_0"):
        env.pop(key, None)
    env["GIT_TERMINAL_PROMPT"] = "0"
    return env


def push_environment(token: str, home: Path) -> dict[str, str]:
    env = git_environment(token)
    env["HOME"] = str(home)
    return env


def run(command: list[str], cwd: Path | None = None, env: dict[str, str] | None = None) -> None:
    subprocess.run(command, cwd=str(cwd) if cwd else None, env=env, check=True)


def run_output(command: list[str], cwd: Path | None = None, env: dict[str, str] | None = None) -> str:
    return subprocess.run(
        command, cwd=str(cwd) if cwd else None, env=env,
        check=True, capture_output=True, text=True,
    ).stdout.strip()


def clone_branch(repo_url: str, branch: str, target: Path, env: dict[str, str], expected_sha: str) -> None:
    run(["git", "clone", "--depth", "1", "--single-branch", "--branch", branch, repo_url, str(target)], env=env)
    if run_output(["git", "rev-parse", "HEAD"], cwd=target, env=env) != expected_sha:
        raise RuntimeError(f"{repo_url}:{branch} changed while preparing parsed data; retry the workflow")


def run_in_container(root: Path, cwd: Path, command: list[str]) -> None:
    run([
        "docker", "run", "--rm", "--user", f"{os.getuid()}:{os.getgid()}", "--env", "HOME=/tmp",
        "--volume", f"{root}:{root}", "--workdir", str(cwd),
        "node:24", *command,
    ], env=clean_environment())


def prepare_helper(root: Path, env: dict[str, str], revision: str) -> Path:
    helper = root / "ocr_helper"
    clone_branch("https://github.com/banned-historical-archives/ocr_helper.git", "main", helper, env, revision)
    run_in_container(root, helper, ["npm", "install"])
    return helper


def sanitize_repository(repository: Path) -> None:
    git_dir = repository / ".git"
    if not git_dir.is_dir() or git_dir.is_symlink():
        raise RuntimeError("parsed repository metadata was replaced during generation")
    config = git_dir / "config"
    config.unlink(missing_ok=True)
    config.write_text("[core]\n\trepositoryformatversion = 0\n\tbare = false\n", encoding="utf-8")
    hooks = git_dir / "hooks"
    if hooks.exists():
        shutil.rmtree(hooks)
    hooks.mkdir()


def _discard_source_author(author):
    return (not isinstance(author, str) or AUTHOR_IMAGE_RE.fullmatch(author)
            or AUTHOR_LAYOUT_RESIDUE_RE.fullmatch(author) or RAW_RECORD_AUTHOR_RE.search(author)
            or AUTHOR_ANGLE_RESIDUE_RE.fullmatch(author))


def _clean_author_layout(author):
    author = AUTHOR_LAYOUT_MARK_RE.sub("", author).strip()
    author = AUTHOR_IMAGE_FRAGMENT_RE.sub("", author).strip()
    author = clean_legacy_image_markup(author)
    return AUTHOR_ANGLE_NOTE_RE.sub(r"\1", author).strip(" <>\t\r\n")


def _clean_author_brackets(author):
    author = NON_AUTHOR_BRACKET_SEGMENT_RE.sub("", author)
    author = SQUARE_BRACKET_RE.sub("", author).strip()
    return TRUNCATED_LATIN_ANNOTATION_RE.sub("", author).strip()


def _trim_unclosed_author_parentheses(author):
    if author.count("(") > author.count(")") and author.rfind("(") > 0:
        author = author[:author.rfind("(")].strip()
    if author.count("（") > author.count("）") and author.rfind("（") > 0:
        author = author[:author.rfind("（")].strip()
    return author


def _trim_author_parenthesis_edges(author):
    if author.startswith("(") and ")" not in author:
        author = author[1:].strip()
    elif author.endswith(")") and "(" not in author:
        author = author[:-1].strip()
    if author.startswith("（") and "）" not in author:
        author = author[1:].strip()
    elif author.endswith("）") and "（" not in author:
        author = author[:-1].strip()
    return author


def _trim_unbalanced_author_edges(author):
    return _trim_author_parenthesis_edges(_trim_unclosed_author_parentheses(author))


def _clean_author_wrappers(author):
    match = WRAPPED_AUTHOR_RE.fullmatch(author)
    value = next((group for group in match.groups() if group is not None), None) if match else None
    return value.strip() if value is not None else author


def _clean_author_credits(author):
    match = AUTHOR_MISSING_BOOK_OPEN_RE.fullmatch(author)
    if match:
        author = f"《{match.group(1)}》{match.group(2)}"
    match = AUTHOR_PUBLISHER_CREDIT_RE.fullmatch(author)
    if match:
        author = match.group(1).strip()
    return author


def _clean_legacy_author(author):
    if _discard_source_author(author):
        return None
    author = _clean_author_layout(author)
    if NON_AUTHOR_ANGLE_NOTE_RE.fullmatch(author):
        return None
    author = _clean_author_brackets(author)
    author = _trim_unbalanced_author_edges(author)
    author = _clean_author_wrappers(author)
    author = _clean_author_credits(author)
    author = AUTHOR_REVIEW_NOTE_RE.sub("", author)
    author = author.replace("？", "/").rstrip("、，；：/").strip()
    if _invalid_cleaned_author(author):
        return None
    return author or None


def _invalid_cleaned_author(author):
    if (len(author) > 80 or AUTHOR_PLACEHOLDER_RE.search(author)
            or AUTHOR_TITLE_PREFIX_RE.search(author) or AUTHOR_DATE_STATEMENT_RE.search(author)
            or AUTHOR_PURE_NOISE_RE.fullmatch(author) or AUTHOR_OCR_RESIDUE_RE.fullmatch(author)
            or AUTHOR_MISPARSED_PROSE_RE.search(author)):
        return True
    return any(author.count(opening) != author.count(closing)
               for opening, closing in AUTHOR_DELIMITER_PAIRS)


def _clean_author_list(authors):
    normalized = []
    for author in authors:
        cleaned = _clean_legacy_author(author)
        if cleaned:
            normalized.append(cleaned)
    return normalized


def clean_legacy_image_markup(value):
    if isinstance(value, str):
        cleaned = value
        for _ in range(2):
            cleaned = html.unescape(cleaned)
        cleaned = LEGACY_HTML_TAG_RE.sub("", cleaned)
        cleaned = ZERO_WIDTH_RE.sub("", cleaned)
        cleaned = CONTROL_CHARACTER_RE.sub("", cleaned)
        cleaned = OCR_MARKUP_RE.sub("", cleaned)
        return OCR_MARKUP_UNCLOSED_RE.sub("", cleaned)
    if isinstance(value, list):
        return [clean_legacy_image_markup(item) for item in value]
    if isinstance(value, dict):
        cleaned = {key: clean_legacy_image_markup(item) for key, item in value.items()}
        authors = value.get("authors")
        if isinstance(authors, list):
            cleaned["authors"] = _clean_author_list(authors)
        return cleaned
    return value


def has_article_content(article) -> bool:
    if not isinstance(article, dict):
        return False
    if str(article.get("description") or "").strip():
        return True
    comments = article.get("comments")
    if isinstance(comments, list) and any(str(value or "").strip() for value in comments):
        return True
    parts = article.get("parts")
    return isinstance(parts, list) and any(
        isinstance(part, dict) and str(part.get("text") or "").strip()
        for part in parts
    )


def has_replacement_character(value) -> bool:
    if isinstance(value, str):
        return "\ufffd" in value
    if isinstance(value, list):
        return any(has_replacement_character(item) for item in value)
    if isinstance(value, dict):
        return any(has_replacement_character(item) for item in value.values())
    return False


def article_id(article: dict) -> str:
    dates = sorted(
        f"{date.get('year') or '0000'}-{int(date.get('month') or 0):02d}-{int(date.get('day') or 0):02d}"
        for date in article.get("dates") or [] if isinstance(date, dict)
    )
    value = json.dumps([
        str(article.get("title") or ""), dates, bool(article.get("is_range_date")),
        sorted(str(author) for author in article.get("authors") or []), str(article.get("file_id") or ""),
    ], ensure_ascii=False, separators=(",", ":"))
    return hashlib.md5(value.encode()).hexdigest()[:10]


def _validate_metadata_override(override, override_path, publication_id, old_article_id):
    if (not isinstance(override, dict) or override.get("version") != 1
            or override.get("publication_id") != publication_id or override.get("article_id") != old_article_id
            or not isinstance(override.get("new_article_id"), str)
            or not isinstance(override.get("article"), dict) or not isinstance(override.get("metadata"), dict)
            or set(override["metadata"]) - {"title", "authors", "dates", "tags"}):
        raise RuntimeError(f"invalid article metadata override: {override_path}")


def _locate_override_source(parsed, publication_id, old_article_id, override_path):
    matches = []
    for metadata_path in parsed.glob("*/*/*.metadata"):
        if metadata_path.stem == publication_id:
            matches.extend(metadata_path.parent.glob(f"*/{old_article_id}.json"))
    if len(matches) != 1:
        raise RuntimeError(
            f"article metadata override expected one parsed article, found {len(matches)}: {override_path}"
        )
    return matches[0]


def _override_identity_matches(article, expected):
    identity_fields = ("title", "authors", "dates", "is_range_date")
    defaults = {"title": [], "authors": [], "dates": [], "is_range_date": False}
    return (isinstance(article, dict) and all(
        article.get(key, defaults[key]) == expected.get(key, defaults[key]) for key in identity_fields))


def _apply_one_metadata_override(parsed, override_path):
    publication_id, old_article_id = override_path.parent.name, override_path.stem
    override = json.loads(override_path.read_text(encoding="utf-8"))
    _validate_metadata_override(override, override_path, publication_id, old_article_id)
    source = _locate_override_source(parsed, publication_id, old_article_id, override_path)
    article = json.loads(source.read_text(encoding="utf-8"))
    if not _override_identity_matches(article, override["article"]):
        raise RuntimeError(f"article metadata override source identity changed: {override_path}")
    article.update({key: value for key, value in override["metadata"].items() if key != "tags"})
    new_article_id = article_id(article)
    if new_article_id != override["new_article_id"]:
        raise RuntimeError(f"article metadata override target identity changed: {override_path}")
    target = source.parent.parent / new_article_id[:3] / f"{new_article_id}.json"
    target_tags, source_tags = target.with_suffix(".tags"), source.with_suffix(".tags")
    if target != source and (target.exists() or target_tags.exists()):
        raise RuntimeError(f"article metadata override target already exists: {override_path}")
    source.write_text(json.dumps(article, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    if "tags" in override["metadata"]:
        source_tags.write_text(json.dumps(override["metadata"]["tags"], ensure_ascii=False, separators=(",", ":")),
                               encoding="utf-8")
    if target != source:
        target.parent.mkdir(parents=True, exist_ok=True)
        source.rename(target)
        if source_tags.exists():
            source_tags.rename(target_tags)


def apply_metadata_overrides(parsed: Path, config: Path) -> None:
    root = config / "metadata_overrides"
    if not root.exists():
        return
    for override_path in sorted(root.glob("*/*.json")):
        _apply_one_metadata_override(parsed, override_path)


def _clean_archive9_authors(authors):
    cleaned = []
    for author in authors:
        if author == "××":
            continue
        if author == "贵州省委工作组?":
            author = "贵州省委工作组"
        if author == "—毛远新给毛泽东的报告":
            author = "毛远新给毛泽东的报告"
        if author == ARCHIVE9_JOINED_CREDIT:
            cleaned.append(author.replace("/", "、"))
            continue
        cleaned.extend(part.strip() for part in re.split(r"[/；;]", author) if part.strip())
    return cleaned


def _clean_archive24_authors(authors):
    return [part.strip() for author in authors for part in author.split("/") if part.strip()]


def _clean_article_authors(cleaned, archive_id):
    if not isinstance(cleaned, dict) or not isinstance(cleaned.get("authors"), list):
        return cleaned
    if archive_id == 9:
        cleaned["authors"] = _clean_archive9_authors(cleaned["authors"])
    elif archive_id == 24:
        cleaned["authors"] = _clean_archive24_authors(cleaned["authors"])
    return cleaned


def _clean_article_file(article_path, archive_id):
    article = json.loads(article_path.read_text(encoding="utf-8"))
    cleaned = clean_legacy_image_markup(article)
    if archive_id == 24 and has_replacement_character(cleaned):
        article_path.unlink()
        article_path.with_suffix(".tags").unlink(missing_ok=True)
        return True
    if archive_id in DROP_EMPTY_CONTENT_ARCHIVE_IDS and not has_article_content(cleaned):
        article_path.unlink()
        article_path.with_suffix(".tags").unlink(missing_ok=True)
        return False
    cleaned = _clean_article_authors(cleaned, archive_id)
    article_path.write_text(json.dumps(cleaned, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    return False


def clean_selected_archive_parsed(parsed: Path, archive_id: int) -> None:
    if archive_id not in CLEANUP_ARCHIVE_IDS:
        return
    corrupt_articles_removed = sum(_clean_article_file(path, archive_id) for path in parsed.rglob("*.json"))
    if corrupt_articles_removed:
        print(f"archive {archive_id}: removed {corrupt_articles_removed} articles containing U+FFFD text")


def prepare_patch_input(source: Path, target: Path, archive_id: int) -> Path:
    shutil.copytree(source, target, ignore=shutil.ignore_patterns(".git"))
    legacy = target / f"archives{archive_id}"
    if not legacy.exists():
        return target
    for path in legacy.iterdir():
        if not path.is_file() or path.suffix != ".ts":
            raise RuntimeError(f"unexpected legacy OCR patch path: {path}")
        destination = target / path.name
        if destination.exists() and destination.read_bytes() != path.read_bytes():
            raise RuntimeError(f"legacy OCR patch conflicts with root patch: {path.name}")
        if not destination.exists():
            shutil.copy2(path, destination)
    shutil.rmtree(legacy)
    return target


def map_override_patches(patch_input: Path, config: Path) -> None:
    root = config / "metadata_overrides"
    if not root.exists():
        return
    for override_path in sorted(root.glob("*/*.json")):
        override = json.loads(override_path.read_text(encoding="utf-8"))
        publication_id = override_path.parent.name
        old_article_id = override_path.stem
        new_article_id = str(override.get("new_article_id") or "") if isinstance(override, dict) else ""
        if not re.fullmatch(r"[0-9a-f]{10}", new_article_id):
            raise RuntimeError(f"invalid article metadata override target: {override_path}")
        new_patch = patch_input / f"[{new_article_id}][{publication_id}].ts"
        if new_patch.exists():
            shutil.copy2(new_patch, patch_input / f"[{old_article_id}][{publication_id}].ts")


def parsed_tree_changed(parsed: Path, current_commit: str, env: dict[str, str]) -> bool:
    generated_tree = run_output(["git", "write-tree"], cwd=parsed, env=env)
    current_tree = run_output(["git", "rev-parse", f"{current_commit}^{{tree}}"], cwd=parsed, env=env)
    return generated_tree != current_tree


def build_candidate(token: str, helper: Path, root: Path, archive_id: int, revisions: dict[str, str]) -> dict:
    """Generate and describe a local candidate without publishing a branch."""
    helper_revision = run_output(['git', 'rev-parse', 'HEAD'], cwd=helper, env=clean_environment())
    repo = f"{REPOSITORY_PREFIX}{archive_id}"
    repo_url = f"https://github.com/{MIRROR_OWNER}/{repo}.git"
    archive_root = root / repo
    archive_root.mkdir()
    env = git_environment(token)
    paths = {}
    for branch in (*INPUT_BRANCHES, PARSED_BRANCH):
        path = archive_root / branch
        clone_branch(repo_url, branch, path, env, revisions[branch])
        paths[branch] = path

    parsed = paths[PARSED_BRANCH]
    patch_input = prepare_patch_input(paths["ocr_patch"], archive_root / "ocr_patch-input", archive_id)
    map_override_patches(patch_input, paths["config"])
    run(["git", "checkout", "--orphan", "parsed-build"], cwd=parsed, env=env)
    run(["git", "reset", "--hard"], cwd=parsed, env=env)
    run_in_container(root, helper, [
        "npm", "run", "build_parsed", "--",
        str(paths["config"]), str(paths["ocr_cache"]), str(patch_input),
        str(parsed), str(paths["main"]),
    ])
    clean_selected_archive_parsed(parsed, archive_id)
    apply_metadata_overrides(parsed, paths["config"])
    sanitize_repository(parsed)
    secure_home = archive_root / "push-home"
    secure_home.mkdir()
    safe_env = clean_environment()
    safe_env["HOME"] = str(secure_home)
    run(["git", "add", "-A"], cwd=parsed, env=safe_env)
    tree = run_output(['git', 'write-tree'], cwd=parsed, env=safe_env)
    before_tree = run_output(['git', 'rev-parse', revisions[PARSED_BRANCH] + '^{tree}'], cwd=parsed, env=safe_env)
    changed = tree != before_tree
    try:
        from . import bha_parsed_content
    except ImportError:
        import bha_parsed_content
    content_review = bha_parsed_content.inspect(parsed, before_tree, tree, archive_id, safe_env)
    diff = run_output(['git', 'diff', '--name-status', '--no-renames', revisions[PARSED_BRANCH], tree],
                      cwd=parsed, env=safe_env)
    commit = revisions[PARSED_BRANCH]
    if changed:
        run(['git', 'config', 'user.name', 'vomebook'], cwd=parsed, env=safe_env)
        run(['git', 'config', 'user.email', 'vomebook@gmail.com'], cwd=parsed, env=safe_env)
        safe_env.update(GIT_AUTHOR_NAME='vomebook', GIT_AUTHOR_EMAIL='vomebook@gmail.com',
                        GIT_COMMITTER_NAME='vomebook', GIT_COMMITTER_EMAIL='vomebook@gmail.com')
        run(['git', 'commit', '-m', 'Rebuild parsed data from anftm corrections'], cwd=parsed, env=safe_env)
        commit = run_output(['git', 'rev-parse', 'HEAD'], cwd=parsed, env=safe_env)
    return {'version': 1, 'kind': 'bha-parsed-local-candidate', 'archive': archive_id,
            'revisions': dict(revisions), 'helper_revision': helper_revision,
            'before_tree': before_tree, 'tree': tree, 'commit': commit, 'changed': changed,
            'diff_name_status': diff, 'content_review': content_review, 'remote_writes': 0}


def _validate_publish_candidate(candidate):
    archive_id = candidate.get('archive')
    if (candidate.get('kind') != 'bha-parsed-local-candidate' or candidate.get('version') != 1
            or type(archive_id) is not int or not 0 <= archive_id < 32
            or type(candidate.get('changed')) is not bool or candidate.get('remote_writes') != 0):
        raise ValueError('invalid parsed candidate')
    revisions = candidate['revisions']
    identities = [*revisions.values(), candidate['helper_revision'], candidate['tree'],
                  candidate['commit'], candidate['before_tree']]
    if set(revisions) != {*INPUT_BRANCHES, PARSED_BRANCH} or any(
            not re.fullmatch(r'[0-9a-f]{40}', str(value)) for value in identities):
        raise ValueError('candidate identities incomplete')
    return archive_id, revisions


def _verify_candidate_checkout(parsed, env, candidate, revisions):
    if run_output(['git', 'rev-parse', candidate['commit'] + '^{tree}'], cwd=parsed, env=env) != candidate['tree']:
        raise ValueError('candidate commit/tree mismatch')
    if run_output(['git', 'rev-parse', revisions[PARSED_BRANCH] + '^{tree}'], cwd=parsed, env=env) != candidate['before_tree']:
        raise ValueError('candidate previous tree differs')
    actual_diff = run_output(['git', 'diff', '--name-status', '--no-renames', revisions[PARSED_BRANCH], candidate['tree']], cwd=parsed, env=env)
    if actual_diff != candidate.get('diff_name_status'):
        raise ValueError('candidate reviewed changes differ')
    if candidate['changed'] != (candidate['tree'] != candidate['before_tree']):
        raise ValueError('candidate change flag differs')


def _assert_publish_inputs_fresh(token, repo, revisions, candidate):
    if (branch_revisions(token, MIRROR_OWNER, repo) != revisions
            or ref_revision(token, UPSTREAM_OWNER, 'ocr_helper', 'main') != candidate['helper_revision']):
        raise RuntimeError('parsed build inputs changed; review a new candidate')


def _publish_no_change(token, repo, revisions, candidate, checkpoint):
    if candidate['commit'] != revisions[PARSED_BRANCH]:
        raise ValueError('no-op candidate commit differs')
    checkpoint({'status': 'no-change', 'candidate': candidate, 'push_attempts': 0})
    _assert_publish_inputs_fresh(token, repo, revisions, candidate)
    return False


def _push_candidate(token, repo, parsed, secure_home, env, revisions, candidate, checkpoint):
    identity = run_output(['git', 'show', '-s', '--format=%an <%ae>|%cn <%ce>', candidate['commit']], cwd=parsed, env=env)
    if identity != 'vomebook <vomebook@gmail.com>|vomebook <vomebook@gmail.com>':
        raise ValueError('candidate author/committer differs')
    checkpoint({'status': 'push-intent', 'candidate': candidate, 'push_attempts': 1})
    _assert_publish_inputs_fresh(token, repo, revisions, candidate)
    error = None
    try:
        run(['git', '-c', 'core.hooksPath=/dev/null', '-c', 'credential.helper=', '-c', 'http.proxy=',
             'push', f'https://github.com/{MIRROR_OWNER}/{repo}.git',
             candidate['commit'] + ':refs/heads/parsed',
             '--force-with-lease=refs/heads/parsed:' + revisions[PARSED_BRANCH]],
            cwd=parsed, env=push_environment(token, secure_home))
    except Exception as exc:
        error = type(exc).__name__
    observed = ref_revision(token, MIRROR_OWNER, repo, PARSED_BRANCH)
    if observed != candidate['commit']:
        checkpoint({'status': 'unknown', 'candidate': candidate, 'push_attempts': 1, 'push_error': error})
        raise RuntimeError('parsed push result unconfirmed; inspect exact commit before recovery')
    checkpoint({'status': 'published', 'candidate': candidate, 'push_attempts': 1,
                'observed_commit': observed, 'push_error': error})
    return True


def publish_candidate(token: str, root: Path, candidate: dict, *, checkpoint) -> bool:
    """Publish one exact local candidate, with source rechecks and one leased push."""
    archive_id, revisions = _validate_publish_candidate(candidate)
    repo = f'{REPOSITORY_PREFIX}{archive_id}'
    parsed = root / repo / PARSED_BRANCH
    secure_home = root / repo / 'push-home'
    env = clean_environment(); env['HOME'] = str(secure_home)
    _verify_candidate_checkout(parsed, env, candidate, revisions)
    _assert_publish_inputs_fresh(token, repo, revisions, candidate)
    if not candidate['changed']:
        return _publish_no_change(token, repo, revisions, candidate, checkpoint)
    return _push_candidate(token, repo, parsed, secure_home, env, revisions, candidate, checkpoint)


def build_archive(token: str, helper: Path, root: Path, archive_id: int, revisions: dict[str, str]) -> bool:
    candidate = build_candidate(token, helper, root, archive_id, revisions)
    def checkpoint(value):
        path = root / f'{REPOSITORY_PREFIX}{archive_id}' / 'publication-result.json'
        temporary = path.with_suffix('.pending')
        temporary.write_text(json.dumps(value, ensure_ascii=False, sort_keys=True) + '\n', encoding='utf-8')
        temporary.replace(path)
    return publish_candidate(token, root, candidate, checkpoint=checkpoint)


def sync_parsed(token: str, root: Path, archive_id: int, mirror: dict[str, str], upstream: dict[str, str]) -> None:
    repo = f"{REPOSITORY_PREFIX}{archive_id}"
    mirror_url = f"https://github.com/{MIRROR_OWNER}/{repo}.git"
    upstream_url = f"https://github.com/{UPSTREAM_OWNER}/{repo}.git"
    target = root / f"{repo}-parsed-sync"
    env = git_environment(token)
    clone_branch(mirror_url, PARSED_BRANCH, target, env, mirror[PARSED_BRANCH])
    run(["git", "fetch", "--depth", "1", upstream_url, PARSED_BRANCH], cwd=target, env=env)
    fetched = subprocess.run(
        ["git", "rev-parse", "FETCH_HEAD"], cwd=str(target), env=env, check=True, capture_output=True, text=True,
    ).stdout.strip()
    if fetched != upstream[PARSED_BRANCH]:
        raise RuntimeError(f"{UPSTREAM_OWNER}/{repo}:parsed changed while synchronizing; retry the workflow")
    secure_home = root / f"{repo}-sync-home"
    secure_home.mkdir()
    run([
        "git", "-c", "core.hooksPath=/dev/null", "-c", "credential.helper=", "-c", "http.proxy=",
        "push", mirror_url, "FETCH_HEAD:parsed",
        f"--force-with-lease=refs/heads/parsed:{mirror[PARSED_BRANCH]}",
    ], cwd=target, env=push_environment(token, secure_home))


def output(name: str, value: str) -> None:
    github_output = os.environ.get("GITHUB_OUTPUT")
    if github_output:
        with open(github_output, "a", encoding="utf-8") as target:
            target.write(f"{name}={value}\n")
    print(f"{name}={value}")


def _current_revisions(token, selected):
    current = {}
    for archive_id in selected:
        repo = f"{REPOSITORY_PREFIX}{archive_id}"
        current[archive_id] = branch_revisions(token, MIRROR_OWNER, repo)
    return current


def _changed_archives(selected, archives, current, helper_revision):
    return [archive_id for archive_id in selected
            if FORCE_REBUILD or archives.get(str(archive_id)) != source_snapshot(current[archive_id], helper_revision)]


def _process_archive(token, root, archive_id, upstream, current, helper_revision, helper, built, synced):
    repo = f"{REPOSITORY_PREFIX}{archive_id}"
    if FORCE_REBUILD or needs_local_build(current, upstream):
        helper = helper or prepare_helper(root, git_environment(token), helper_revision)
        build_archive(token, helper, root, archive_id, current)
        built.append(archive_id)
    elif current[PARSED_BRANCH] != upstream[PARSED_BRANCH]:
        latest = branch_revisions(token, MIRROR_OWNER, repo)
        if latest != current:
            raise RuntimeError(f"{MIRROR_OWNER}/{repo} changed before parsed synchronization; retry the workflow")
        sync_parsed(token, root, archive_id, current, upstream)
        synced.append(archive_id)
    return helper


def _prepare_changed_archives(token, changed, current, helper_revision, archives):
    if not changed:
        return [], []
    upstreams = {archive_id: branch_revisions(token, UPSTREAM_OWNER, f"{REPOSITORY_PREFIX}{archive_id}")
                 for archive_id in changed}
    built, synced = [], []
    with tempfile.TemporaryDirectory(prefix="bha-parsed-") as temporary:
        root, helper = Path(temporary), None
        for archive_id in changed:
            helper = _process_archive(token, root, archive_id, upstreams[archive_id], current[archive_id],
                                      helper_revision, helper, built, synced)
            archives[str(archive_id)] = source_snapshot(current[archive_id], helper_revision)
    return built, synced


def _write_candidate(state, archives, changed, built, synced):
    candidate = {"version": 1, "archives": archives}
    CANDIDATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    CANDIDATE_PATH.write_text(json.dumps(candidate, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    output("state_changed", str(candidate != state).lower())
    output("changed_archives", ",".join(map(str, changed)))
    output("built_archives", ",".join(map(str, built)))
    output("synced_archives", ",".join(map(str, synced)))


def main() -> None:
    token = os.environ.get("GH_PAT") or os.environ.get("GITHUB_TOKEN", "")
    if not token:
        raise RuntimeError("GH_PAT is required")
    state = load_state()
    archives = dict(state["archives"])
    helper_revision = ref_revision(token, "banned-historical-archives", "ocr_helper", "main")
    selected = selected_archive_ids()
    current = _current_revisions(token, selected)
    changed = _changed_archives(selected, archives, current, helper_revision)
    built, synced = _prepare_changed_archives(token, changed, current, helper_revision, archives)
    _write_candidate(state, archives, changed, built, synced)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(str(exc), file=sys.stderr)
        raise SystemExit(1)
