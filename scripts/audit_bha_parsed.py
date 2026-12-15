#!/usr/bin/env python3
"""Audit BHA parsed branches without extracting their many small files."""

import argparse
import calendar
import json
import http.client
import os
import re
import shutil
import subprocess
import tarfile
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path, PurePosixPath
from typing import Any


HTML_TAG_RE = re.compile(
    r"<\s*/?\s*(?:a|b|blockquote|body|br|div|em|font|h[1-6]|head|hr|html|i|img|li|ol|p|span|strong|sub|sup|table|tbody|td|th|thead|title|tr|u|ul)\b[^>]*>",
    re.IGNORECASE,
)
HTML_ENTITY_RE = re.compile(r"&(?:#[0-9]+|#x[0-9a-f]+|[a-z][a-z0-9]+);", re.IGNORECASE)
ZERO_WIDTH_RE = re.compile(r"[\u200b-\u200f\u202a-\u202e\ufeff]")
CONTROL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
MOJIBAKE_RE = re.compile(r"(?:锟斤拷|烫烫烫|Ã[\x80-\u00bf]|Â[\x80-\u00bf]|â(?:€|€™|€œ|€œ|€“|€”|€¦)|ðŸ)")
WRAPPED_AUTHOR_RE = re.compile(r"^\s*(?:\(.+\)|（.+）)\s*$")
AUTHOR_IMAGE_RE = re.compile(r"^\s*(?:<\s*[,，]?\s*)?img\s*=\s*[0-9a-z]+>?\s*$", re.IGNORECASE)
AUTHOR_OCR_RESIDUE_RE = re.compile(r"(?:img\s*=|〖|〗|\bDW\s*[:：]|/?ct\b)", re.IGNORECASE)
AUTHOR_PLACEHOLDER_RE = re.compile(r"[�□]|^\?|(?:锟斤拷|烫烫烫|Ã.|Â.)")
AUTHOR_TITLE_PREFIX_RE = re.compile(r"^[—─━-]{2,}")
AUTHOR_DATE_STATEMENT_RE = re.compile(
    r"^(?:19\d{2}年.+(?:批准|公布|通过|起草)|[—─]{2,}一九\S+年)"
)
AUTHOR_PURE_NOISE_RE = re.compile(r"^(?:\d|[^\w\u3400-\u4dbf\u4e00-\u9fff]{1,3})$")
AUTHOR_SENTENCE_PUNCTUATION_RE = re.compile(r"[。！？；：]")
AUTHOR_PROSE_CUE_RE = re.compile(
    r"(?:文章|本文|作者|写道|指出|认为|他说|她说|叙述|论述|通过.+(?:表现|说明|揭示))"
)
AUTHOR_ODD_EDGE_RE = re.compile(r"^[、，。；：/）】』》”]|[、，；：/（【『《“]$")
AUTHOR_DELIMITER_PAIRS = (
    ("(", ")"), ("（", "）"), ("[", "]"), ("［", "］"), ("<", ">"),
    ("《", "》"), ("【", "】"), ("『", "』"), ("「", "」"), ("“", "”"),
)
REVIEWED_LONG_AUTHORS = {
    "王性尧、胡子婴、胡厥文、郭棣活、盛丕华、汤蒂因、荣毅仁、刘靖基、魏如代表的联合发言",
}
OCR_MARKUP_RE = re.compile(r"〖-?[A-Za-z]{2}[/；;][^〗]{1,80}〗")
OCR_MARKUP_UNCLOSED_RE = re.compile(r"〖-?[A-Za-z]{2}[/；;][^〗\r\n]{1,80}$")
TEXT_RULES = {
    "html_tag": HTML_TAG_RE,
    "html_entity": HTML_ENTITY_RE,
    "zero_width": ZERO_WIDTH_RE,
    "replacement_character": re.compile("\ufffd"),
    "control_character": CONTROL_RE,
    "probable_mojibake": MOJIBAKE_RE,
    "ocr_markup": OCR_MARKUP_RE,
    "ocr_markup_unclosed": OCR_MARKUP_UNCLOSED_RE,
}


def parse_archives(value: str) -> list[int]:
    if value == "all":
        return list(range(32))
    selected = set()
    for item in value.split(","):
        if "-" in item:
            start, end = (int(part) for part in item.split("-", 1))
            selected.update(range(start, end + 1))
        else:
            selected.add(int(item))
    if not selected or min(selected) < 0 or max(selected) > 31:
        raise argparse.ArgumentTypeError("archives must be all or numbers from 0 through 31")
    return sorted(selected)


def request_json(url: str, token: str = "") -> dict[str, Any]:
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": "anftm-pipeline-bha-audit/1.0",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(url, headers=headers)
    for attempt in range(4):
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                value = json.load(response)
            break
        except urllib.error.HTTPError as exc:
            if exc.code not in {429, 500, 502, 503, 504} or attempt == 3:
                raise
        except (urllib.error.URLError, http.client.IncompleteRead, TimeoutError):
            if attempt == 3:
                raise
        time.sleep(2 ** attempt)
    if not isinstance(value, dict):
        raise RuntimeError(f"unexpected response from {url}")
    return value


def parsed_commit(owner: str, archive_id: int, token: str = "") -> str:
    if not token:
        command = [
            "git", "ls-remote",
            f"https://github.com/{owner}/banned-historical-archives{archive_id}.git",
            "refs/heads/parsed",
        ]
        for attempt in range(4):
            try:
                result = subprocess.run(
                    command, check=True, capture_output=True, text=True, timeout=60,
                )
                break
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                if attempt == 3:
                    raise RuntimeError(f"archive {archive_id} parsed commit lookup failed")
                time.sleep(2 ** attempt)
        commit = result.stdout.split(maxsplit=1)[0] if result.stdout.strip() else ""
        if not re.fullmatch(r"[0-9a-f]{40}", commit):
            raise RuntimeError(f"archive {archive_id} returned an invalid parsed commit")
        return commit
    repo = urllib.parse.quote(f"banned-historical-archives{archive_id}", safe="")
    owner = urllib.parse.quote(owner, safe="")
    data = request_json(f"https://api.github.com/repos/{owner}/{repo}/git/ref/heads/parsed", token)
    commit = str(data.get("object", {}).get("sha") or "")
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise RuntimeError(f"archive {archive_id} returned an invalid parsed commit")
    return commit


def download_snapshot(owner: str, archive_id: int, commit: str, cache_dir: Path | None) -> Path:
    filename = f"archives{archive_id}-{commit}.tar.gz"
    if cache_dir is not None:
        cache_dir.mkdir(parents=True, exist_ok=True)
        target = cache_dir / filename
        if target.is_file() and target.stat().st_size:
            return target
    else:
        descriptor, name = tempfile.mkstemp(prefix=f"bha-{archive_id}-", suffix=".tar.gz")
        os.close(descriptor)
        target = Path(name)
    url = f"https://codeload.github.com/{owner}/banned-historical-archives{archive_id}/tar.gz/{commit}"
    temporary = target.with_suffix(target.suffix + ".partial")
    request = urllib.request.Request(url, headers={"User-Agent": "anftm-pipeline-bha-audit/1.0"})
    for attempt in range(4):
        try:
            with urllib.request.urlopen(request, timeout=300) as response, temporary.open("wb") as output:
                shutil.copyfileobj(response, output, length=1024 * 1024)
            temporary.replace(target)
            break
        except urllib.error.HTTPError as exc:
            temporary.unlink(missing_ok=True)
            if exc.code not in {429, 500, 502, 503, 504} or attempt == 3:
                if cache_dir is None:
                    target.unlink(missing_ok=True)
                raise
        except (urllib.error.URLError, http.client.IncompleteRead, TimeoutError):
            temporary.unlink(missing_ok=True)
            if attempt == 3:
                if cache_dir is None:
                    target.unlink(missing_ok=True)
                raise
        time.sleep(2 ** attempt)
    return target


def relative_member_path(name: str) -> PurePosixPath | None:
    path = PurePosixPath(name)
    if len(path.parts) < 2 or any(part in {"", ".", ".."} for part in path.parts):
        return None
    return PurePosixPath(*path.parts[1:])


class Findings:
    def __init__(self, sample_limit: int):
        self.counts: Counter[str] = Counter()
        self.samples: dict[str, list[dict[str, str]]] = defaultdict(list)
        self.sample_limit = sample_limit

    def add(self, issue: str, path: str, field: str = "", value: str = "") -> None:
        self.counts[issue] += 1
        samples = self.samples[issue]
        if len(samples) >= self.sample_limit:
            return
        compact = re.sub(r"\s+", " ", value).strip()
        samples.append({"path": path, "field": field, "excerpt": compact[:160]})


def walk_strings(value: Any, field: str = "$"):
    if isinstance(value, str):
        yield field, value
    elif isinstance(value, list):
        for index, item in enumerate(value):
            yield from walk_strings(item, f"{field}[{index}]")
    elif isinstance(value, dict):
        for key, item in value.items():
            yield from walk_strings(item, f"{field}.{key}")


def audit_text(value: Any, path: str, findings: Findings) -> None:
    matched: set[str] = set()
    for field, text in walk_strings(value):
        for issue, pattern in TEXT_RULES.items():
            match = pattern.search(text) if issue not in matched else None
            if match:
                start = max(0, match.start() - 70)
                end = min(len(text), match.end() + 70)
                findings.add(issue, path, field, text[start:end])
                matched.add(issue)


def valid_content(article: dict[str, Any]) -> bool:
    if str(article.get("description") or "").strip():
        return True
    if any(str(value).strip() for value in article.get("comments", []) if value is not None):
        return True
    return any(
        isinstance(part, dict) and str(part.get("text") or "").strip()
        for part in article.get("parts", [])
    )


def _valid_date_fields(date):
    if not isinstance(date, dict) or not date or set(date) - {"year", "month", "day"}:
        return None
    values = [date.get(key) for key in ("year", "month", "day")]
    if not any(value is not None for value in values):
        return None
    if any(value is not None and (not isinstance(value, int) or isinstance(value, bool)) for value in values):
        return None
    return values


def _valid_date_calendar(year, month, day):
    if month is not None and not 1 <= month <= 12:
        return False
    if day is not None and not 1 <= day <= 31:
        return False
    if month is not None and day is not None:
        reference_year = year if year is not None else 2000
        if day > calendar.monthrange(reference_year, month)[1]:
            return False
    return True


def valid_date(date: Any) -> bool:
    values = _valid_date_fields(date)
    if values is None:
        return False
    return _valid_date_calendar(*values)


def _audit_author_patterns(author, path, index, findings, author_issues):
    author_rules = {
        "author_ocr_residue": AUTHOR_OCR_RESIDUE_RE,
        "author_placeholder": AUTHOR_PLACEHOLDER_RE,
        "author_title_prefix": AUTHOR_TITLE_PREFIX_RE,
        "author_date_statement": AUTHOR_DATE_STATEMENT_RE,
        "author_pure_noise": AUTHOR_PURE_NOISE_RE,
    }
    for issue, pattern in author_rules.items():
        if issue not in author_issues and pattern.search(author):
            findings.add(issue, path, f"$.authors[{index}]", author)
            author_issues.add(issue)


def _audit_author_review(author, path, index, findings, author_issues):
    review_rules = {
        "author_ascii_question": "?" in author,
        "author_odd_edge": bool(AUTHOR_ODD_EDGE_RE.search(author)),
        "author_sentence_punctuation": (
            len(author) >= 12 and bool(AUTHOR_SENTENCE_PUNCTUATION_RE.search(author))
        ),
        "author_prose_cue": len(author) >= 18 and bool(AUTHOR_PROSE_CUE_RE.search(author)),
        "author_many_slashes": author.count("/") >= 3,
        "author_review_length": 40 < len(author) <= 80 and author not in REVIEWED_LONG_AUTHORS,
    }
    for issue, matched in review_rules.items():
        if issue not in author_issues and matched:
            findings.add(issue, path, f"$.authors[{index}]", author)
            author_issues.add(issue)


def _audit_author_shape(author, path, index, findings, author_issues):
    if "author_image_placeholder" not in author_issues and AUTHOR_IMAGE_RE.fullmatch(author):
        findings.add("author_image_placeholder", path, f"$.authors[{index}]", author)
        author_issues.add("author_image_placeholder")
    if "unbalanced_author_parenthesis" not in author_issues and (
            author.count("(") != author.count(")") or author.count("（") != author.count("）")):
        findings.add("unbalanced_author_parenthesis", path, f"$.authors[{index}]", author)
        author_issues.add("unbalanced_author_parenthesis")
    _audit_author_brackets(author, path, index, findings, author_issues)
    _audit_author_patterns(author, path, index, findings, author_issues)


def _audit_author_brackets(author, path, index, findings, author_issues):
    if "square_bracket_author" not in author_issues and any(char in author for char in "[]［］"):
        findings.add("square_bracket_author", path, f"$.authors[{index}]", author)
        author_issues.add("square_bracket_author")
    if "angle_bracket_author" not in author_issues and any(char in author for char in "<>"):
        findings.add("angle_bracket_author", path, f"$.authors[{index}]", author)
        author_issues.add("angle_bracket_author")
    if "wrapped_author" not in author_issues and WRAPPED_AUTHOR_RE.fullmatch(author):
        findings.add("wrapped_author", path, f"$.authors[{index}]", author)
        author_issues.add("wrapped_author")


def _audit_author_anomalies(author, path, index, findings, author_issues):
    if "unbalanced_author_delimiter" not in author_issues and any(
            author.count(opening) != author.count(closing)
            for opening, closing in AUTHOR_DELIMITER_PAIRS):
        findings.add("unbalanced_author_delimiter", path, f"$.authors[{index}]", author)
        author_issues.add("unbalanced_author_delimiter")
    if "very_long_author" not in author_issues and len(author) > 80:
        findings.add("very_long_author", path, f"$.authors[{index}]", author)
        author_issues.add("very_long_author")
    _audit_author_review(author, path, index, findings, author_issues)


def _audit_author(author, path, index, findings, author_issues):
    _audit_author_shape(author, path, index, findings, author_issues)
    _audit_author_anomalies(author, path, index, findings, author_issues)


def _audit_authors(authors, path, findings):
    if authors is not None and not isinstance(authors, list):
        findings.add("authors_not_list", path, "$.authors", str(authors))
    elif isinstance(authors, list):
        author_issues = set()
        for index, author in enumerate(authors):
            if isinstance(author, str):
                _audit_author(author, path, index, findings, author_issues)


def _audit_one_date(date, index, path, findings, reported):
    reported_invalid, reported_year, both_reported = reported
    year = date.get("year") if isinstance(date, dict) else None
    if (not reported_year and isinstance(year, int) and not isinstance(year, bool)
            and not 1000 <= year <= 9999):
        findings.add("non_four_digit_year", path, f"$.dates[{index}]", str(date))
        reported_year = True
    if not reported_invalid and not valid_date(date):
        findings.add("invalid_date", path, f"$.dates[{index}]", str(date))
        reported_invalid = True
    return reported_invalid, reported_year, both_reported or (reported_invalid and reported_year)


def _audit_date_list(dates, path, findings):
    reported = (False, False, False)
    for index, date in enumerate(dates):
        reported = _audit_one_date(date, index, path, findings, reported)
        if reported[2]:
            break


def _audit_dates(dates, path, findings):
    if dates is not None and not isinstance(dates, list):
        findings.add("dates_not_list", path, "$.dates", str(dates))
    elif isinstance(dates, list):
        _audit_date_list(dates, path, findings)


def audit_article(article: Any, path: str, findings: Findings) -> None:
    if not isinstance(article, dict):
        findings.add("article_not_object", path)
        return
    audit_text(article, path, findings)
    if not str(article.get("title") or "").strip():
        findings.add("empty_title", path)
    if not valid_content(article):
        findings.add("empty_content", path)
    _audit_authors(article.get("authors"), path, findings)
    _audit_dates(article.get("dates"), path, findings)


def load_json_member(archive: tarfile.TarFile, member: tarfile.TarInfo, path: str, findings: Findings):
    source = archive.extractfile(member)
    if source is None:
        findings.add("unreadable_file", path)
        return None
    try:
        return json.load(source)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        findings.add("invalid_json", path, value=str(exc))
        return None


def _audit_metadata_member(archive, member, relative, path, findings, metadata):
    if relative.suffix != ".metadata" or len(relative.parts) != 3:
        return False
    value = load_json_member(archive, member, path, findings)
    if value is not None:
        if not isinstance(value, dict):
            findings.add("metadata_not_object", path)
        else:
            audit_text(value, path, findings)
            metadata[relative.parent].append(relative.stem)
    return True


def _audit_article_member(archive, member, relative, path, findings, articles):
    if relative.suffix != ".json" or len(relative.parts) < 4:
        return False
    value = load_json_member(archive, member, path, findings)
    if value is not None:
        audit_article(value, path, findings)
        articles[PurePosixPath(*relative.parts[:2])].append((relative.stem, path))
    return True


def _audit_tag_member(archive, member, relative, path, findings):
    if relative.suffix != ".tags" or len(relative.parts) < 4:
        return False
    value = load_json_member(archive, member, path, findings)
    if value is not None:
        audit_text(value, path, findings)
        if not isinstance(value, list):
            findings.add("tags_not_list", path)
    return True


def _audit_snapshot_member(archive, member, findings, metadata, articles):
    if not member.isfile():
        return 0
    relative = relative_member_path(member.name)
    if relative is None:
        return 0
    path = relative.as_posix()
    _audit_metadata_member(archive, member, relative, path, findings, metadata)
    _audit_article_member(archive, member, relative, path, findings, articles)
    return int(_audit_tag_member(archive, member, relative, path, findings))


def _index_snapshot_root(root, archive_id, findings, metadata, articles, unique_doc_ids, duplicate_ids):
    publication_ids = metadata.get(root, [])
    root_articles = articles.get(root, [])
    if not publication_ids:
        for _, path in root_articles:
            findings.add("orphan_article", path)
        return 0
    if len(publication_ids) > 1:
        findings.add("multiple_metadata", root.as_posix(), value=",".join(publication_ids))
    indexed = 0
    for publication_id in publication_ids:
        for article_id, path in root_articles:
            indexed += 1
            doc_id = f"{archive_id}:{len(article_id)}:{article_id}:{publication_id}"
            previous = unique_doc_ids.setdefault(doc_id, path)
            if previous != path:
                if not duplicate_ids[doc_id]:
                    duplicate_ids[doc_id].append(previous)
                duplicate_ids[doc_id].append(path)
    return indexed


def audit_snapshot(snapshot: Path, archive_id: int, commit: str, sample_limit: int = 5) -> dict[str, Any]:
    findings = Findings(sample_limit)
    metadata: dict[PurePosixPath, list[str]] = defaultdict(list)
    articles: dict[PurePosixPath, list[tuple[str, str]]] = defaultdict(list)
    tag_files = 0
    with tarfile.open(snapshot, "r:gz") as archive:
        for member in archive.getmembers():
            tag_files += _audit_snapshot_member(archive, member, findings, metadata, articles)

    all_roots = set(metadata) | set(articles)
    indexed_documents = 0
    unique_doc_ids: dict[str, str] = {}
    duplicate_ids: dict[str, list[str]] = defaultdict(list)
    for root in sorted(all_roots):
        indexed_documents += _index_snapshot_root(root, archive_id, findings, metadata, articles,
                                                  unique_doc_ids, duplicate_ids)
    for doc_id, paths in duplicate_ids.items():
        findings.add("duplicate_doc_id", paths[-1], "doc_id", f"{doc_id}: {', '.join(paths)}")

    return {
        "archive_id": archive_id,
        "commit": commit,
        "article_files": sum(len(value) for value in articles.values()),
        "tag_files": tag_files,
        "metadata_files": sum(len(value) for value in metadata.values()),
        "indexed_documents": indexed_documents,
        "unique_doc_ids": len(unique_doc_ids),
        "overwritten_documents": indexed_documents - len(unique_doc_ids),
        "findings": dict(sorted(findings.counts.items())),
        "samples": dict(sorted(findings.samples.items())),
    }


def audit_remote(owner: str, archive_id: int, token: str, cache_dir: Path | None, sample_limit: int):
    commit = parsed_commit(owner, archive_id, token)
    snapshot = download_snapshot(owner, archive_id, commit, cache_dir)
    try:
        return audit_snapshot(snapshot, archive_id, commit, sample_limit)
    finally:
        if cache_dir is None:
            snapshot.unlink(missing_ok=True)


def _collect_remote_reports(owner, archive_ids, token, cache_dir, sample_limit, workers):
    reports = []
    failures = []
    with ThreadPoolExecutor(max_workers=min(workers, len(archive_ids))) as executor:
        futures = {
            executor.submit(audit_remote, owner, archive_id, token, cache_dir, sample_limit): archive_id
            for archive_id in archive_ids
        }
        for future in as_completed(futures):
            try:
                report = future.result()
            except Exception as exc:
                archive_id = futures[future]
                failures.append({"archive_id": archive_id, "error": str(exc)})
                print(f"archive {archive_id}: failed: {exc}", file=os.sys.stderr)
                continue
            reports.append(report)
            print(
                f"archive {report['archive_id']}: {report['indexed_documents']} documents, "
                f"{sum(report['findings'].values())} findings",
                file=os.sys.stderr,
            )
    return reports, failures


def _audit_summary(owner, reports, failures, started):
    reports.sort(key=lambda item: item["archive_id"])
    finding_totals: Counter[str] = Counter()
    for report in reports:
        finding_totals.update(report["findings"])
    return {
        "owner": owner,
        "generated_at": int(time.time()),
        "elapsed_seconds": round(time.time() - started, 3),
        "archive_count": len(reports),
        "failed_archive_count": len(failures),
        "failures": sorted(failures, key=lambda item: item["archive_id"]),
        "article_files": sum(item["article_files"] for item in reports),
        "indexed_documents": sum(item["indexed_documents"] for item in reports),
        "unique_doc_ids": sum(item["unique_doc_ids"] for item in reports),
        "overwritten_documents": sum(item["overwritten_documents"] for item in reports),
        "finding_totals": dict(sorted(finding_totals.items())),
        "archives": reports,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archives", default="all", help="all, comma-separated IDs, or ranges")
    parser.add_argument("--owner", default=os.environ.get("BHA_ARCHIVE_OWNER", "anftm"))
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--sample-limit", type=int, default=5)
    parser.add_argument("--cache-dir", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    archive_ids = parse_archives(args.archives)
    if args.workers < 1 or args.sample_limit < 0:
        parser.error("workers must be positive and sample-limit must not be negative")
    token = os.environ.get("GH_PAT") or os.environ.get("GITHUB_TOKEN", "")
    started = time.time()
    reports, failures = _collect_remote_reports(args.owner, archive_ids, token, args.cache_dir,
                                                args.sample_limit, args.workers)
    result = _audit_summary(args.owner, reports, failures, started)
    encoded = json.dumps(result, ensure_ascii=False, indent=2) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(encoded, encoding="utf-8")
    else:
        print(encoded, end="")


if __name__ == "__main__":
    main()
