#!/usr/bin/env python3
"""Download and convert one Reader Assets queue into a publishable bundle."""

import argparse
import concurrent.futures
import base64
import copy
import csv
import email.policy
import hashlib
import html
import io
import mimetypes
import json
import re
import shutil
import subprocess
import tempfile
import threading
import traceback
import time
import http.client
import urllib.error
import urllib.request
import urllib.parse
import warnings
import zipfile
import os
import posixpath
import xml.etree.ElementTree as ET
from collections.abc import Iterator
from datetime import datetime, timezone
from email.parser import BytesParser
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from pathlib import Path
from lxml import html as lxml_html

import bleach
import tinycss2
import esprima
from bleach import html5lib_shim
from bleach.css_sanitizer import CSSSanitizer
from PIL import Image, ImageSequence

try:
    from .reader_assets import (
        AUDIO_OPUS_PROFILE, EPUB_CHAPTER_BUNDLE_DIR, EPUB_CHAPTER_PROFILE, GBK_PDF_CONTRACT,
        NATIVE_MEDIA_PROFILE, SPREADSHEET_HTML_PROFILE, VIDEO_AV1_PROFILE,
        PASSWORD_RE, canonical_json, load_json, unsupported_caj_error,
        needs_epub_chapters, object_profile_path, reusable_object_key, source_password,
        validate_storage_path,
    )
except ImportError:
    from reader_assets import (
        AUDIO_OPUS_PROFILE, EPUB_CHAPTER_BUNDLE_DIR, EPUB_CHAPTER_PROFILE, GBK_PDF_CONTRACT,
        NATIVE_MEDIA_PROFILE, SPREADSHEET_HTML_PROFILE, VIDEO_AV1_PROFILE,
        PASSWORD_RE, canonical_json, load_json, unsupported_caj_error,
        needs_epub_chapters, object_profile_path, reusable_object_key, source_password,
        validate_storage_path,
    )

try:
    from . import shared
except ImportError:
    import shared

MAX_SOURCE_BYTES = 2 * 1024 * 1024 * 1024
MAX_READER_IMAGE_PIXELS = 300_000_000
MAX_READER_IMAGE_EDGE = 16_000
READER_IMAGE_LOCK = threading.Lock()
MAX_HTML_RESOURCE_BYTES = 16 * 1024 * 1024
MAX_HTML_RESOURCE_TOTAL_BYTES = 64 * 1024 * 1024
MAX_HTML_RESOURCES = 64
MAX_EPUB_MEMBERS = 10000
MAX_EPUB_EXPANDED_BYTES = 2 * 1024 * 1024 * 1024
MAX_EPUB_MEMBER_BYTES = 256 * 1024 * 1024
MAX_MHTML_RESOURCE_BYTES = 128 * 1024 * 1024
MAX_MHTML_SOURCE_BYTES = 256 * 1024 * 1024
MAX_CHM_EXPANDED_BYTES = 2 * 1024 * 1024 * 1024
HTML_TAGS = {
    "a", "abbr", "address", "article", "aside", "b", "bdi", "bdo", "blockquote", "body", "br",
    "caption", "cite", "code", "col", "colgroup", "dd", "del", "details", "dfn", "div", "dl", "dt",
    "em", "figcaption", "figure", "footer", "h1", "h2", "h3", "h4", "h5", "h6", "head", "header",
    "hgroup", "hr", "html", "i", "img", "ins", "kbd", "li", "link", "main", "mark", "meta", "nav",
    "ol", "p", "picture", "pre", "q", "rb", "rp", "rt", "rtc", "ruby", "s", "samp", "section", "small", "source",
    "span", "strong", "style", "sub", "summary", "sup", "table", "tbody", "td", "tfoot", "th", "thead",
    "time", "title", "tr", "u", "ul", "var", "wbr",
}
GLOBAL_HTML_ATTRIBUTES = {"class", "dir", "id", "lang", "title"}
TAG_HTML_ATTRIBUTES = {
    "a": {"href", "name"}, "col": {"span", "width"}, "colgroup": {"span", "width"},
    "img": {"alt", "height", "src", "width"}, "link": {"href", "media", "rel", "type"},
    "meta": {"charset"}, "source": {"src", "type"}, "td": {"colspan", "rowspan"},
    "th": {"colspan", "rowspan", "scope"}, "time": {"datetime"},
}
CSS_SANITIZER = CSSSanitizer()
SVG_TAGS = {
    "circle", "clippath", "defs", "desc", "ellipse", "g", "image", "line", "lineargradient",
    "mask", "path", "pattern", "polygon", "polyline", "radialgradient", "rect", "stop", "svg",
    "symbol", "text", "title", "tspan", "use",
}
CJK_RE = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff]")
OLE_SIGNATURE = bytes.fromhex("d0cf11e0a1b11ae1")
MIN_PAGE_CONTENT_RATIO = 0.0005
COMMAND_TIMEOUT_SECONDS = int(os.environ.get("READER_CONVERSION_COMMAND_TIMEOUT", "120"))
SPREADSHEET_RENDER_COMMAND_TIMEOUT_SECONDS = max(
    1800, int(os.environ.get("READER_SPREADSHEET_RENDER_TIMEOUT", str(COMMAND_TIMEOUT_SECONDS)))
)
SPREADSHEET_FULL_PAGE_MAX_PIXELS = 24_000_000
SPREADSHEET_FULL_PAGE_MAX_EDGE = 16_000
EPUB_COMMAND_TIMEOUT_SECONDS = max(1800, int(os.environ.get(
    "READER_EPUB_COMMAND_TIMEOUT", str(COMMAND_TIMEOUT_SECONDS),
)))
CHM_COMMAND_TIMEOUT_SECONDS = max(900, int(os.environ.get(
    "READER_CHM_COMMAND_TIMEOUT", str(COMMAND_TIMEOUT_SECONDS),
)))
MEDIA_COMMAND_TIMEOUT_SECONDS = int(os.environ.get(
    "READER_MEDIA_COMMAND_TIMEOUT", str(max(7200, COMMAND_TIMEOUT_SECONDS)),
))
POSTSCRIPT_COMMAND_TIMEOUT_SECONDS = int(os.environ.get(
    "READER_POSTSCRIPT_COMMAND_TIMEOUT", str(max(600, COMMAND_TIMEOUT_SECONDS)),
))
CONVERSION_WORKERS = max(1, int(os.environ.get("READER_CONVERSION_WORKERS", "1")))
READER_ASSETS_REPO = os.environ.get("READER_ASSETS_REPO", "vomebook/Reader-Assets")
CAJ2PDF_DIR = Path(os.environ.get("CAJ2PDF_DIR", "/opt/caj2pdf"))
ARTIFACT_LOCKS = {}
ARTIFACT_LOCKS_GUARD = threading.Lock()


def _validate_pinned_response(response, exact_bytes: int | None, offset: int) -> None:
    if exact_bytes is not None and (response.status not in (200, 206)
                                    or (response.status == 200 and response.headers.get("Content-Range"))
                                    or response.headers.get("Content-Encoding", "identity").lower() != "identity"):
        raise RuntimeError("expected an unencoded full or resumed pinned source response")


def _validate_content_range(response, target: Path, offset: int):
    content_range = response.headers.get("Content-Range", "")
    match = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+|\*)", content_range)
    if not match or int(match.group(1)) != offset:
        target.unlink(missing_ok=True)
        raise http.client.IncompleteRead(b"invalid Content-Range")
    return match


def _validate_resumed_pin(match, target: Path, exact_bytes: int | None) -> None:
    if exact_bytes is None:
        return
    if (int(match.group(2)) != exact_bytes - 1
            or match.group(3) != str(exact_bytes)):
        target.unlink(missing_ok=True)
        raise RuntimeError("resumed source range differs from pinned byte count")


def _stream_source_response(response, output, size: int, digest, max_bytes: int,
                           exact_bytes: int | None) -> int:
    while True:
        # Probe one byte past the pin to detect overflow rather than
        # silently accepting a truncated response.
        read_size = (1024 * 1024 if exact_bytes is None else
                     min(1024 * 1024, exact_bytes - size + 1))
        chunk = response.read(read_size)
        if not chunk:
            break
        size += len(chunk)
        if exact_bytes is not None and size > exact_bytes:
            raise RuntimeError("download exceeds pinned byte count")
        if size > max_bytes:
            raise RuntimeError("download exceeds size limit")
        digest.update(chunk)
        output.write(chunk)
    return size


def _write_source_response(response, target: Path, offset: int, digest, max_bytes: int,
                           exact_bytes: int | None = None) -> int:
    resumed = bool(offset and response.status == 206)
    _validate_pinned_response(response, exact_bytes, offset)
    if not offset and response.status == 206:
        raise http.client.IncompleteRead(b"unexpected partial response")
    if resumed:
        match = _validate_content_range(response, target, offset)
        _validate_resumed_pin(match, target, exact_bytes)
        with target.open("rb") as existing:
            while chunk := existing.read(1024 * 1024):
                digest.update(chunk)
    size = offset if resumed else 0
    with target.open("ab" if resumed else "wb") as output:
        size = _stream_source_response(
            response, output, size, digest, max_bytes, exact_bytes)
    if exact_bytes is not None and size != exact_bytes:
        raise RuntimeError("download is shorter than pinned byte count")
    return size


def _download_retry_delay(error: urllib.error.HTTPError, attempt: int) -> int:
    if error.code not in {408, 425, 429, 500, 502, 503, 504}:
        return attempt + 1
    retry_after = error.headers.get("Retry-After") if error.headers else None
    if not retry_after:
        details = error.read(8192).decode("utf-8", "replace")
        match = re.search(r"\bretry\s+after\s+(\d+(?:\.\d+)?)\s+seconds\b", details, re.I)
        return max(1, min(300, int(float(match.group(1))))) if match else min(120, 2 ** attempt)
    try:
        return max(1, min(300, int(float(retry_after))))
    except (TypeError, ValueError, OverflowError):
        try:
            parsed = parsedate_to_datetime(retry_after)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return max(1, min(300, int((parsed - datetime.now(timezone.utc)).total_seconds())))
        except (TypeError, ValueError, OverflowError):
            return attempt + 1


def _download_offset(target: Path, exact_bytes: int | None) -> int:
    offset = target.stat().st_size if target.exists() else 0
    if exact_bytes is not None:
        if offset > exact_bytes:
            raise RuntimeError("cached source exceeds pinned byte count")
        if offset == exact_bytes:
            # A failed transfer may have written exactly this much before
            # EOF was confirmed. Start fresh, not with a Range past EOF.
            target.unlink()
            offset = 0
    return offset


def download_source(url: str, target: Path, *, max_bytes: int = MAX_SOURCE_BYTES,
                    exact_bytes: int | None = None) -> tuple[str, int]:
    if exact_bytes is not None and (type(exact_bytes) is not int or not 0 < exact_bytes <= max_bytes):
        raise ValueError("invalid pinned source byte count")
    # HF resolve URLs can briefly return 404 while a dataset revision is
    # propagating. Do not resume a stale partial file after that response.
    for attempt in range(5):
        delay = attempt + 1
        offset = _download_offset(target, exact_bytes)
        headers = {"User-Agent": "VoiceOfML-Reader-Assets/1.0"}
        if offset:
            headers["Range"] = f"bytes={offset}-"
        request = urllib.request.Request(url, headers=headers)
        digest = hashlib.sha256()
        try:
            with urllib.request.urlopen(request, timeout=180) as response:
                size = _write_source_response(
                    response, target, offset, digest, max_bytes, exact_bytes)
            return digest.hexdigest(), size
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                target.unlink(missing_ok=True)
            elif exc.code not in {408, 425, 429} and exc.code < 500:
                raise
            error = exc
            delay = _download_retry_delay(exc, attempt)
        except (urllib.error.URLError, TimeoutError, ConnectionError, http.client.IncompleteRead) as exc:
            error = exc
        if attempt == 4:
            raise error
        time.sleep(delay)
    raise RuntimeError("source download retry limit reached")


class _HTMLCharsetProbe(HTMLParser):
    def __init__(self):
        super().__init__()
        self.charset = None

    def handle_starttag(self, tag, attrs):
        if tag != "meta" or self.charset:
            return
        attrs = dict(attrs)
        self.charset = (attrs.get("charset") or "").strip() or None
        if self.charset is None and (attrs.get("http-equiv") or "").strip().lower() == "content-type":
            match = re.search(r"\bcharset\s*=\s*[\"']?\s*([A-Za-z0-9._:-]+)", attrs.get("content") or "", re.I)
            if match:
                self.charset = match[1]


def decode_html_source(source: Path) -> str:
    return decode_html_bytes(source.read_bytes())


def decode_html_bytes(data: bytes, mime_charset: str | None = None) -> str:
    """Prefer a BOM, then MIME and HTML declarations, before guessing."""
    if data.startswith(b"\xef\xbb\xbf"):
        return data.decode("utf-8-sig", errors="replace")
    if data.startswith((b"\xff\xfe", b"\xfe\xff")):
        return data.decode("utf-16", errors="replace")

    probe = _HTMLCharsetProbe()
    probe.feed(data[:8192].decode("latin-1"))
    aliases = {
        "gb2312": "gb18030", "gb-2312": "gb18030", "gb-2312-80": "gb18030",
        "gb2312-80": "gb18030", "gbk": "gb18030",
        "x-gbk": "gb18030", "x-sjis": "shift-jis", "windows-31j": "shift-jis",
        "ks-c-5601-1987": "euc-kr", "euc-cn": "gb18030", "x-euc-tw": "big5",
    }
    labels = [label.strip().lower().replace("_", "-") for label in (mime_charset, probe.charset) if label]
    declared = [aliases.get(label, label) for label in labels if label]
    for encoding in dict.fromkeys((*declared, "utf-8")):
        try:
            text = data.decode(encoding)
        except (LookupError, UnicodeError):
            continue
        if "\x00" not in text:
            return text
    return _decode_legacy_html(data, declared)


def _decode_legacy_html(data: bytes, declared: list[str]) -> str:
    candidates = (*declared, "gb18030", "big5", "shift-jis", "euc-kr", "latin-1")
    best_text, best_score = "", float("-inf")
    for encoding in dict.fromkeys(candidates):
        try:
            text = data.decode(encoding, errors="replace")
        except (LookupError, UnicodeError):
            continue
        replacement = text.count("\ufffd")
        controls = len(re.findall(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]", text))
        readable = len(re.findall(r"[\u3400-\u9fff\u3040-\u30ff\uac00-\ud7af\u0400-\u04ffA-Za-z0-9]", text))
        score = readable - replacement * 80 - controls * 20
        if encoding in declared:
            score += 20
        if score > best_score:
            best_text, best_score = text, score
    return best_text


def expand_document_writes(document: str) -> tuple[str, bool]:
    """Extract top-level literal writes without executing or retaining script code."""
    if "document" not in document or "write" not in document:
        return document, False
    try:
        tree = esprima.parseScript(document)
    except (esprima.Error, RecursionError):
        return document, False

    def literal(node):
        if node.type == "Literal" and isinstance(node.value, str):
            return node.value
        if node.type == "BinaryExpression" and node.operator == "+":
            left, right = literal(node.left), literal(node.right)
            if left is not None and right is not None:
                return left + right
        return None

    def write_text(statement):
        if statement.type != "ExpressionStatement":
            return None
        call = statement.expression
        if call.type != "CallExpression":
            return None
        callee = call.callee
        if (callee.type != "MemberExpression" or callee.computed
                or callee.object.type != "Identifier" or callee.object.name != "document"):
            return None
        suffix = {"write": "", "writeln": "\n"}.get(callee.property.name)
        if suffix is None:
            return None
        values = [literal(argument) for argument in call.arguments]
        if values and all(value is not None for value in values):
            return "".join(values) + suffix
        return None

    output = [text for statement in tree.body if (text := write_text(statement)) is not None]
    return ("".join(output), True) if output else (document, False)


def drop_html_scripts(document: str, *, web_typography: bool = False) -> str:
    # Bleach strips the tags but not the contents. Parse inertly before looking
    # for resources, and preserve text following each removed node.
    if not re.search(r"<script\b", document, re.I):
        return document
    # Use Bleach's HTML5 parser without the tag-stripping shim so script nodes
    # are still present. Unlike an XML parser, it handles <script/> as HTML.
    root = html5lib_shim.HTMLParser(namespaceHTMLElements=False).parse(document)
    script_tags = {"script", "{http://www.w3.org/2000/svg}script"}
    removed = False
    for parent in root.iter():
        previous = None
        for child in list(parent):
            if child.tag not in script_tags:
                previous = child
                continue
            if child.tail:
                if previous is None:
                    parent.text = (parent.text or "") + child.tail
                else:
                    previous.tail = (previous.tail or "") + child.tail
            parent.remove(child)
            removed = True
    if not removed:
        return document
    if web_typography:
        preserve_pre_newlines(root)
    serializer = html5lib_shim.HTMLSerializer(
        quote_attr_values="always", escape_lt_in_attrs=True, omit_optional_tags=False,
    )
    return serializer.render(html5lib_shim.getTreeWalker("etree")(root))


def _safe_web_resource_path(path: str, root_path: str) -> bool:
    relative = urllib.parse.unquote(path[len(root_path):])
    if '\\' in relative or '%' in relative or any(ord(ch) < 32 for ch in relative):
        return False
    return not any(part in {'.', '..', ''} for part in relative.split('/'))


def inline_html_resources(source: Path, source_url: str, work: Path, *, web_typography: bool = False) -> Path:
    """Inline safe same-tree images and stylesheets before the HTML is published."""
    text = drop_html_scripts(decode_html_source(source), web_typography=web_typography)
    base = source_url.rsplit("/", 1)[0] + "/"
    root = urllib.parse.urlsplit(base)
    root_path = root.path.rstrip("/") + "/"
    total = 0
    count = 0
    cache = {}

    def same_tree_resource(raw: str):
        raw = html.unescape(raw).strip()
        if not raw or raw.startswith(("#", "data:", "mailto:", "javascript:")):
            return None
        parsed = urllib.parse.urlsplit(urllib.parse.urljoin(base, raw))
        if (parsed.scheme != "https" or parsed.netloc != root.netloc or parsed.query or
                not parsed.path.startswith(root_path) or parsed.path == root_path):
            return None
        return parsed

    def download_inline_resource(parsed, path: str, mime: str):
        nonlocal total, count
        target = work / "html-resources" / str(count)
        target.parent.mkdir(parents=True, exist_ok=True)
        try:
            digest, size = download_source(
                urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path, "", "")),
                target, max_bytes=MAX_HTML_RESOURCE_BYTES,
            )
        except Exception:
            target.unlink(missing_ok=True)
            return None
        if size > MAX_HTML_RESOURCE_BYTES or total + size > MAX_HTML_RESOURCE_TOTAL_BYTES:
            target.unlink(missing_ok=True)
            return None
        data = target.read_bytes()
        total += size
        count += 1
        encoded = f"data:{mime};base64,{base64.b64encode(data).decode('ascii')}"
        cache[path] = encoded
        return encoded

    def load_resource(raw: str, allowed: set[str]):
        parsed = same_tree_resource(raw)
        if parsed is None:
            return None
        path = parsed.path
        if web_typography and not _safe_web_resource_path(path, root_path):
            return None
        suffix = Path(path).suffix.lower()
        mime = mimetypes.guess_type(path)[0] or ""
        if suffix not in allowed and mime not in allowed:
            return None
        if path in cache:
            return cache[path]
        if count >= MAX_HTML_RESOURCES:
            return None
        return download_inline_resource(parsed, path, mime)

    image_types = {"image/gif", "image/jpeg", "image/png", "image/webp", ".gif", ".jpg", ".jpeg", ".png", ".webp"}

    def web_image_source(img):
        src = img.get("src", "")
        try:
            if safe_embedded_url("src", src, allow_relative=False):
                return None
            encoded = load_resource(src, image_types)
            if not encoded and img.get("data-src"):
                encoded = load_resource(img.get("data-src"), image_types)
        except ValueError:
            return None
        return encoded

    def web_stylesheet(node):
        rel = node.get("rel", "").lower().split()
        if "stylesheet" not in rel or node.get("media", "all").lower() not in {"all", "screen", ""}:
            return
        try:
            data = load_resource(node.get("href", ""), {"text/css", ".css"})
        except ValueError:
            data = None
        if not data:
            return
        css = base64.b64decode(data.partition(",")[2])
        # CSS sanitizer later filters declarations; do not let an
        # HTML end tag in a downloaded stylesheet escape serialization.
        node.tag, node.text = "style", sanitize_css(decode_html_bytes(css))
        if "<" in node.text:
            node.text = ""
        node.attrib.clear()

    if web_typography:
        # Resolve only actual elements; old save-as HTML often uses unquoted
        # attributes. Restrict resolution to the pinned source directory even
        # if the document supplies its own <base> or a lazy image fallback.
        doc = html5lib_shim.HTMLParser(namespaceHTMLElements=False).parse(text)
        for img in doc.iter("img"):
            encoded = web_image_source(img)
            if encoded:
                img.set("src", encoded)
        for node in doc.iter("link"):
            web_stylesheet(node)
        preserve_pre_newlines(doc)
        serializer = html5lib_shim.HTMLSerializer(
            quote_attr_values="always", escape_lt_in_attrs=True, omit_optional_tags=False,
        )
        text = serializer.render(html5lib_shim.getTreeWalker("etree")(doc))
        output = work / "inlined.html"
        output.write_text(sanitize_web_html(text), encoding="utf-8")
        return output

    def image(match):
        value = match.group(2)
        encoded = load_resource(value, image_types)
        return match.group(1) + (encoded or value) + match.group(3)

    text = re.sub(r"(\b(?:src|data-src)\s*=\s*[\"'])([^\"']+)([\"'])", image, text, flags=re.IGNORECASE)

    # Replace local stylesheet links with their downloaded, resource-checked CSS.
    def stylesheet_tag(match):
        value = match.group(2)
        raw = html.unescape(value).strip()
        parsed = urllib.parse.urlsplit(urllib.parse.urljoin(base, raw))
        if parsed.path not in cache:
            load_resource(raw, {"text/css", ".css"})
        css_data = cache.get(parsed.path)
        if not css_data:
            return ""
        try:
            css = base64.b64decode(css_data.split(",", 1)[1]).decode("utf-8", "replace")
        except Exception:
            return ""
        css = re.sub(r"@import[^;]+;|url\s*\([^)]*\)", "", css, flags=re.IGNORECASE)
        return f"<style>{css}</style>"

    text = re.sub(r"<link\b[^>]*\brel\s*=\s*[\"']stylesheet[\"'][^>]*\bhref\s*=\s*([\"'])([^\"']+)\1[^>]*>\s*", stylesheet_tag, text, flags=re.IGNORECASE)
    text = re.sub(r"<link\b[^>]*\bhref\s*=\s*([\"'])([^\"']+)\1[^>]*\brel\s*=\s*[\"']stylesheet[\"'][^>]*>\s*", stylesheet_tag, text, flags=re.IGNORECASE)
    text = sanitize_html(text, normalize_utf8=True)
    output = work / "inlined.html"
    output.write_text(text, encoding="utf-8")
    return output


def inline_local_html_resources(document: str, root: Path, base: Path, *, allow_relative: bool = False) -> str:
    """Inline local images and stylesheets before sanitizing a generated HTML file."""
    cache = {}

    def resolve_resource(raw: str) -> Path | None:
        value = urllib.parse.unquote(raw)
        path = (base / value).resolve()
        root_path = root.resolve()
        try:
            relative = path.relative_to(root_path)
        except ValueError:
            return None
        if path.is_file():
            return path
        current = root_path
        for part in relative.parts:
            try:
                matches = [child for child in current.iterdir() if child.name.casefold() == part.casefold()]
            except OSError:
                return None
            if len(matches) != 1:
                return None
            current = matches[0]
        return current if current.is_file() else None

    def script_body(match):
        expanded, was_static = expand_document_writes(match.group(1))
        return expanded if was_static else ""

    # Bleach's strip mode removes a script element but may keep its text. Drop
    # dynamic script bodies entirely, while retaining safe HTML produced by
    # literal document.write calls.
    document = re.sub(
        r"<script\b[^>]*>(.*?)</script\s*>", script_body, document,
        flags=re.IGNORECASE | re.DOTALL,
    )

    def resource(raw: str, *, css: bool = False) -> str | None:
        value = html.unescape(raw).strip().split("#", 1)[0]
        if not value or re.match(r"^(?:data:|https?:|//|#|javascript:)", value, re.IGNORECASE):
            return None
        path = resolve_resource(value)
        if path is None:
            return None
        try:
            if path.stat().st_size > MAX_HTML_RESOURCE_BYTES:
                return None
        except OSError:
            return None
        key = str(path)
        if key not in cache:
            data = path.read_bytes()
            if css:
                cache[key] = f"<style>{sanitize_css(data.decode('utf-8', 'replace'))}</style>"
            else:
                mime = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
                if mime not in {"image/gif", "image/jpeg", "image/png", "image/webp", "image/svg+xml"}:
                    return None
                cache[key] = f"data:{mime};base64,{base64.b64encode(data).decode('ascii')}"
        return cache[key]

    def image(match):
        value = resource(match.group(2))
        return match.group(1) + (value or match.group(2)) + match.group(3)

    document = re.sub(r"(\b(?:src|data-src|poster)\s*=\s*[\"'])([^\"']+)([\"'])", image, document, flags=re.IGNORECASE)

    def stylesheet(match):
        value = resource(match.group(2), css=True)
        return value or ""

    document = re.sub(
        r"<link\b[^>]*\brel\s*=\s*[\"']stylesheet[\"'][^>]*\bhref\s*=\s*([\"'])([^\"']+)\1[^>]*>\s*",
        stylesheet, document, flags=re.IGNORECASE,
    )
    return sanitize_html(document, allow_relative=allow_relative)


def download_existing(url: str, target: Path, expected_sha256: str) -> None:
    temporary = target.with_name(f".{target.name}.download")
    try:
        digest, _ = download_source(url, temporary)
        if digest != expected_sha256:
            raise RuntimeError("reusable reader artifact digest mismatch")
        temporary.replace(target)
    finally:
        temporary.unlink(missing_ok=True)


def is_remote_not_found(error: Exception) -> bool:
    """Whether a reusable dataset object disappeared and can be rebuilt."""
    status = getattr(error, "code", None)
    response = getattr(error, "response", None)
    if status in {404, 410, "404", "410"}:
        return True
    if isinstance(response, dict):
        if response.get("status_code") in {404, 410}:
            return True
        if response.get("Error", {}).get("Code") in {"404", "410", "NotFound", "NoSuchKey"}:
            return True
        if response.get("ResponseMetadata", {}).get("HTTPStatusCode") in {404, 410}:
            return True
    return False


def file_sha256(path: Path) -> str:
    return shared.hash_file(path)[0]


def artifact_lock(path: Path) -> threading.Lock:
    with ARTIFACT_LOCKS_GUARD:
        return ARTIFACT_LOCKS.setdefault(str(path), threading.Lock())


class ReaderConversionTimeout(RuntimeError):
    pass


class ReaderConversionCommandError(RuntimeError):
    pass


class UnsupportedCajSource(RuntimeError):
    """The pinned open-source CAJ converter cannot render this container."""


def conversion_error_class(exc: Exception) -> str:
    if isinstance(exc, ReaderConversionTimeout):
        return "conversion-timeout"
    if isinstance(exc, ReaderConversionCommandError):
        return "conversion-command-failed"
    if isinstance(exc, (urllib.error.URLError, TimeoutError, ConnectionError, http.client.IncompleteRead)):
        return "source-download-failed"
    return type(exc).__name__


def run_checked(command: list[str], *, timeout_seconds: int | None = None, cwd: Path | None = None) -> None:
    timeout_seconds = COMMAND_TIMEOUT_SECONDS if timeout_seconds is None else timeout_seconds
    try:
        result = subprocess.run(
            command, capture_output=True, text=True, timeout=timeout_seconds, cwd=cwd,
            env={key: value for key, value in os.environ.items() if key not in {
                "HF_TOKEN", "PAGES_TOKEN", "GH_PAT", "READER_CONVERSION_PASSWORD",
            }},
        )
    except subprocess.TimeoutExpired as exc:
        raise ReaderConversionTimeout(f"conversion command timed out: {Path(command[0]).name}") from exc
    if result.returncode:
        detail = result.stderr.strip().replace("\n", " ")[-500:]
        raise ReaderConversionCommandError(f"conversion command failed: {Path(command[0]).name}: {detail}")


def command_output(command: list[str], *, timeout_seconds: int | None = None) -> str:
    timeout_seconds = COMMAND_TIMEOUT_SECONDS if timeout_seconds is None else timeout_seconds
    try:
        result = subprocess.run(
            command, capture_output=True, text=True, timeout=timeout_seconds,
            env={key: value for key, value in os.environ.items() if key not in {
                "HF_TOKEN", "PAGES_TOKEN", "GH_PAT", "READER_CONVERSION_PASSWORD",
            }},
        )
    except subprocess.TimeoutExpired as exc:
        raise ReaderConversionTimeout(f"validation command timed out: {Path(command[0]).name}") from exc
    if result.returncode:
        raise ReaderConversionCommandError(f"validation command failed: {Path(command[0]).name}: {result.stderr[-500:]}")
    return result.stdout


def media_probe(path: Path) -> dict:
    try:
        return json.loads(command_output([
            "ffprobe", "-v", "error", "-show_format", "-show_streams",
            "-print_format", "json", str(path),
        ]))
    except (json.JSONDecodeError, TypeError) as exc:
        raise RuntimeError("media probe returned invalid data") from exc


def source_media_mode(path: Path) -> str:
    probe = media_probe(path)
    streams = probe.get("streams") if isinstance(probe, dict) else None
    if not isinstance(streams, list):
        raise RuntimeError("source media has no stream metadata")
    if any(stream.get("codec_type") == "video" for stream in streams):
        return "video"
    if any(stream.get("codec_type") == "audio" for stream in streams):
        return "audio"
    raise RuntimeError("source media has no audio or video stream")


def _media_metadata(path: Path, label: str) -> tuple[list, dict]:
    probe = media_probe(path)
    streams = probe.get("streams") if isinstance(probe, dict) else None
    media_format = probe.get("format") if isinstance(probe, dict) else None
    if not isinstance(streams, list) or not isinstance(media_format, dict):
        raise RuntimeError(f"{label} has no stream metadata")
    return streams, media_format


def _validate_media_duration(media_format: dict, label: str) -> None:
    try:
        duration = float(media_format.get("duration") or 0)
    except (TypeError, ValueError) as exc:
        raise RuntimeError(f"{label} has invalid duration") from exc
    if not 0 < duration <= 24 * 60 * 60:
        raise RuntimeError(f"{label} duration is outside limits")


def _av_streams(streams: list, *, ignore_attached_pictures: bool = False) -> tuple[list, list]:
    audio = [stream for stream in streams if stream.get("codec_type") == "audio"]
    video = [stream for stream in streams if stream.get("codec_type") == "video"
             and (not ignore_attached_pictures or not stream.get("disposition", {}).get("attached_pic"))]
    return audio, video


def _media_format_names(media_format: dict) -> set[str]:
    return set(str(media_format.get("format_name") or "").split(","))


def _validate_transcoded_video(video: dict, audio: list, format_names: set[str]) -> None:
    width, height = int(video.get("width") or 0), int(video.get("height") or 0)
    if (video.get("codec_name") != "av1" or video.get("pix_fmt") != "yuv420p"
            or "mp4" not in format_names
            or not 0 < width <= 1920 or not 0 < height <= 1080
            or (audio and audio[0].get("codec_name") != "aac")):
        raise RuntimeError("conversion output is not compatible AV1/AAC MP4 video")


def validate_media_output(path: Path, reader_mode: str) -> None:
    streams, media_format = _media_metadata(path, "media output")
    _validate_media_duration(media_format, "media output")
    audio, video = _av_streams(streams)
    unexpected = [stream for stream in streams if stream.get("codec_type") not in {"audio", "video"}]
    format_names = _media_format_names(media_format)
    if unexpected:
        raise RuntimeError("media output contains unsupported streams")
    if reader_mode == "audio":
        if len(audio) != 1 or video or audio[0].get("codec_name") != "opus" or "webm" not in format_names:
            raise RuntimeError("conversion output is not compatible Opus WebM audio")
        return
    if reader_mode != "video" or len(video) != 1 or len(audio) > 1:
        raise RuntimeError("conversion output has invalid video streams")
    _validate_transcoded_video(video[0], audio, format_names)


def _native_audio_compatible(extension: str, codec: str, format_names: set[str]) -> bool:
    if extension == "wav":
        return "wav" in format_names and codec.startswith("pcm_")
    return codec == {"mp3": "mp3", "mpga": "mp3", "flac": "flac", "m4a": "aac"}.get(extension)


def browser_native_media(path: Path, extension: str, reader_mode: str) -> bool:
    streams, media_format = _media_metadata(path, "source media")
    format_names = _media_format_names(media_format)
    audio, video = _av_streams(streams, ignore_attached_pictures=True)
    if reader_mode == "audio":
        if not audio or video:
            raise RuntimeError("native audio asset has invalid streams")
        codec = str(audio[0].get("codec_name") or "")
        return _native_audio_compatible(extension, codec, format_names)
    if reader_mode != "video" or len(video) != 1 or len(audio) > 1:
        raise RuntimeError("native video asset has invalid streams")
    return (video[0].get("codec_name") == "h264" and video[0].get("pix_fmt") == "yuv420p"
            and (not audio or audio[0].get("codec_name") == "aac")
            and bool(format_names.intersection({"mov", "mp4", "m4a", "3gp", "3g2", "mj2"})))


def prepare_native_media_item(item: dict, source: Path) -> dict:
    if item.get("profile") != NATIVE_MEDIA_PROFILE:
        return item
    if browser_native_media(source, item["extension"], item["reader_mode"]):
        return item
    prepared = dict(item)
    if item["reader_mode"] == "audio":
        prepared.update(profile=AUDIO_OPUS_PROFILE, output_name="audio.webm", transcode_media=True)
    else:
        prepared.update(profile=VIDEO_AV1_PROFILE, output_name="video.mp4", transcode_media=True)
    return prepared


def validate_native_media_output(path: Path, reader_mode: str) -> None:
    streams, media_format = _media_metadata(path, "native media output")
    _validate_media_duration(media_format, "native media output")
    audio, video = _av_streams(streams, ignore_attached_pictures=True)
    if reader_mode == "audio" and (not audio or video):
        raise RuntimeError("native audio output has invalid streams")
    if reader_mode == "video" and (len(video) != 1 or len(audio) > 1):
        raise RuntimeError("native video output has invalid streams")


def embedded_pdf_fonts(path: Path) -> list[str]:
    fonts = command_output(["pdffonts", str(path)]).splitlines()[2:]
    return [line for line in fonts if len(line.split()) >= 6 and line.split()[-5].lower() == "yes"]


def outline_pdf_fonts(path: Path, work: Path) -> None:
    rewritten = work / "outlined-fonts.pdf"
    run_checked([
        "gs", "-dBATCH", "-dNOPAUSE", "-sDEVICE=pdfwrite", "-dCompatibilityLevel=1.7",
        "-dNoOutputFonts=true",
        f"-sOutputFile={rewritten}", str(path),
    ])
    if not rewritten.is_file():
        raise RuntimeError("Ghostscript produced no PDF")
    shutil.move(rewritten, path)


def convert_tiff(source: Path, target: Path, work: Path) -> None:
    pages = work / "tiff-pages"
    pages.mkdir()
    outputs = []
    with Image.open(source) as image:
        for index, frame in enumerate(ImageSequence.Iterator(image), start=1):
            output = pages / f"{index:08d}.pdf"
            converted = frame.copy().convert("RGB")
            converted.save(output, "PDF", resolution=150.0)
            converted.close()
            outputs.append(output)
    if not outputs:
        raise RuntimeError("TIFF has no frames")
    if len(outputs) == 1:
        shutil.move(outputs[0], target)
    else:
        run_checked(["pdfunite", *(str(output) for output in outputs), str(target)])


def _mhtml_join(root: str, value: str) -> str:
    root, value = root.replace("\\", "/"), value.replace("\\", "/")
    root = re.sub(r"^file://([A-Za-z]:/)", r"file:///\1", root)
    if re.match(r"^[A-Za-z]:/", root):
        root = "file:///" + root
    try:
        return urllib.parse.urljoin(root, value)
    except ValueError:
        return ""


def _mhtml_resources(parts, html_part, base: str) -> dict[str, str]:
    resources = {}
    resource_bytes = 0
    for part in parts:
        if part is html_part or part.is_multipart():
            continue
        data = part.get_payload(decode=True)
        if not data:
            continue
        resource_bytes += len(data)
        if resource_bytes > MAX_MHTML_RESOURCE_BYTES:
            raise RuntimeError("MHTML embedded resources exceed size limit")
        encoded = f"data:{part.get_content_type()};base64,{base64.b64encode(data).decode('ascii')}"
        location = str(part.get("Content-Location") or "")
        content_id = str(part.get("Content-ID") or "").strip("<>")
        if location:
            resources[location] = encoded
            joined = _mhtml_join(base, location)
            if joined:
                resources[joined] = encoded
        if content_id:
            resources[f"cid:{content_id}"] = encoded
    return resources


def _mhtml_start_part(message):
    start = message.get_param('start')
    if not start:
        return None
    # A saved page can contain multiple HTML parts. RFC 2387 uses
    # Content-ID (not MIME order) to identify an explicit root.
    root_id = start.strip().strip('<>')
    roots = [part for part in message.iter_parts()
             if root_id and str(part.get('Content-ID') or '').strip().strip('<>') == root_id]
    if len(roots) != 1 or roots[0].get_content_type() != 'text/html':
        raise ValueError('MHTML related start does not identify a unique HTML body')
    return roots[0]


def _mhtml_root_part(message, parts, web_typography: bool):
    html_part = next((part for part in parts if part.get_content_type() == "text/html"), None)
    if web_typography and message.get_content_type() == 'multipart/related':
        selected = _mhtml_start_part(message)
        if selected is not None:
            html_part = selected
    if html_part is None:
        raise RuntimeError("CHM MHTML has no HTML body")
    return html_part


def _inline_mhtml_resources(document: str, base: str, resources: dict[str, str]) -> str:
    def inline_resource(match):
        value = html.unescape(match.group(2)).strip()
        replacement = resources.get(value) or resources.get(_mhtml_join(base, value))
        return match.group(1) + (replacement or value) + match.group(3)

    return re.sub(
        r"(\b(?:src|href|poster)\s*=\s*[\"'])([^\"']+)([\"'])",
        inline_resource,
        document,
        flags=re.IGNORECASE,
    )


def mhtml_to_html(source: Path, target: Path, *, web_typography: bool = False) -> None:
    message = BytesParser(policy=email.policy.default).parsebytes(source.read_bytes())
    parts = list(message.walk()) if message.is_multipart() else [message]
    html_part = _mhtml_root_part(message, parts, web_typography)
    payload = html_part.get_payload(decode=True) or b""
    document = drop_html_scripts(decode_html_bytes(payload, html_part.get_content_charset()),
                                 web_typography=web_typography)
    base = str(html_part.get("Content-Location") or "")
    resources = _mhtml_resources(parts, html_part, base)
    document = _inline_mhtml_resources(document, base, resources)
    document = (sanitize_web_html(document) if web_typography
                else sanitize_chm_html(document, normalize_utf8=True))
    target.write_text(document, encoding="utf-8")


def css_token_has_external_url(token) -> bool:
    if token.type == "url":
        value = token.value
    elif token.type == "function" and token.name.lower() == "url":
        value = tinycss2.serialize(token.arguments).strip(" \t\r\n\"'")
    else:
        children = getattr(token, "arguments", None) or getattr(token, "content", None) or []
        return any(css_token_has_external_url(child) for child in children)
    normalized = re.sub(r"[\x00-\x20]+", "", value).lower()
    parsed = urllib.parse.urlsplit(normalized)
    return bool(parsed.scheme or parsed.netloc or normalized.startswith("//"))


def sanitize_css_declarations(document: str) -> str:
    sanitized = CSS_SANITIZER.sanitize_css(document)
    declarations = []
    for declaration in tinycss2.parse_declaration_list(sanitized, skip_comments=True, skip_whitespace=True):
        if declaration.type == "declaration" and not any(css_token_has_external_url(token) for token in declaration.value):
            declarations.append(declaration)
    return tinycss2.serialize(declarations)


def sanitize_css(document: str) -> str:
    output = []
    for rule in tinycss2.parse_stylesheet(document, skip_comments=True, skip_whitespace=True):
        if rule.type != "qualified-rule":
            continue
        selector = tinycss2.serialize(rule.prelude).strip()
        declarations = sanitize_css_declarations(tinycss2.serialize(rule.content))
        declarations = re.sub(r"\bexpression\s*\([^)]*\)", "", declarations, flags=re.IGNORECASE)
        if selector and declarations.strip():
            output.append(f"{selector}{{{declarations}}}")
    return "".join(output)


def safe_embedded_url(name: str, value: str, *, allow_relative: bool) -> bool:
    value = html.unescape(value).strip()
    normalized = re.sub(r"[\x00-\x20]+", "", value).lower()
    if name == "src" and re.match(r"^data:image/(?:gif|jpeg|png|webp);base64,", normalized):
        return True
    if name == "href" and normalized.startswith("#"):
        return True
    parsed = urllib.parse.urlsplit(normalized)
    return allow_relative and not parsed.scheme and not parsed.netloc and not normalized.startswith("//")


def normalize_html_numeric_references(document: str) -> str:
    # HTML accepts numeric references without a semicolon; Bleach otherwise
    # escapes the ampersand and turns a source space into visible entity text.
    return re.sub(r"&#[xX][0-9a-fA-F]+(?![0-9a-fA-F;])|&#[0-9]+(?![0-9;])",
                  lambda match: match.group(0) + ";", document)


def _extract_html_styles(document: str) -> tuple[str, list[tuple[str, str]]]:
    styles = []

    def extract_style(match):
        token = f"READER_STYLE_{len(styles)}_{hashlib.sha256(match.group(0).encode()).hexdigest()}"
        styles.append((token, f"<style>{sanitize_css(match.group(1))}</style>"))
        return token

    document = re.sub(
        r"<style\b[^>]*>(.*?)</style\s*>", extract_style, document,
        flags=re.IGNORECASE | re.DOTALL,
    )
    return document, styles


def _restore_html_styles(document: str, styles: list[tuple[str, str]]) -> str:
    for token, style in styles:
        document = document.replace(token, style)
    return document


def _html_attribute_filter(allow_relative: bool):
    def allowed_attribute(tag: str, name: str, value: str) -> bool:
        if name not in GLOBAL_HTML_ATTRIBUTES | TAG_HTML_ATTRIBUTES.get(tag, set()):
            return False
        if name not in {"href", "src"}:
            return True
        return safe_embedded_url(name, value, allow_relative=allow_relative)

    return allowed_attribute


def _html_cleaner(allow_relative: bool) -> bleach.Cleaner:
    return bleach.Cleaner(
        tags=HTML_TAGS,
        attributes=_html_attribute_filter(allow_relative),
        protocols={"data", "http", "https"},
        css_sanitizer=CSS_SANITIZER,
        strip=True,
        strip_comments=True,
    )


def sanitize_html(document: str, *, allow_relative: bool = False, normalize_utf8: bool = False) -> str:
    document = normalize_html_numeric_references(document)
    document, styles = _extract_html_styles(document)
    cleaned = _html_cleaner(allow_relative).clean(document)
    if normalize_utf8:
        # Bleach returns a fragment without a head and has already removed
        # legacy http-equiv attributes. Replace its remaining charset tags.
        cleaned = '<meta charset="utf-8">' + re.sub(r'<meta\b[^>]* charset="[^"]*"[^>]*>', "", cleaned)
    return _restore_html_styles(cleaned, styles)


def sanitize_html_document(document: str, *, allow_relative: bool = False) -> str:
    """Sanitize a complete HTML document into one XML-serializable root.

    Legacy EPUB chapters sometimes fail XML parsing because of void HTML tags
    or stray wrappers. The fragment sanitizer drops html/head/body wrappers,
    losing body ids and other document anchors; this document-mode variant
    keeps those anchors and leaves one html/body root for chapter validation.
    """
    document = normalize_html_numeric_references(document)
    document, styles = _extract_html_styles(document)
    cleaner = _html_cleaner(allow_relative)
    root = cleaner.parser.parse(document)
    filtered = bleach.sanitizer.BleachSanitizerFilter(
        source=cleaner.walker(root),
        allowed_tags=cleaner.tags,
        attributes=cleaner.attributes,
        allowed_protocols=cleaner.protocols,
        css_sanitizer=cleaner.css_sanitizer,
        strip_disallowed_tags=True,
        strip_html_comments=True,
    )
    rendered = _restore_html_styles(cleaner.serializer.render(filtered), styles)
    if not re.match(r"\s*<html\b[^>]*\bxmlns=", rendered, re.IGNORECASE):
        rendered = re.sub(r"^(\s*)<html\b", r'\1<html xmlns="http://www.w3.org/1999/xhtml"',
                          rendered, count=1, flags=re.IGNORECASE)
    tree = _html_cleaner(allow_relative).parser.parse(rendered)
    return ET.tostring(tree, encoding="unicode")


# Standalone web candidate. Do not feed these allowances or defaults into CHM,
# locally generated Office HTML, or spreadsheet rendering.
WEB_EXTRA_TAGS = {"center"}
WEB_ALIGN_TAGS = {
    "p", "div", "h1", "h2", "h3", "h4", "h5", "h6", "caption", "table", "tr", "td", "th", "img",
}
WEB_INLINE_CSS = {
    "background-color", "border-collapse", "color", "direction", "font-family", "font-size",
    "font-style", "font-variant", "font-weight", "letter-spacing", "line-height", "margin-block",
    "margin-bottom", "margin-top", "max-width", "text-align", "text-decoration", "text-indent",
    "vertical-align", "white-space", "width", "word-break", "word-wrap", "overflow-wrap",
}
WEB_READER_CSS = """\
html, body { font-size: 100% !important; }
body { box-sizing: border-box; max-width: 48rem; margin: 0 auto;
       padding: 1rem clamp(.75rem, 3vw, 2rem); line-height: 1.65; overflow-wrap: anywhere; }
:where(h1, h2, h3, h4, h5, h6) { line-height: 1.25; }
:where(p) { margin-block: .7em; }
:where(figure) { margin-inline: 0; }
img { max-width: 100%; height: auto; }
body * { box-sizing: border-box; }
:where(div, section, article, aside, main, nav, p, header, footer, center) {
  max-inline-size: 100% !important; min-inline-size: 0 !important;
}
[data-reader-table-scroll] { max-width: 100%; overflow-x: auto; }
table { max-width: 100%; }
pre { max-width: 100%; overflow: auto; white-space: pre; overflow-wrap: normal; }
"""


def preserve_pre_newlines(root) -> None:
    # HTML5 discards the first LF immediately after <pre>. Put one back when
    # serializing a parsed tree so an authored blank code line isn't lost.
    for node in root.iter("pre"):
        if (node.text or "").startswith("\n"):
            node.text = "\n" + node.text


def web_css_declarations(tokens, properties) -> str:
    # Retain ordinary literal typography values, never resource-bearing or
    # executable CSS. Only the flat, numeric arguments of color functions pass.
    literal_types = {"ident", "number", "dimension", "percentage", "hash", "string", "whitespace"}

    def literal(token):
        if token.type in literal_types:
            return True
        if token.type == "literal":
            return token.value in {",", "/"}
        return (token.type == "function" and token.lower_name in {"rgb", "rgba", "hsl", "hsla"}
                and all(arg.type in {"number", "dimension", "percentage", "whitespace"}
                        or (arg.type == "literal" and arg.value in {",", "/"}) for arg in token.arguments))

    return tinycss2.serialize([
        declaration for declaration in tinycss2.parse_declaration_list(tokens, skip_comments=True, skip_whitespace=True)
        if declaration.type == "declaration" and declaration.lower_name in properties
        and all(literal(token) for token in declaration.value)
    ])


class WebInlineCSS:
    def sanitize_css(self, text: str) -> str:
        return web_css_declarations(text, WEB_INLINE_CSS)


def _web_layout_attribute(tag: str, name: str, value: str):
    if name == "align" and tag in WEB_ALIGN_TAGS:
        value_key = value.strip().lower()
        return value_key in {"left", "center", "right", "justify", "middle", "char"}
    if name == "valign" and tag in {"tr", "td", "th", "thead", "tbody", "tfoot"}:
        return value.strip().lower() in {"top", "middle", "bottom", "baseline"}
    if name in {"width", "height", "cellpadding", "cellspacing", "border"} and tag in {"table", "td", "th"}:
        return bool(re.fullmatch(r"[0-9]{1,5}%?", value.strip()))
    if name == 'headers' and tag in {'th', 'td'}:
        return bool(value.split()) and len(value) <= 2048
    if (tag, name) in {("ol", "start"), ("li", "value")}:
        return bool(re.fullmatch(r"-?[0-9]{1,9}", value.strip()))
    if (tag, name) in {("ol", "reversed"), ("details", "open")}:
        return True
    return None


def _web_allowed_attribute(tag: str, name: str, value: str) -> bool:
    if tag == 'div' and name == 'data-reader-table-scroll':
        return value == ''
    # These attributes are set only on the producer's viewport; source
    # meta attributes of the same names are stripped before filtering.
    if tag == "meta" and name in {"name", "content"}:
        return True
    layout = _web_layout_attribute(tag, name, value)
    if layout is not None:
        return layout
    if name == "style":
        return True
    if name not in GLOBAL_HTML_ATTRIBUTES | TAG_HTML_ATTRIBUTES.get(tag, set()):
        return False
    return name not in {"href", "src"} or safe_embedded_url(name, value, allow_relative=False)


def _sanitize_web_styles(root) -> None:
    for node in root.iter("style"):
        rules = []
        for rule in tinycss2.parse_stylesheet(node.text or "", skip_comments=True, skip_whitespace=True):
            if rule.type != "qualified-rule":
                continue
            selector = tinycss2.serialize(rule.prelude).strip()
            declarations = web_css_declarations(rule.content, CSS_SANITIZER.allowed_css_properties | WEB_INLINE_CSS)
            # Never serialize a raw HTML end tag out of authored CSS.
            if selector and declarations and "<" not in selector + declarations:
                rules.append(f"{selector}{{{declarations}}}")
        node.text = "".join(rules)
        # Only the stylesheet text is retained, not untrusted style attributes.
        node.attrib.clear()


def _wrap_web_tables(root) -> None:
    # Keep the authored table structure, including nested layout tables.
    # Put overflow on the outer table's viewport instead of the page.
    pending = [root.find('body')]
    while pending:
        parent = pending.pop()
        for i, node in enumerate(list(parent)):
            if node.tag != 'table':
                pending.append(node)
                continue
            wrapper = ET.Element('div', {'data-reader-table-scroll': ''})
            wrapper.tail, node.tail = node.tail, None
            wrapper.append(node)
            parent.remove(node)
            parent.insert(i, wrapper)


def sanitize_web_html(document: str) -> str:
    """Sanitize a standalone web document and apply the opt-in layout layer."""
    cleaner = bleach.Cleaner(tags=HTML_TAGS | WEB_EXTRA_TAGS, attributes=_web_allowed_attribute,
                             protocols={"data", "http", "https"}, css_sanitizer=WebInlineCSS(),
                             strip=True, strip_comments=True)
    # The same Bleach policy as fragment cleaning, but use a document parse so
    # html/body attributes, head content and table structure survive.
    root = cleaner.parser.parse(normalize_html_numeric_references(document))
    for node in root.iter("meta"):
        for name in ("charset", "name", "content"):
            node.attrib.pop(name, None)
    _sanitize_web_styles(root)
    head = root.find("head")
    for index, attrs in enumerate(({"charset": "utf-8"},
                                   {"name": "viewport", "content": "width=device-width, initial-scale=1"})):
        head.insert(index, ET.Element("meta", attrs))
    _wrap_web_tables(root)
    ET.SubElement(head, "style").text = WEB_READER_CSS
    preserve_pre_newlines(root)

    filtered = bleach.sanitizer.BleachSanitizerFilter(
        source=cleaner.walker(root), allowed_tags=cleaner.tags, attributes=_web_allowed_attribute,
        allowed_protocols=cleaner.protocols, css_sanitizer=cleaner.css_sanitizer,
        strip_disallowed_tags=True, strip_html_comments=True,
    )
    return '<!doctype html>' + cleaner.serializer.render(filtered)


def _xml_local_tag(element: ET.Element) -> str:
    return element.tag.rsplit("}", 1)[-1].lower() if isinstance(element.tag, str) else ""


def _xml_namespace(tag: str) -> str:
    return tag.rsplit("}", 1)[0] + "}" if "}" in tag else ""


def _append_xml_text(parent: ET.Element, index: int, text: str | None) -> None:
    if text:
        if index:
            previous = parent[index - 1]
            previous.tail = (previous.tail or "") + text
        else:
            parent.text = (parent.text or "") + text


def _sanitize_svg_attribute(element: ET.Element, attribute: str, name: str, value: str) -> None:
    if name == "style":
        element.attrib[attribute] = sanitize_css_declarations(value)
    elif name in {"href", "src"} and not safe_embedded_url(name, value, allow_relative=True):
        del element.attrib[attribute]
    elif re.search(r"(?:javascript|vbscript|https?:|//)", html.unescape(value), re.IGNORECASE):
        del element.attrib[attribute]


def _sanitize_xml_attributes(element: ET.Element, *, svg: bool) -> None:
    local_tag = _xml_local_tag(element)
    for attribute, value in list(element.attrib.items()):
        name = attribute.rsplit("}", 1)[-1].lower()
        if name.startswith("on"):
            del element.attrib[attribute]
        elif svg:
            _sanitize_svg_attribute(element, attribute, name, value)
        elif name not in GLOBAL_HTML_ATTRIBUTES | TAG_HTML_ATTRIBUTES.get(local_tag, set()):
            del element.attrib[attribute]
        elif name == "style":
            element.attrib[attribute] = sanitize_css_declarations(value)
        elif name in {"href", "src"} and not safe_embedded_url(name, value, allow_relative=True):
            del element.attrib[attribute]


_XML_INVALID_CONTROL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
_XML_NAMED_ENTITY = re.compile(
    r"<!\[CDATA\[.*?\]\]>|<!--.*?-->|<\?.*?\?>|&([a-zA-Z][a-zA-Z0-9]+);", re.S)


def _expand_xml_named_entities(document: str) -> str:
    """Expand HTML named entities that XML parsers reject without a DTD."""
    def numeric(match):
        name = match.group(1)
        if name is None:
            return match.group(0)
        value = html.entities.html5.get(name + ";")
        if value is None or name in {"amp", "apos", "gt", "lt", "quot"}:
            return match.group(0)
        return "".join(f"&#{ord(char)};" for char in value)
    return _XML_NAMED_ENTITY.sub(numeric, document)


def _declare_missing_xml_prefixes(document: str) -> str:
    """Declare undeclared element/attribute prefixes used by legacy EPUBs."""
    match = re.search(r"<([A-Za-z_][\w.-]*)(?:\s[^>]*)?>", document, re.S)
    if not match:
        return document
    root_tag = match.group(1)
    declared = set(re.findall(r"xmlns:([A-Za-z_][\w.-]*)\s*=", match.group(0)))
    used = set(re.findall(r"(?<!xmlns:)([A-Za-z_][\w.-]*):[A-Za-z_][\w.-]*", document))
    # ``xml`` is implicitly bound by the XML namespace specification and must
    # never be declared again. Declaration attributes themselves are ``xmlns:``.
    missing = sorted(prefix for prefix in used
                     if prefix not in declared and prefix not in {root_tag, "xmlns", "xml"})
    if not missing:
        return document
    replacement = match.group(0)[:-1] + "".join(
        f' xmlns:{prefix}="urn:reader-repair:{prefix}"' for prefix in missing
    ) + ">"
    return document[:match.start()] + replacement + document[match.end():]


def _parse_repaired_xml_document(document: str):
    for _ in range(3):
        try:
            return ET.fromstring(document)
        except ET.ParseError as error:
            message = str(error)
            if "undefined entity" in message:
                repaired = _expand_xml_named_entities(document)
            elif "unbound prefix" in message or "reserved prefix" in message:
                repaired = _declare_missing_xml_prefixes(document)
            else:
                raise
            if repaired == document:
                raise
            document = repaired
    return ET.fromstring(document)


def _deduplicate_xml_anchors(root: ET.Element) -> None:
    """Keep only the first element for each fragment anchor value.

    Fragment navigation already resolves duplicate ids/names to the first
    element in document order. Removing later duplicates preserves that
    destination while making the served chapter valid and unambiguous.
    """
    seen = set()
    for node in root.iter():
        attributes = [("id", node.get("id"))]
        if _xml_local_tag(node) == "a":
            attributes.append(("name", node.get("name")))
        local = set()
        for attribute, value in attributes:
            if not value:
                continue
            if value in seen:
                del node.attrib[attribute]
            else:
                local.add(value)
        seen.update(local)


def _normalize_xml_html_root(root: ET.Element) -> None:
    """Recover document structure the way HTML parsers handle stray markup."""
    if _xml_local_tag(root) != "html":
        return
    while True:
        parents = {child: parent for parent in root.iter() for child in parent}
        nested = next((node for node in root.iter()
                       if node is not root and _xml_local_tag(node) == "html"), None)
        if nested is None:
            break
        parent = parents[nested]
        index = list(parent).index(nested)
        if nested.text:
            if index:
                previous = parent[index - 1]
                previous.tail = (previous.tail or "") + nested.text
            else:
                parent.text = (parent.text or "") + nested.text
        for child in list(nested):
            nested.remove(child)
            parent.insert(index, child)
            index += 1
        tail = nested.tail
        parent.remove(nested)
        if tail:
            if index:
                previous = parent[index - 1]
                previous.tail = (previous.tail or "") + tail
            else:
                parent.text = (parent.text or "") + tail
    bodies = [node for node in root if _xml_local_tag(node) == "body"]
    if not bodies:
        return
    body = bodies[0]
    for node in list(root):
        if node is body or _xml_local_tag(node) in {"head", "body"}:
            continue
        root.remove(node)
        body.append(node)


def sanitize_xml_document(document: str) -> str:
    document = _XML_INVALID_CONTROL.sub("", document)
    try:
        root = _parse_repaired_xml_document(document)
    except ET.ParseError as exc:
        raise RuntimeError("EPUB XML content is malformed") from exc
    svg = _xml_local_tag(root) == "svg"
    allowed_tags = SVG_TAGS if svg else {tag.lower() for tag in HTML_TAGS if tag != "style"}
    discarded_tags = {"script", "style", "noscript", "iframe", "object", "embed", "applet", "form",
                      "input", "button", "select", "textarea", "template", "base", "svg", "math"}
    legacy_containers = {"font", "center", "big", "tt", "strike"}

    def clean(parent):
        for child in list(parent):
            local_tag = _xml_local_tag(child)
            if local_tag in allowed_tags:
                clean(child)
                continue
            if not svg and local_tag not in discarded_tags and local_tag not in legacy_containers:
                # Malformed books can wrap prose in passive custom tags.
                # Preserve their text/anchors in an inert HTML container.
                child.tag = _xml_namespace(child.tag) + "span"
                clean(child)
                continue
            # Legacy presentational containers are unwrapped, active ones are
            # discarded. In both cases preserve the following text node.
            index = list(parent).index(child)
            if not svg and local_tag in legacy_containers:
                clean(child)
                _append_xml_text(parent, index, child.text)
                for grandchild in list(child):
                    parent.insert(index, grandchild)
                    index += 1
            _append_xml_text(parent, index, child.tail)
            parent.remove(child)
        _sanitize_xml_attributes(parent, svg=svg)

    clean(root)
    return ET.tostring(root, encoding="unicode")


def normalize_chapter_anchors(document: str) -> str:
    """Make chapter fragment anchors unique and recover stray document markup.

    Kindle source verification keeps the raw sanitizer contract (duplicate
    anchors are rejected there); this second pass is only for chapter bundles
    whose served destination is the first element in document order.
    """
    root = ET.fromstring(document)
    _deduplicate_xml_anchors(root)
    _normalize_xml_html_root(root)
    return ET.tostring(root, encoding="unicode")


sanitize_chm_html = sanitize_html


def sanitize_chm_epub(path: Path, work: Path) -> None:
    rewritten = work / "sanitized-chm.epub"
    with zipfile.ZipFile(path) as source, zipfile.ZipFile(rewritten, "w") as target:
        infos = sorted(source.infolist(), key=lambda info: info.filename != "mimetype")
        if (len(infos) > MAX_EPUB_MEMBERS or any(info.file_size > MAX_EPUB_MEMBER_BYTES for info in infos)
                or sum(info.file_size for info in infos) > MAX_EPUB_EXPANDED_BYTES):
            raise RuntimeError("EPUB expanded content exceeds limits")
        for info in infos:
            data = source.read(info.filename)
            suffix = Path(info.filename).suffix.lower()
            if suffix in {".htm", ".html", ".xhtml", ".css", ".svg"}:
                text = data.decode("utf-8", "replace")
                if suffix == ".css":
                    text = sanitize_css(text)
                else:
                    text = sanitize_xml_document(text)
                data = text.encode("utf-8")
            if info.filename == "mimetype":
                info.compress_type = zipfile.ZIP_STORED
            target.writestr(info, data)
    shutil.move(rewritten, path)


def _extract_chm_image_sources(source: Path, extracted: Path) -> dict[str, Path]:
    extracted.mkdir(parents=True, exist_ok=True)
    run_checked(
        ["7z", "x", "-y", f"-o{extracted}", str(source)],
        timeout_seconds=CHM_COMMAND_TIMEOUT_SECONDS,
    )
    return {
        item.relative_to(extracted).as_posix().casefold(): item
        for item in extracted.rglob("*") if item.is_file()
    }


def repair_chm_epub_images(source: Path, path: Path, work: Path) -> dict:
    """Add CHM images omitted by Calibre because Windows paths are case-insensitive."""
    extracted = work / "chm-image-assets"
    source_files = _extract_chm_image_sources(source, extracted)
    source_pages = {
        key: item for key, item in source_files.items()
        if item.suffix.lower() in {".htm", ".html", ".xhtml"}
    }
    with zipfile.ZipFile(path) as archive:
        entries = {info.filename: archive.read(info.filename) for info in archive.infolist()}
        infos = {info.filename: info for info in archive.infolist()}
    names_casefold = {name.casefold(): name for name in entries}
    documents = [name for name in entries if name.lower().endswith((".htm", ".html", ".xhtml"))]
    added = []
    missing = []
    changed_documents = {}

    def source_page(document: str) -> Path | None:
        direct = source_pages.get(document.casefold())
        if direct:
            return direct
        candidates = [item for item in source_pages.values() if item.name.casefold() == Path(document).name.casefold()]
        return candidates[0] if len(candidates) == 1 else None

    def source_image(document: str, raw: str) -> Path | None:
        page = source_page(document)
        parsed = urllib.parse.urlsplit(urllib.parse.unquote(raw))
        relative = parsed.path.replace("\\", "/").lstrip("/")
        candidates = []
        if page:
            candidates.append(posixpath.normpath(posixpath.join(page.parent.relative_to(extracted).as_posix(), relative)))
        candidates.append(posixpath.normpath(relative))
        for candidate in candidates:
            item = source_files.get(candidate.casefold())
            if item and item.suffix.lower() in {".gif", ".jpeg", ".jpg", ".png", ".svg", ".webp"}:
                return item
        basename = Path(relative).name.casefold()
        matches = [item for item in source_files.values() if item.name.casefold() == basename]
        return matches[0] if len(matches) == 1 else None

    image_pattern = re.compile(
        r"(<(?:[A-Za-z_][\w.-]*:)?img\b[^>]*?\bsrc\s*=\s*)([\"'])([^\"']+)(\2)",
        re.IGNORECASE,
    )
    for document in documents:
        text = entries[document].decode("utf-8", "replace")

        def replace_image(match):
            raw = html.unescape(match.group(3)).strip()
            parsed = urllib.parse.urlsplit(raw)
            if not raw or parsed.scheme or parsed.netloc or parsed.fragment or raw.lower().startswith("data:"):
                return match.group(0)
            target = posixpath.normpath(posixpath.join(posixpath.dirname(document), parsed.path.replace("\\", "/")))
            if target.startswith("../"):
                return match.group(0)
            existing = names_casefold.get(target.casefold())
            if existing:
                if existing != target:
                    relative = posixpath.relpath(existing, posixpath.dirname(document) or ".")
                    return match.group(1) + match.group(2) + relative + match.group(4)
                return match.group(0)
            image = source_image(document, raw)
            if image is None:
                missing.append({"document": document, "src": raw})
                return match.group(0)
            entries[target] = image.read_bytes()
            names_casefold[target.casefold()] = target
            added.append({"document": document, "src": raw, "path": target})
            return match.group(0)

        rewritten = image_pattern.sub(replace_image, text)
        if rewritten != text:
            changed_documents[document] = rewritten.encode("utf-8")

    if not added and not changed_documents:
        return {"added": [], "missing": missing}

    opf_name, package = _add_chm_images_to_manifest(entries, added)
    entries.update(changed_documents)
    entries[opf_name] = ET.tostring(package, encoding="utf-8", xml_declaration=False)
    _write_repaired_chm_epub(path, work, entries, infos)
    return {"added": added, "missing": missing}


def _add_chm_images_to_manifest(entries: dict[str, bytes], added: list[dict]) -> tuple[str, ET.Element]:
    container = ET.fromstring(entries["META-INF/container.xml"])
    rootfile = container.find(".//{*}rootfile")
    if rootfile is None or not rootfile.attrib.get("full-path"):
        raise RuntimeError("CHM EPUB has no package document")
    opf_name = rootfile.attrib["full-path"]
    package = ET.fromstring(entries[opf_name])
    manifest = package.find(".//{*}manifest")
    if manifest is None:
        raise RuntimeError("CHM EPUB has no manifest")
    existing_ids = {item.attrib.get("id") for item in manifest.findall("{*}item")}
    existing_hrefs = {item.attrib.get("href") for item in manifest.findall("{*}item")}
    manifest_namespace = _xml_namespace(manifest.tag)
    opf_dir = posixpath.dirname(opf_name)
    for index, item in enumerate(added, start=1):
        target = item["path"]
        href = posixpath.relpath(target, opf_dir or ".")
        if href in existing_hrefs:
            continue
        item_id = f"chm-image-{index}"
        while item_id in existing_ids:
            index += 1
            item_id = f"chm-image-{index}"
        media_type = mimetypes.guess_type(target)[0] or "application/octet-stream"
        manifest.append(ET.Element(f"{manifest_namespace}item", {"id": item_id, "href": href, "media-type": media_type}))
        existing_ids.add(item_id)
        existing_hrefs.add(href)
    return opf_name, package


def _write_repaired_chm_epub(path: Path, work: Path, entries: dict, infos: dict) -> None:
    rewritten = work / "repaired-chm.epub"
    with zipfile.ZipFile(rewritten, "w") as target_archive:
        for name, data in entries.items():
            info = infos.get(name)
            if info is None:
                target_archive.writestr(name, data, compress_type=zipfile.ZIP_DEFLATED)
            else:
                if name == "mimetype":
                    info.compress_type = zipfile.ZIP_STORED
                target_archive.writestr(info, data)
    shutil.move(rewritten, path)


def convert_chm(source: Path, target: Path, work: Path) -> None:
    try:
        from .chm_navigation import repair_conversion
    except ImportError:
        from chm_navigation import repair_conversion
    try:
        run_checked(
            ["ebook-convert", str(source), str(target), "--flow-size", "0"],
            timeout_seconds=CHM_COMMAND_TIMEOUT_SECONDS,
        )
        sanitize_chm_epub(target, work)
        if target.exists():
            repair_conversion(source, target, work)
        validate_output(target, "epub")
        validate_chm_epub(target)
        return
    except (RuntimeError, ValueError, FileNotFoundError, zipfile.BadZipFile, KeyError) as exc:
        initial_error = exc
    source_html = work / "chm-fallback.html"
    try:
        source_sections = convert_chm_to_html(source, source_html, work)
    except Exception:
        raise initial_error
    target.unlink(missing_ok=True)
    run_checked(
        ["ebook-convert", str(source_html), str(target), "--flow-size", "0"],
        timeout_seconds=CHM_COMMAND_TIMEOUT_SECONDS,
    )
    sanitize_chm_epub(target, work)
    if target.exists():
        try:
            repair_conversion(source, target, work, source_sections=source_sections)
        except ValueError:
            # Dynamic menu templates can hide chapters from Calibre entirely.
            # The recovery path parses static data and verifies every page's text.
            try:
                from .recover_chm import recover
            except ImportError:
                from recover_chm import recover
            recover(source, target, source.stem)
    validate_output(target, "epub")
    validate_chm_epub(target)


def _extract_chm_html(source: Path, extracted: Path) -> None:
    try:
        listing = command_output(["7z", "l", "-slt", str(source)], timeout_seconds=CHM_COMMAND_TIMEOUT_SECONDS)
    except ReaderConversionCommandError:
        # 7z can list the readable portion of a damaged CHM only with a
        # non-zero status; extraction below still recovers its HTML pages.
        listing = ""
    expanded_size = sum(int(value) for value in re.findall(r"^Size = (\d+)\s*$", listing, re.MULTILINE))
    member_count = len(re.findall(r"^Path = ", listing, re.MULTILINE))
    if expanded_size > MAX_CHM_EXPANDED_BYTES or member_count > MAX_EPUB_MEMBERS:
        raise RuntimeError("CHM expanded content exceeds limits")
    extracted.mkdir()
    try:
        subprocess.run(
            ["7z", "x", "-y", f"-o{extracted}", str(source)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            timeout=CHM_COMMAND_TIMEOUT_SECONDS,
            check=False,
        )
    except (subprocess.TimeoutExpired, OSError):
        pass


def _read_chm_documents(extracted: Path, work: Path) -> tuple[list[tuple[str, str]], list[Path]]:
    def files_with_suffixes(*suffixes: str) -> list[Path]:
        return sorted(path for path in extracted.rglob("*") if path.is_file() and path.suffix.lower() in suffixes)

    pages = files_with_suffixes(".htm", ".html", ".xhtml")
    text_pages = files_with_suffixes(".txt")
    mhtml = files_with_suffixes(".mht", ".mhtml")
    hhc = files_with_suffixes(".hhc")
    documents = []
    for path in pages:
        document = decode_html_source(path)
        documents.append((path.relative_to(extracted).as_posix(), inline_local_html_resources(
            document, extracted, path.parent, allow_relative=True)))
    for path in text_pages:
        document = decode_html_source(path)
        expanded, was_script = expand_document_writes(document)
        if was_script:
            documents.append((path.relative_to(extracted).as_posix(), inline_local_html_resources(
                expanded, extracted, path.parent, allow_relative=True)))
        else:
            documents.append((path.relative_to(extracted).as_posix(), f"<pre>{html.escape(document)}</pre>"))
    for index, path in enumerate(mhtml):
        if path.stat().st_size > MAX_MHTML_SOURCE_BYTES:
            raise RuntimeError("CHM MHTML source exceeds size limit")
        converted = work / f"chm-mhtml-{index:04d}.html"
        mhtml_to_html(path, converted)
        documents.append((path.relative_to(extracted).as_posix(), decode_html_source(converted)))
    if not documents:
        raise RuntimeError("CHM contains no HTML pages")
    return documents, hhc


class _ChmTocParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.entries = []
        self.stack = [self.entries]
        self.current = None

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        tag = tag.lower()
        if tag == "object":
            self.current = {}
        elif tag == "param" and self.current is not None:
            name = attrs.get("name", "").lower()
            if name in {"name", "local"}:
                self.current[name] = attrs.get("value", "")
        elif tag == "ul" and self.stack[-1]:
            last = self.stack[-1][-1]
            if isinstance(last, dict) and "children" in last:
                self.stack.append(last["children"])

    def handle_endtag(self, tag):
        tag = tag.lower()
        if tag == "object" and self.current:
            node = {**self.current, "children": []}
            self.stack[-1].append(node)
            self.current = None
        elif tag == "ul" and len(self.stack) > 1:
            self.stack.pop()


def _chm_page_lookup(documents: list[tuple[str, str]]):
    page_map = {path.lower(): index for index, (path, _) in enumerate(documents)}
    basename_map = {}
    for path, index in page_map.items():
        basename_map.setdefault(posixpath.basename(path), []).append(index)

    def page_target(raw: str, current: str):
        value = urllib.parse.unquote(html.unescape(raw).replace("\\", "/"))
        value, fragment = value.split("#", 1) if "#" in value else (value, "")
        if not value:
            return None, fragment
        resolved = posixpath.normpath(posixpath.join(posixpath.dirname(current), value)).lower()
        index = page_map.get(resolved)
        if index is None and len(basename_map.get(posixpath.basename(resolved), [])) == 1:
            index = basename_map[posixpath.basename(resolved)][0]
        return index, fragment

    return page_target


def convert_chm_to_html(source: Path, target: Path, work: Path) -> dict[str, str]:
    """Merge CHM pages and return their exact source-path to section-ID mapping."""
    extracted = work / "chm-html"
    _extract_chm_html(source, extracted)
    documents, hhc = _read_chm_documents(extracted, work)
    toc_nodes = []
    if hhc:
        parser = _ChmTocParser()
        parser.feed(decode_html_source(hhc[0]))
        toc_nodes = parser.entries

    page_target = _chm_page_lookup(documents)
    ordered_indices = []

    def collect_toc_order(nodes):
        for node in nodes:
            page_index, _ = page_target(node.get("local", ""), "")
            if page_index is not None and page_index not in ordered_indices:
                ordered_indices.append(page_index)
            collect_toc_order(node.get("children", []))

    collect_toc_order(toc_nodes)
    if ordered_indices:
        # A partial .hhc describes order, not the complete inventory of pages.
        listed = set(ordered_indices)
        ordered_indices.extend(index for index in range(len(documents)) if index not in listed)
        documents = [documents[index] for index in ordered_indices]
        page_target = _chm_page_lookup(documents)

    def rewrite_document(document: str, current: str, index: int) -> str:
        prefix = f"chm-page-{index}--"
        document = re.sub(r"(\b(?:id|name)\s*=\s*[\"'])([^\"']+)([\"'])",
                          lambda match: match.group(1) + prefix + match.group(2) + match.group(3), document,
                          flags=re.IGNORECASE)

        def link(match):
            before, raw, quote = match.groups()
            if raw.startswith("#"):
                value = "#" + prefix + raw[1:]
            else:
                target, fragment = page_target(raw, current)
                if target is None:
                    return match.group(0)
                value = f"#chm-page-{target}" + (f"--{fragment}" if fragment else "")
            return before + value + quote

        return re.sub(r"(\bhref\s*=\s*[\"'])([^\"']+)([\"'])", link, document, flags=re.IGNORECASE)

    body_parts = []
    for index, (path, document) in enumerate(documents):
        body_parts.append(f'<section id="chm-page-{index}">{rewrite_document(document, path, index)}</section>')
    body = "".join(body_parts)
    target.write_text(f"<!doctype html><meta charset=\"utf-8\"><main>{body}</main>", encoding="utf-8")
    validate_html_content(target)
    return {path: f"chm-page-{index}" for index, (path, _) in enumerate(documents)}


def detect_caj_family(source: Path) -> str:
    header = source.read_bytes()[:16]
    if header.startswith(b"%PDF-"):
        return "pdf"
    if header.startswith(b"KDH "):
        return "kdh"
    if header.startswith(b"CAJ"):
        return "caj"
    if header.startswith(b"HN"):
        return "hn"
    if header.startswith(b"\xc8"):
        return "c8"
    if header[:8] == b"\0" * 8:
        return "hn"
    raise RuntimeError("unsupported CAJ-family container")


def extract_kdh_pdf(source: Path, target: Path, work: Path) -> None:
    data = source.read_bytes()
    if len(data) <= 254:
        raise RuntimeError("KDH container is truncated")
    key = b"FZHMEI"
    decrypted = bytes(value ^ key[index % len(key)] for index, value in enumerate(data[254:]))
    end = decrypted.rfind(b"%%EOF")
    if end < 0:
        raise RuntimeError("KDH container has no embedded PDF terminator")
    raw = work / "kdh-raw.pdf"
    raw.write_bytes(decrypted[:end + 5])
    run_checked(["mutool", "clean", str(raw), str(target)])


def _normalize_optimized_pdf(source: Path, target: Path) -> None:
    from pypdf import PdfReader, PdfWriter
    from pypdf.generic import ArrayObject, ByteStringObject
    reader = PdfReader(source)
    writer = PdfWriter(clone_from=reader)
    metadata = {key: value for key, value in (reader.metadata or {}).items()
                if key in ("/Title", "/Author", "/Subject", "/Keywords")}
    metadata.update({"/Producer": "Reader CAJ PDF optimizer",
                     "/CreationDate": "D:20000101000000Z", "/ModDate": "D:20000101000000Z"})
    writer.add_metadata(metadata)
    ident = ByteStringObject(b"\0" * 16)
    writer._ID = ArrayObject([ident, ident])
    with target.open("wb") as stream:
        writer.write(stream)


def optimize_caj_pdf(target: Path, work: Path) -> None:
    """Keep CAJ/KDH page scans readable while stripping oversized print data.

    Some caj2pdf and manual Print-to-PDF outputs carry 600 dpi tiles or
    uncompressed page images that are tens to hundreds of times larger than
    the source. Rewrite only the derivative, at ebook resolution, and keep the
    original bytes whenever Ghostscript is unavailable, cannot preserve the
    page count, or does not actually reduce the size. Normalize metadata and
    the PDF ID so repeated conversions and reviewed repair candidates have the
    same digest.
    """
    if not shutil.which("gs"):
        return
    optimized = work / "caj-optimized.pdf"
    raw_optimized = work / "caj-optimized-gs.pdf"
    try:
        run_checked([
            "gs", "-q", "-dNOPAUSE", "-dBATCH", "-sDEVICE=pdfwrite",
            "-dCompatibilityLevel=1.5", "-dPDFSETTINGS=/ebook",
            "-dDetectDuplicateImages=true", "-dCompressFonts=true",
            f"-sOutputFile={raw_optimized}", str(target),
        ], timeout_seconds=1800)
        if not raw_optimized.is_file():
            return
        _normalize_optimized_pdf(raw_optimized, optimized)
        from pypdf import PdfReader
        if (optimized.stat().st_size >= target.stat().st_size
                or len(PdfReader(optimized).pages) != len(PdfReader(target).pages)):
            return
        shutil.move(optimized, target)
    except Exception:
        return
    finally:
        optimized.unlink(missing_ok=True)
        raw_optimized.unlink(missing_ok=True)

def convert_caj_family(source: Path, target: Path, work: Path) -> None:
    kind = detect_caj_family(source)
    if kind == "pdf":
        shutil.copyfile(source, target)
        return
    if kind == "kdh":
        extract_kdh_pdf(source, target, work)
        optimize_caj_pdf(target, work)
        return
    converter = CAJ2PDF_DIR / "caj2pdf"
    if not converter.is_file():
        raise RuntimeError("pinned caj2pdf converter is unavailable")
    for library in ("libjbigdec.so", "libjbig2codec.so"):
        source_library = CAJ2PDF_DIR / library
        if source_library.is_file():
            shutil.copyfile(source_library, work / library)
    try:
        run_checked(["python3", str(converter), "convert", str(source), "--output", str(target)], cwd=work)
    except ReaderConversionCommandError as error:
        if unsupported_caj_error(str(error)):
            raise UnsupportedCajSource(str(error)) from error
        raise
    optimize_caj_pdf(target, work)


def validate_pdf_content(path: Path, work: Path) -> None:
    info = command_output(["pdfinfo", str(path)])
    match = re.search(r"^Pages:\s+(\d+)\s*$", info, re.MULTILINE)
    if not match or int(match.group(1)) < 1:
        raise RuntimeError("converted PDF has no pages")
    page_count = int(match.group(1))
    if page_count <= 12:
        samples = list(range(1, page_count + 1))
    else:
        samples = sorted({1, 2, page_count // 4, page_count // 2, page_count * 3 // 4, page_count - 1, page_count})
    content_pages = []
    sample_dir = work / "pdf-content-samples"
    sample_dir.mkdir(exist_ok=True)
    for page in samples:
        prefix = sample_dir / f"page-{page}"
        run_checked([
            "pdftoppm", "-f", str(page), "-l", str(page), "-singlefile", "-png", "-r", "72",
            str(path), str(prefix),
        ])
        rendered = prefix.with_suffix(".png")
        if not rendered.is_file() or rendered.stat().st_size == 0:
            raise RuntimeError(f"converted PDF page {page} is not renderable")
        if page_content_ratio(rendered) >= MIN_PAGE_CONTENT_RATIO:
            content_pages.append(page)
    if not content_pages:
        raise RuntimeError("converted PDF has no visible page content")
    if page_count >= 4 and not any(page > page_count // 2 for page in content_pages):
        raise RuntimeError("converted PDF has no visible content after its midpoint")


def rasterize_pdf(path: Path, work: Path) -> None:
    pages = work / "raster-pages"
    pages.mkdir()
    run_checked(["pdftoppm", "-png", "-r", "150", str(path), str(pages / "page")])
    images = sorted(pages.glob("page-*.png"), key=lambda item: int(item.stem.rsplit("-", 1)[-1]))
    if not images:
        raise RuntimeError("PDF rasterization produced no pages")
    # Raster conversion must not run a recognition model. Check for visible
    # page content instead; this does not claim text is searchable or correct.
    content = [page_content_ratio(image) >= MIN_PAGE_CONTENT_RATIO for image in images]
    if not any(content):
        raise RuntimeError("rasterized office PDF has no visible page content")
    for index in range(1, len(images) - 1):
        if content[index] or not any(content[:index]) or not any(content[index + 1:]):
            continue
        replacement = pages / f"ghostscript-{index + 1}.png"
        run_checked([
            "gs", "-dSAFER", "-dBATCH", "-dNOPAUSE", "-sDEVICE=png16m", "-r150",
            f"-dFirstPage={index + 1}", f"-dLastPage={index + 1}",
            f"-sOutputFile={replacement}", str(path),
        ])
        if not replacement.is_file() or page_content_ratio(replacement) < MIN_PAGE_CONTENT_RATIO:
            raise RuntimeError(f"rasterized office PDF has blank interior page {index + 1}")
        shutil.move(replacement, images[index])
    frames = [Image.open(image).convert("RGB") for image in images]
    rewritten = work / "rasterized.pdf"
    frames[0].save(rewritten, "PDF", save_all=True, append_images=frames[1:], resolution=150.0)
    for frame in frames:
        frame.close()
    shutil.move(rewritten, path)


def page_content_ratio(path: Path) -> float:
    with Image.open(path) as image:
        grayscale = image.convert("L")
        histogram = grayscale.histogram()
        pixels = grayscale.width * grayscale.height
    return sum(histogram[:245]) / pixels if pixels else 0.0


def epub_package(path: Path):
    archive = zipfile.ZipFile(path)
    try:
        container = ET.fromstring(archive.read("META-INF/container.xml"))
        rootfile = container.find(".//{*}rootfile")
        opf_path = rootfile.attrib["full-path"]
        package = ET.fromstring(archive.read(opf_path))
    except (KeyError, ET.ParseError, AttributeError) as exc:
        archive.close()
        raise RuntimeError("converted EPUB has no package document") from exc
    return archive, package, opf_path


def _epub_spine(package: ET.Element, label: str) -> tuple[dict, list]:
    manifest = {item.attrib.get("id"): item for item in package.findall(".//{*}manifest/{*}item") if item.attrib.get("id")}
    spine = [item.attrib.get("idref") for item in package.findall(".//{*}spine/{*}itemref")]
    if not spine:
        raise RuntimeError(f"{label} has no spine")
    return manifest, spine


def _epub_spine_path(item: ET.Element | None, base: str, label: str) -> str:
    if item is None or not item.attrib.get("href"):
        raise RuntimeError(f"{label} has an invalid spine reference")
    href = urllib.parse.unquote(item.attrib["href"].split("#", 1)[0])
    return posixpath.normpath(posixpath.join(base, href))


def _validate_epub_embeds(document: str, label: str) -> None:
    if re.search(r"<(?:script|object|embed|iframe)\b", document, re.IGNORECASE):
        raise RuntimeError(f"{label} contains active content")
    if re.search(r"\b(?:src|poster)\s*=\s*[\"']\s*(?:https?:)?//", document, re.IGNORECASE):
        raise RuntimeError(f"{label} contains an external embedded resource")


def _epub_body_characters(root: ET.Element) -> int:
    body = root.find(".//{*}body")
    if body is None:
        return 0
    text = html.unescape("".join(body.itertext()))
    return len(re.sub(r"\s+", "", text))


def _validate_epub_images(root: ET.Element, document_path: str, names: set[str]) -> bool:
    images = root.findall(".//{*}img")
    for image in images:
        source = urllib.parse.unquote((image.attrib.get("src") or "").split("#", 1)[0])
        if not source:
            raise RuntimeError("converted EPUB contains an image without a source")
        if source.lower().startswith("data:image/"):
            continue
        parsed = urllib.parse.urlsplit(source)
        if parsed.scheme or parsed.netloc:
            raise RuntimeError("converted EPUB contains an external image")
        image_path = posixpath.normpath(posixpath.join(posixpath.dirname(document_path), parsed.path))
        if image_path.startswith("../") or image_path not in names:
            raise RuntimeError(f"converted EPUB image resource is missing: {document_path} <- {source}")
    return bool(images)


def validate_epub_content(path: Path) -> None:
    archive, package, opf_path = epub_package(path)
    with archive:
        names = set(archive.namelist())
        manifest, spine = _epub_spine(package, "converted EPUB")
        base = posixpath.dirname(opf_path)
        meaningful = []
        for idref in spine:
            document_path = _epub_spine_path(manifest.get(idref), base, "converted EPUB")
            if document_path.startswith("../"):
                raise RuntimeError("converted EPUB spine escapes its package directory")
            try:
                document = archive.read(document_path).decode("utf-8", "replace")
                root = ET.fromstring(document)
            except KeyError as exc:
                raise RuntimeError("converted EPUB spine document is missing") from exc
            except ET.ParseError as exc:
                raise RuntimeError("converted EPUB has malformed spine content") from exc
            # Unlike CHM, regular EPUB reports malformed XML before checking embeds.
            _validate_epub_embeds(document, "converted EPUB")
            has_text = _epub_body_characters(root) >= 20
            has_image = _validate_epub_images(root, document_path, names)
            meaningful.append(has_text or has_image)
        if not any(meaningful):
            raise RuntimeError("converted EPUB has no readable content")
        if len(meaningful) >= 4 and not any(meaningful[len(meaningful) // 2:]):
            raise RuntimeError("converted EPUB has no readable content after its midpoint")


def validate_docx_content(path: Path) -> None:
    with zipfile.ZipFile(path) as archive:
        try:
            document = ET.fromstring(archive.read("word/document.xml"))
        except (KeyError, ET.ParseError) as exc:
            raise RuntimeError("converted DOCX has malformed document content") from exc
        text = "".join(node.text or "" for node in document.findall(".//{*}t"))
        visible_objects = document.findall(".//{*}drawing") + document.findall(".//{*}pict") + document.findall(".//{*}object")
        if not re.sub(r"\s+", "", text) and not visible_objects:
            raise RuntimeError("converted DOCX has no readable content")


def validate_html_content(path: Path) -> None:
    document = path.read_text(encoding="utf-8", errors="replace")
    visible = re.sub(r"<(script|style|template|object|iframe)\b[^>]*>.*?</\1\s*>", "", document, flags=re.IGNORECASE | re.DOTALL)
    visible = html.unescape(re.sub(r"<[^>]+>", " ", visible))
    has_image = bool(re.search(r"<img\b[^>]*\bsrc\s*=\s*[\"']data:image/", document, re.IGNORECASE))
    if not re.sub(r"\s+", "", visible) and not has_image:
        raise RuntimeError("converted HTML has no readable content")


def validate_page_manifest(path: Path) -> None:
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise RuntimeError("converted page manifest is invalid") from exc
    page_count = manifest.get("page_count") if isinstance(manifest, dict) else None
    if (manifest.get("version") != 2 or manifest.get("kind") != "pdf-pages"
            or type(page_count) is not int or page_count < 1 or "pages" in manifest):
        raise RuntimeError("converted page manifest is invalid")


def _export_spreadsheet_html(source: Path, work: Path, item: dict) -> tuple[Path, list[Path], list[str]]:
    output = work / "spreadsheet-html"
    output.mkdir()
    helper = Path(__file__).with_name("render_spreadsheet_html.py")
    run_checked([
        "/usr/bin/python3", str(helper), str(source), str(output),
    ], timeout_seconds=SPREADSHEET_RENDER_COMMAND_TIMEOUT_SECONDS)
    html_pages = sorted(output.glob("sheet-*/sheet.html"))
    if not html_pages:
        raise RuntimeError("LibreOffice produced no spreadsheet worksheet HTML")

    expected_sheets, expected_values, expected_charts, expected_images = spreadsheet_source_inventory(
        source, item.get("extension", source.suffix.lower().lstrip(".")),
    )

    if len(html_pages) < len(expected_sheets):
        raise RuntimeError("spreadsheet HTML export omitted worksheet pages")
    if len(expected_values) >= 50_000 and expected_charts == 0 and expected_images == 0:
        html_pages = split_spreadsheet_html_rows(html_pages, work / "spreadsheet-html-chunks")
    _validate_spreadsheet_html_export(html_pages, expected_values, expected_charts, expected_images)
    return output, html_pages, expected_sheets


def _validate_spreadsheet_html_export(html_pages: list[Path], expected_values: list[str],
                                      expected_charts: int, expected_images: int) -> None:
    exported_html = "\n".join(page.read_text(encoding="utf-8", errors="replace") for page in html_pages)
    visible_html = spreadsheet_text_key(extract_html_text(exported_html))
    missing_values = [value for value in expected_values
                      if not spreadsheet_text_present(value, visible_html)]
    if missing_values:
        diagnostics = [len(spreadsheet_text_key(value)) for value in missing_values[:8]]
        raise RuntimeError(
            f"spreadsheet HTML export omitted {len(missing_values)} non-empty cell value(s); "
            f"normalized cell lengths: {diagnostics!r}"
        )
    exported_images = sum(len(image_sources(page.read_text(encoding="utf-8", errors="replace")))
                          for page in html_pages)
    if exported_images < expected_charts + expected_images:
        raise RuntimeError("spreadsheet HTML export omitted chart or image objects")


def convert_spreadsheet_to_pages(source: Path, target: Path, work: Path, item: dict,
                                 source_sha256: str, object_path: str) -> None:
    _, html_pages, _ = _export_spreadsheet_html(source, work, item)
    rendered = work / "spreadsheet-rendered"
    rendered.mkdir()
    screenshots = render_spreadsheet_html(html_pages, rendered)
    page_root = target.parent / "pages"
    page_root.mkdir(parents=True, exist_ok=True)
    page_count = 0
    for number, image_path in enumerate(screenshots, 1):
        destination = page_root / f"page-{number:06d}.webp"
        with Image.open(image_path) as image:
            image = image.convert("RGB")
            image.save(destination, "WEBP", method=6, quality=85)
        page_count = number
    target.write_bytes(canonical_json({
        "version": 2, "kind": "pdf-pages", "source_sha256": source_sha256,
        "profile": item["profile"], "page_count": page_count,
    }, pretty=True))


def convert_spreadsheet_to_html(source: Path, target: Path, work: Path, item: dict) -> None:
    """Publish each worksheet as selectable HTML, embedding its local chart assets."""
    output, html_pages, expected_sheets = _export_spreadsheet_html(source, work, item)
    styles = []
    sections = []
    for index, page_path in enumerate(html_pages, 1):
        inlined = inline_local_html_resources(
            page_path.read_text(encoding="utf-8", errors="replace"), output, page_path.parent,
        )
        document = lxml_html.document_fromstring(inlined)
        for style in document.xpath("//head/style"):
            if style.text:
                styles.append(style.text)
        body = document.find("body")
        if body is None:
            raise RuntimeError(f"spreadsheet worksheet {index} has no HTML body")
        contents = (body.text or "") + "".join(
            lxml_html.tostring(child, encoding="unicode", method="html") for child in body
        )
        match = re.match(r"sheet-([0-9]+)", page_path.stem)
        sheet_index = int(match.group(1)) - 1 if match else index - 1
        title = expected_sheets[sheet_index] if sheet_index < len(expected_sheets) else f"Sheet {index}"
        sections.append(
            f'<section class="reader-spreadsheet-sheet"><h2>{html.escape(title)}</h2>{contents}</section>'
        )
    target.write_text(
        "<!doctype html><html><head><meta charset=\"utf-8\"><style>"
        "html,body{min-height:100%;margin:0;background:#fff;color:#16191c}"
        "body{box-sizing:border-box;width:max-content;min-width:100%;padding:12px;"
        "font:14px/1.35 Arial,'Noto Sans',sans-serif}"
        ".reader-spreadsheet-sheet{width:max-content;min-width:100%;margin:0 0 24px}"
        ".reader-spreadsheet-sheet h2{position:sticky;left:0;width:max-content;"
        "margin:0 0 8px;font-size:16px}"
        ".reader-spreadsheet-sheet img,.reader-spreadsheet-sheet svg{max-width:none;height:auto}"
        f"</style><style>{' '.join(styles)}</style></head><body>"
        + "".join(sections) + "</body></html>",
        encoding="utf-8",
    )


def render_spreadsheet_html(html_pages: list[Path], output: Path) -> list[Path]:
    try:
        from playwright.sync_api import sync_playwright
    except ImportError as exc:
        raise RuntimeError("spreadsheet image rendering requires Playwright") from exc
    screenshots = []
    with sync_playwright() as playwright:
        chrome = shutil.which("google-chrome") or shutil.which("google-chrome-stable")
        browser = playwright.chromium.launch(
            headless=True, args=["--no-sandbox"], **({"channel": "chrome"} if chrome else {})
        )
        try:
            page = browser.new_page(viewport={"width": 1280, "height": 1600}, device_scale_factor=1)
            for sheet_number, source in enumerate(html_pages, 1):
                page.goto(source.resolve().as_uri(), wait_until="load", timeout=120000)
                page.wait_for_function(
                    "() => [...document.images].every(image => image.complete && image.naturalWidth > 0)",
                    timeout=60000,
                )
                page.evaluate("""() => document.fonts?.ready.then(() => true)""")
                dimensions = page.evaluate("""() => ({
                  width: Math.max(document.documentElement.scrollWidth, document.body.scrollWidth),
                  height: Math.max(document.documentElement.scrollHeight, document.body.scrollHeight)
                })""")
                if dimensions["width"] < 2 or dimensions["height"] < 2:
                    raise RuntimeError(f"spreadsheet worksheet {sheet_number} rendered blank")
                width, height = dimensions["width"], dimensions["height"]
                if (width <= SPREADSHEET_FULL_PAGE_MAX_EDGE
                        and height <= SPREADSHEET_FULL_PAGE_MAX_EDGE
                        and width * height <= SPREADSHEET_FULL_PAGE_MAX_PIXELS):
                    page.set_viewport_size({"width": width, "height": min(height, 1600)})
                    page.wait_for_timeout(80)
                    target = output / f"sheet-{sheet_number:04d}.png"
                    page.screenshot(path=str(target), full_page=True)
                    screenshots.append(target)
                    continue

                tile_width, tile_height = min(width, 1800), min(height, 1600)
                page.set_viewport_size({"width": tile_width, "height": tile_height})
                page.wait_for_timeout(80)
                dimensions = page.evaluate("""() => ({
                  width: Math.max(document.documentElement.scrollWidth, document.body.scrollWidth),
                  height: Math.max(document.documentElement.scrollHeight, document.body.scrollHeight)
                })""")
                columns = max(1, (max(0, dimensions["width"] - tile_width) + 1759) // 1760 + 1)
                rows = max(1, (max(0, dimensions["height"] - tile_height) + 1559) // 1560 + 1)
                for row in range(rows):
                    for column in range(columns):
                        page.evaluate("""({x, y}) => window.scrollTo(x, y)""", {
                            "x": column * 1760, "y": row * 1560,
                        })
                        page.wait_for_timeout(80)
                        target = output / f"sheet-{sheet_number:04d}-tile-{row:04d}-{column:04d}.png"
                        page.screenshot(path=str(target))
                        screenshots.append(target)
            return screenshots
        finally:
            browser.close()


def split_spreadsheet_html_rows(html_pages: list[Path], output: Path,
                                rows_per_chunk: int = 50) -> list[Path]:
    output.mkdir(parents=True, exist_ok=True)
    result = []
    for sheet_number, source in enumerate(html_pages, 1):
        document = lxml_html.parse(str(source))
        tables = document.xpath("//table")
        if not tables:
            result.append(source)
            continue
        table = max(tables, key=lambda candidate: len(candidate.xpath(".//tr")))
        rows = table.xpath(".//tr")
        if len(rows) <= rows_per_chunk:
            result.append(source)
            continue
        table_path = document.getpath(table)
        for chunk_number, start in enumerate(range(0, len(rows), rows_per_chunk), 1):
            end = min(len(rows), start + rows_per_chunk)
            chunk = copy.deepcopy(document)
            chunk_table = chunk.xpath(table_path)[0]
            chunk_rows = chunk_table.xpath(".//tr")
            for index in range(len(chunk_rows) - 1, -1, -1):
                if not start <= index < end:
                    parent = chunk_rows[index].getparent()
                    if parent is not None:
                        parent.remove(chunk_rows[index])
            target = output / f"sheet-{sheet_number:04d}-chunk-{chunk_number:04d}.html"
            target.write_bytes(lxml_html.tostring(
                chunk, encoding="utf-8", method="html", doctype="<!DOCTYPE html>"))
            result.append(target)
    return result


def _csv_source_inventory(source: Path) -> tuple[list[str], list[str], int, int]:
    raw = source.read_bytes()
    for encoding in ("utf-8-sig", "gb18030", "cp1252"):
        try:
            text = raw.decode(encoding)
            break
        except UnicodeDecodeError:
            continue
    else:
        raise RuntimeError("spreadsheet CSV text encoding is unreadable")
    sample = text[:8192]
    try:
        dialect = csv.Sniffer().sniff(sample, delimiters=",;\t|")
    except csv.Error:
        dialect = csv.excel
    values = [cell.strip() for row in csv.reader(io.StringIO(text, newline=""), dialect)
              for cell in row if cell.strip()]
    return ["Sheet1"], list(dict.fromkeys(values)), 0, 0


def _ods_table_text_values(table: ET.Element) -> Iterator[str]:
    for cell in table.findall(".//{*}table-cell"):
        text = "".join(node.text or "" for node in cell.findall(".//{*}p")).strip()
        if text:
            yield text


def _ods_source_inventory(archive: zipfile.ZipFile, names: set[str]) -> tuple[list[str], list[str], int, int]:
    content = ET.fromstring(archive.read("content.xml"))
    tables = content.findall(".//{*}table")
    sheets = [next((value for key, value in table.attrib.items()
                    if key.endswith("}name")), "") for table in tables]
    values = [value for table in tables for value in _ods_table_text_values(table)]
    charts = sum(name.startswith("Object ") and name.endswith("/content.xml") for name in names)
    images = sum(name.startswith("Pictures/") and not name.endswith("/") for name in names)
    return sheets, list(dict.fromkeys(values)), charts, images


def _xlsx_hidden_columns(root: ET.Element) -> set[int]:
    hidden_columns = set()
    for column in root.findall(".//{*}cols/{*}col"):
        if column.get("hidden") not in {"1", "true"}:
            continue
        first, last = int(column.get("min", "1")), int(column.get("max", "1"))
        hidden_columns.update(range(first, last + 1))
    return hidden_columns


def _xlsx_visible_cells(root: ET.Element) -> Iterator[ET.Element]:
    hidden_rows = {int(row.get("r")) for row in root.findall(".//{*}row")
                   if row.get("r", "").isdigit() and row.get("hidden") in {"1", "true"}}
    hidden_columns = _xlsx_hidden_columns(root)
    for cell in root.findall(".//{*}c"):
        coordinate = cell.get("r", "")
        row_match = re.search(r"([0-9]+)$", coordinate)
        column_match = re.match(r"([A-Z]+)", coordinate, re.IGNORECASE)
        if not row_match or not column_match or int(row_match.group(1)) in hidden_rows:
            continue
        column_number = 0
        for letter in column_match.group(1).upper():
            column_number = column_number * 26 + ord(letter) - ord("A") + 1
        if column_number not in hidden_columns:
            yield cell


def _xlsx_cell_text(cell: ET.Element, shared_strings: list[str]) -> str:
    kind = cell.attrib.get("t")
    if kind == "s":
        value = cell.findtext("{*}v", "")
        if value.isdigit() and int(value) < len(shared_strings):
            return shared_strings[int(value)]
    elif kind in {"inlineStr", "str"}:
        node = cell.find("{*}is") if kind == "inlineStr" else cell.find("{*}v")
        return "".join(node.itertext()) if node is not None else ""
    return ""


def _xlsx_sheet_values(archive: zipfile.ZipFile, worksheet: str, shared_strings: list[str]) -> Iterator[str]:
    root = ET.fromstring(archive.read(worksheet))
    for cell in _xlsx_visible_cells(root):
        text = _xlsx_cell_text(cell, shared_strings).strip()
        if text:
            yield text


def _xlsx_source_inventory(archive: zipfile.ZipFile, names: set[str]) -> tuple[list[str], list[str], int, int]:
    workbook = ET.fromstring(archive.read("xl/workbook.xml"))
    relationships = ET.fromstring(archive.read("xl/_rels/workbook.xml.rels"))
    targets = {node.attrib.get("Id"): node.attrib.get("Target", "")
               for node in relationships.findall(".//{*}Relationship")}
    sheet_nodes = workbook.findall(".//{*}sheet")
    sheets = [node.attrib.get("name", "") for node in sheet_nodes]
    shared_strings = []
    if "xl/sharedStrings.xml" in names:
        strings = ET.fromstring(archive.read("xl/sharedStrings.xml"))
        shared_strings = ["".join(node.itertext()) for node in strings.findall("{*}si")]
    values = []
    relationship_id = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"
    for sheet_node in sheet_nodes:
        target = targets.get(sheet_node.get(relationship_id), "")
        worksheet = posixpath.normpath(target.lstrip("/") if target.startswith("/") else posixpath.join("xl", target))
        if worksheet not in names:
            raise RuntimeError(f"spreadsheet worksheet XML is missing: {sheet_node.get('name', '')}")
        values.extend(_xlsx_sheet_values(archive, worksheet, shared_strings))
    charts = sum(name.startswith("xl/charts/chart") and name.endswith(".xml") for name in names)
    images = sum(name.startswith("xl/media/") and not name.endswith("/") for name in names)
    return sheets, list(dict.fromkeys(values)), charts, images


def _xls_text_values(sheet) -> Iterator[str]:
    for row in range(sheet.nrows):
        row_info = sheet.rowinfo_map.get(row)
        if row_info and row_info.hidden:
            continue
        for column in range(sheet.ncols):
            column_info = sheet.colinfo_map.get(column)
            if column_info and column_info.hidden:
                continue
            value = sheet.cell_value(row, column)
            if isinstance(value, str) and value.strip():
                yield value.strip()


def _xls_source_inventory(source: Path) -> tuple[list[str], list[str], int, int]:
    try:
        import xlrd
        legacy = xlrd.open_workbook(str(source), on_demand=True)
    except Exception as exc:
        raise RuntimeError("spreadsheet workbook structure is unreadable") from exc
    sheets, values = [], []
    try:
        for sheet in legacy.sheets():
            sheets.append(sheet.name)
            values.extend(_xls_text_values(sheet))
    finally:
        legacy.release_resources()
    return sheets, list(dict.fromkeys(values)), 0, 0


def spreadsheet_source_inventory(source: Path, extension: str = "") -> tuple[list[str], list[str], int, int]:
    extension = (extension or source.suffix.lower().lstrip(".")).lower().lstrip(".")
    if extension == "csv":
        return _csv_source_inventory(source)
    try:
        with zipfile.ZipFile(source) as archive:
            names = set(archive.namelist())
            if "content.xml" in names and extension == "ods":
                return _ods_source_inventory(archive, names)
            return _xlsx_source_inventory(archive, names)
    except (zipfile.BadZipFile, KeyError, ET.ParseError):
        return _xls_source_inventory(source)


def spreadsheet_text_variants(value: str) -> set[str]:
    variants = {value}
    for encoding in ("latin-1", "cp1252"):
        try:
            variants.add(value.encode(encoding).decode("utf-8"))
        except (UnicodeEncodeError, UnicodeDecodeError):
            pass
    return variants


def spreadsheet_text_key(value: str) -> str:
    """Ignore layout whitespace inserted or normalized by HTML export."""
    return re.sub(r"\s+", "", value)


def _spreadsheet_text_in_runs(key: str, rendered_text: str) -> bool:
    position = 0
    for offset in range(0, len(key), 24):
        chunk = key[offset:offset + 24]
        found = rendered_text.find(chunk, position)
        if found >= 0:
            position = found + len(chunk)
            continue
        window_end = min(len(rendered_text), position + len(chunk) * 8 + 512)
        window = rendered_text[position:window_end]
        for char in chunk:
            char_position = window.find(char)
            if char_position < 0:
                return False
            window = window[char_position + 1:]
        position = window_end - len(window)
    return True


def spreadsheet_text_present(value: str, rendered_text: str) -> bool:
    for candidate in spreadsheet_text_variants(value):
        key = spreadsheet_text_key(candidate)
        if not key or key in rendered_text or _spreadsheet_text_in_runs(key, rendered_text):
            return True
        chunks = [key[offset:offset + 16] for offset in range(0, len(key), 16)]
        if all(chunk in rendered_text for chunk in chunks):
            return True
    return False


class _ImageSources(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.sources = []

    def handle_starttag(self, tag, attrs):
        if tag.lower() == "img":
            self.sources.append(dict(attrs).get("src", "").strip())


class _VisibleText(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []

    def handle_starttag(self, tag, attrs):
        if tag.lower() in {"td", "th", "tr", "br", "p", "div", "li"}:
            self.parts.append(" ")

    def handle_data(self, data):
        self.parts.append(data)


def extract_html_text(document: str) -> str:
    parser = _VisibleText()
    parser.feed(document)
    return " ".join(parser.parts)


def image_sources(document: str) -> list[str]:
    parser = _ImageSources()
    parser.feed(document)
    return parser.sources


def validate_mhtml_content(path: Path) -> None:
    validate_html_content(path)
    parser = _ImageSources()
    parser.feed(path.read_text(encoding="utf-8", errors="replace"))
    for source in parser.sources:
        if not source:
            raise RuntimeError("converted MHTML contains an image without a source")
        match = re.fullmatch(r"data:image/(?:gif|jpeg|png|webp);base64,([A-Za-z0-9+/]*={0,2})", source, re.IGNORECASE)
        if not match:
            raise RuntimeError("converted MHTML contains an unembedded image")
        try:
            payload = base64.b64decode(match.group(1), validate=True)
            with Image.open(io.BytesIO(payload)) as image:
                image.verify()
        except Exception as exc:
            raise RuntimeError("converted MHTML contains an invalid embedded image") from exc


def validate_reader_content(path: Path, item: dict, work: Path) -> None:
    mode = item["reader_mode"]
    if mode == "pdf":
        if item.get("profile") == SPREADSHEET_HTML_PROFILE:
            validate_page_manifest(path)
        else:
            validate_pdf_content(path, work)
    elif mode == "epub":
        validate_epub_content(path)
    elif mode == "docx":
        validate_docx_content(path)
    elif mode == "html":
        if item.get("extension") in {"mht", "mhtml"}:
            validate_mhtml_content(path)
        else:
            validate_html_content(path)
    elif mode == "foliate" and path.stat().st_size == 0:
        raise RuntimeError("original Foliate asset is empty")


def convert_reader_image(source: Path, target: Path) -> None:
    with READER_IMAGE_LOCK:
        max_pixels = Image.MAX_IMAGE_PIXELS
        try:
            Image.MAX_IMAGE_PIXELS = MAX_READER_IMAGE_PIXELS
            with warnings.catch_warnings():
                warnings.simplefilter("error", Image.DecompressionBombWarning)
                with Image.open(source) as image:
                    # Some PSDs expose a broken layer sequence even though
                    # their first composite frame is readable.
                    try:
                        image.seek(0)
                    except EOFError:
                        pass
                    image.thumbnail(
                        (MAX_READER_IMAGE_EDGE, MAX_READER_IMAGE_EDGE), Image.Resampling.LANCZOS,
                    )
                    image.convert("RGB").save(target, "WEBP", method=6, quality=88)
        finally:
            Image.MAX_IMAGE_PIXELS = max_pixels


def _reject_retired_djvu(extension: str) -> None:
    if str(extension).lower().lstrip(".") == "djvu":
        raise RuntimeError("DJVU-to-PDF conversion is retired; use the native DJVU render/OCR worker")


def _run_ffmpeg(args: list[str], target: Path) -> None:
    run_checked([
        "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error", "-y", *args, str(target),
    ], timeout_seconds=MEDIA_COMMAND_TIMEOUT_SECONDS)


def _audio_opus_settings(source: Path) -> tuple[int, int]:
    """Match Opus to source channels and cap bitrate to avoid inflating speech."""
    channels, source_bps = 2, 0
    try:
        probe = media_probe(source)
        streams = probe.get("streams") if isinstance(probe, dict) else None
        media_format = probe.get("format") if isinstance(probe, dict) else None
        audio = [stream for stream in streams if stream.get("codec_type") == "audio"] if isinstance(streams, list) else []
        if len(audio) == 1:
            channels = 1 if int(audio[0].get("channels") or 2) == 1 else 2
            source_bps = int(audio[0].get("bit_rate") or 0)
        if source_bps <= 0 and isinstance(media_format, dict):
            source_bps = int(media_format.get("bit_rate") or 0)
            duration = float(media_format.get("duration") or 0)
            if source_bps <= 0 and duration > 0:
                source_bps = int(source.stat().st_size * 8 / duration)
    except Exception:
        return 2, 64
    ceiling, floor = (32, 24) if channels == 1 else (64, 32)
    if source_bps <= 0:
        return channels, ceiling
    return channels, max(floor, min(ceiling, round(source_bps * 0.6 / 1000)))


def _transcode_audio(source: Path, target: Path) -> None:
    channels, bitrate_kbps = _audio_opus_settings(source)
    _run_ffmpeg([
        "-i", str(source), "-map", "0:a:0", "-vn", "-sn", "-dn",
        "-map_metadata", "-1", "-c:a", "libopus", "-b:a", f"{bitrate_kbps}k", "-vbr", "constrained",
        "-compression_level", "10", "-application", "audio", "-ar", "48000", "-ac", str(channels),
    ], target)


def _transcode_video(source: Path, target: Path) -> None:
    _run_ffmpeg([
        "-i", str(source), "-map", "0:v:0", "-map", "0:a:0?", "-sn", "-dn",
        "-map_metadata", "-1", "-c:v", "libsvtav1", "-preset", "8", "-crf", "34",
        "-vf", "scale=w='min(1920,iw)':h='min(1080,ih)':force_original_aspect_ratio=decrease:force_divisible_by=2",
        "-pix_fmt", "yuv420p", "-c:a", "aac", "-b:a", "128k", "-ar", "48000", "-ac", "2",
        "-movflags", "+faststart",
    ], target)


def _transcode_audio_with_black_video(source: Path, target: Path) -> None:
    _run_ffmpeg([
        "-f", "lavfi", "-i", "color=c=black:s=640x360:r=1",
        "-i", str(source), "-map", "0:v:0", "-map", "1:a:0", "-shortest",
        "-map_metadata", "-1", "-c:v", "libsvtav1", "-preset", "8", "-crf", "34",
        "-pix_fmt", "yuv420p", "-c:a", "aac", "-b:a", "128k", "-ar", "48000", "-ac", "2",
        "-movflags", "+faststart",
    ], target)


def _convert_legacy_media(item: dict, source: Path, target: Path) -> None:
    ext = item["extension"]
    if (ext in {"ape", "wma", "amr", "aac", "flac", "m4a", "mpga", "wav", "mp3"}
            or (ext in {"asx", "asf"} and item.get("source_media_mode") == "audio")):
        _transcode_audio(source, target)
    elif ext in {"asx", "asf", "flv", "f4v", "rm", "rmvb", "mkv", "avi", "mpg", "mpeg",
                 "mts", "ts", "wmv", "mov", "mp4"}:
        if ext in {"rm", "rmvb"} and item.get("source_media_mode") == "audio":
            _transcode_audio_with_black_video(source, target)
        else:
            _transcode_video(source, target)
    else:
        raise ValueError(f"unsupported conversion extension: {ext}")


def _is_ole_xlsx(extension: str, source: Path) -> bool:
    return extension == "xlsx" and source.read_bytes()[:8] == OLE_SIGNATURE


def _prepare_office_source(item: dict, source: Path, work: Path) -> tuple[Path, str | None]:
    ext = item["extension"]
    explicit_password = item.get("source_password") or source_password(item.get("repo", ""), item.get("path", ""))
    password = explicit_password
    if not password and ext in {"xls", "xlsx"}:
        password = os.environ.get("READER_CONVERSION_PASSWORD", "")
    ole_xlsx = _is_ole_xlsx(ext, source)
    if not (password or ole_xlsx) or ext not in {"doc", "docx", "ppt", "pptx", "pps", "xls", "xlsx"}:
        return source, password
    import msoffcrypto

    with source.open("rb") as encrypted:
        document = None
        try:
            document = msoffcrypto.OfficeFile(encrypted)
        except Exception:
            if explicit_password:
                raise
        if document is not None and document.is_encrypted():
            if not password:
                raise RuntimeError(
                    "encrypted spreadsheet requires READER_CONVERSION_PASSWORD or a source password"
                )
            decrypted_source = work / f"decrypted.{ext}"
            document.load_key(password=password)
            with decrypted_source.open("wb") as decrypted:
                document.decrypt(decrypted)
            source = decrypted_source
    return source, password


def _convert_pdf(item: dict, source: Path, target: Path, password: str | None) -> None:
    if item.get("profile") == GBK_PDF_CONTRACT[0]:
        try:
            from .repair_gbk_pdf import repair_pdf
        except ImportError:
            from repair_gbk_pdf import repair_pdf
        repair_pdf(source, target)
    elif password:
        run_checked(["qpdf", f"--password={password}", "--decrypt", str(source), str(target)])
    else:
        shutil.copyfile(source, target)


def _convert_html(item: dict, source: Path, target: Path, work: Path, *,
                  web_typography: bool = False) -> None:
    source_url = item.get("source_url")
    if source_url:
        prepared = inline_html_resources(source, source_url, work, web_typography=web_typography)
    else:
        prepared = work / "sanitized.html"
        document = decode_html_source(source)
        prepared.write_text(
            sanitize_web_html(drop_html_scripts(document, web_typography=True)) if web_typography
            else sanitize_html(document), encoding="utf-8",
        )
    shutil.copyfile(prepared, target)


def _run_libreoffice(source: Path, output: Path, office_profile: str, output_format: str) -> None:
    run_checked([
        "libreoffice", "--headless", f"-env:UserInstallation={office_profile}",
        "--convert-to", output_format, "--outdir", str(output), str(source),
    ])


def _convert_doc(source: Path, target: Path, work: Path, office_profile: str) -> None:
    out = work / "office"
    out.mkdir()
    with source.open("rb") as handle:
        prefix = handle.read(256).lstrip(b"\xef\xbb\xbf\x00\t\r\n ")
    office_source = source
    if prefix.lower().startswith((b"<html", b"<!doctype html")):
        office_source = work / "source.html"
        shutil.copyfile(source, office_source)
        intermediate = work / "html-office"
        intermediate.mkdir()
        _run_libreoffice(office_source, intermediate, office_profile, "odt")
        office_source = intermediate / "source.odt"
        if not office_source.is_file():
            raise RuntimeError("LibreOffice produced no ODT from HTML source")
    _run_libreoffice(office_source, out, office_profile, "docx")
    produced = out / f"{office_source.stem}.docx"
    if not produced.exists():
        raise RuntimeError("LibreOffice produced no DOCX")
    shutil.move(produced, target)


def _convert_docx(source: Path, target: Path, work: Path, office_profile: str) -> None:
    try:
        with zipfile.ZipFile(source) as archive:
            archive.getinfo("word/document.xml")
        shutil.copyfile(source, target)
    except (zipfile.BadZipFile, KeyError):
        with source.open("rb") as handle:
            is_ole = handle.read(8) == OLE_SIGNATURE
        if not is_ole:
            raise
        out = work / "mislabeled-office"
        out.mkdir()
        mislabeled = work / "mislabeled.doc"
        shutil.copyfile(source, mislabeled)
        _run_libreoffice(mislabeled, out, office_profile, "docx")
        produced = out / "mislabeled.docx"
        if not produced.is_file():
            raise RuntimeError("LibreOffice produced no DOCX from mislabeled source")
        shutil.move(produced, target)


def _convert_office_html(ext: str, source: Path, target: Path, work: Path, office_profile: str) -> None:
    output = work / f"{ext}-html"
    output.mkdir()
    _run_libreoffice(source, output, office_profile, "html")
    generated = output / f"{source.stem}.html"
    if not generated.is_file():
        raise RuntimeError(f"LibreOffice produced no HTML from {ext.upper()}")
    document = generated.read_text(encoding="utf-8", errors="replace")
    target.write_text(inline_local_html_resources(document, output, output), encoding="utf-8")


def _spreadsheet_with_matching_suffix(ext: str, source: Path, work: Path, stem: str) -> Path:
    if _is_ole_xlsx(ext, source):
        renamed = work / f"{stem}.xls"
    elif ext == "xls" and zipfile.is_zipfile(source):
        with zipfile.ZipFile(source) as workbook:
            is_ooxml_workbook = "xl/workbook.xml" in workbook.namelist()
        if not is_ooxml_workbook:
            return source
        renamed = work / f"{stem}.xlsx"
    else:
        return source
    shutil.copyfile(source, renamed)
    return renamed


def _convert_office(item: dict, source: Path, target: Path, work: Path, office_profile: str) -> None:
    ext = item["extension"]
    if ext == "doc":
        _convert_doc(source, target, work, office_profile)
        return
    if ext == "docx":
        _convert_docx(source, target, work, office_profile)
        return
    if ext in {"odt", "rtf"}:
        _convert_office_html(ext, source, target, work, office_profile)
        return
    if item.get("profile") == SPREADSHEET_HTML_PROFILE:
        spreadsheet_source = _spreadsheet_with_matching_suffix(ext, source, work, "spreadsheet-source")
        convert_spreadsheet_to_html(spreadsheet_source, target, work, item)
        return

    out = work / "office-pdf"
    out.mkdir()
    if ext == 'pptx':
        try:
            from . import office_symbol_fonts
        except ImportError:
            import office_symbol_fonts
        office_source, _ = office_symbol_fonts.prepare(source, work)
    else:
        office_source = _spreadsheet_with_matching_suffix(ext, source, work, "source")
    _run_libreoffice(office_source, out, office_profile, "pdf")
    produced = out / f"{office_source.stem}.pdf"
    if not produced.is_file():
        raise RuntimeError("LibreOffice produced no PDF")
    shutil.move(produced, target)


def _convert_image_or_copy(item: dict, source: Path, target: Path) -> None:
    # Serve a CDN-friendly derivative without modifying the source repository.
    if item.get("reader_mode") == "image" and item.get("output_name", "").endswith(".webp"):
        convert_reader_image(source, target)
    else:
        shutil.copyfile(source, target)


def _convert_mhtml(source: Path, target: Path, web_typography: bool) -> None:
    if web_typography:
        mhtml_to_html(source, target, web_typography=True)
    else:
        mhtml_to_html(source, target)


def _convert_other_format(item: dict, source: Path, target: Path, work: Path, *,
                          web_typography: bool = False) -> None:
    ext = item["extension"]
    if ext in {"htm", "html"}:
        _convert_html(item, source, target, work, web_typography=web_typography)
    elif ext in {"txt", "md", "markdown", "vcf", "ini"}:
        shutil.copyfile(source, target)
    elif ext in {"jpg", "jpeg", "png", "gif", "bmp", "webp", "psd"}:
        _convert_image_or_copy(item, source, target)
    elif ext in {"epub", "mobi", "azw3", "fb2"} and item.get("reader_mode") == "foliate":
        shutil.copyfile(source, target)
    elif ext in {"mobi", "azw3", "fb2"}:
        run_checked(["ebook-convert", str(source), str(target), "--flow-size", "0"])
    elif ext == "chm":
        convert_chm(source, target, work)
    elif ext in {"tif", "tiff"}:
        convert_tiff(source, target, work)
    elif ext in {"mht", "mhtml"}:
        _convert_mhtml(source, target, web_typography)
    elif ext == "ps":
        run_checked([
            "gs", "-dBATCH", "-dNOPAUSE", "-sDEVICE=pdfwrite", "-dCompatibilityLevel=1.7",
            f"-sOutputFile={target}", str(source),
        ], timeout_seconds=POSTSCRIPT_COMMAND_TIMEOUT_SECONDS)
    elif ext in {"caj", "kdh", "nh"}:
        convert_caj_family(source, target, work)
    elif ext == "pdz":
        raise RuntimeError("PDZ requires local ssReader conversion and scripts/import_reader_converted_pdf.py")
    else:
        _convert_legacy_media(item, source, target)


def convert_file(item: dict, source: Path, target: Path, work: Path,
                 source_sha256: str = "", object_path: str = "", *, web_typography: bool = False) -> None:
    ext = item["extension"]
    _reject_retired_djvu(ext)
    if item.get("profile") == NATIVE_MEDIA_PROFILE:
        shutil.copyfile(source, target)
        return
    if item.get("transcode_media"):
        transcode = _transcode_audio if item["reader_mode"] == "audio" else _transcode_video
        transcode(source, target)
        return
    office_profile = (work / "libreoffice-profile").resolve().as_uri()
    source, password = _prepare_office_source(item, source, work)
    if ext == "pdf":
        _convert_pdf(item, source, target, password)
    elif ext in {"doc", "docx", "odt", "rtf", "ppt", "pptx", "pps", "odp", "xls", "xlsx", "csv", "ods", "wps"}:
        _convert_office(item, source, target, work, office_profile)
    else:
        _convert_other_format(item, source, target, work, web_typography=web_typography)


def normalized_office_pdf(source: Path, work: Path) -> Path:
    normalized = work / "normalized-office"
    normalized.mkdir()
    run_checked(["libreoffice", "--headless", "--convert-to", "docx", "--outdir", str(normalized), str(source)])
    docx = normalized / f"{source.stem}.docx"
    if not docx.is_file():
        raise RuntimeError("LibreOffice produced no normalized DOCX")
    pdf_dir = work / "normalized-pdf"
    pdf_dir.mkdir()
    run_checked(["libreoffice", "--headless", "--convert-to", "pdf", "--outdir", str(pdf_dir), str(docx)])
    pdf = pdf_dir / f"{source.stem}.pdf"
    if not pdf.is_file():
        raise RuntimeError("LibreOffice produced no normalized PDF")
    return pdf


def _validate_flat_output(path: Path, reader_mode: str) -> None:
    if reader_mode == "pdf" and not path.read_bytes()[:5] == b"%PDF-":
        raise RuntimeError("conversion output is not a PDF")
    if reader_mode == "html" and not path.read_bytes():
        raise RuntimeError("conversion output is empty HTML")
    if reader_mode in {"text", "markdown", "image"} and not path.read_bytes():
        raise RuntimeError("conversion output is empty")
    if reader_mode == "foliate" and path.stat().st_size == 0:
        raise RuntimeError("conversion output is empty")


def validate_output(path: Path, reader_mode: str, *, native_media=False) -> None:
    if not path.exists() or path.stat().st_size == 0:
        raise RuntimeError("conversion output is empty")
    if path.stat().st_size > MAX_SOURCE_BYTES:
        raise RuntimeError("conversion output exceeds size limit")
    if reader_mode == "epub":
        with zipfile.ZipFile(path) as archive:
            if archive.read("mimetype") != b"application/epub+zip":
                raise RuntimeError("conversion output is not an EPUB")
    elif reader_mode == "docx":
        with zipfile.ZipFile(path) as archive:
            names = set(archive.namelist())
            if "[Content_Types].xml" not in names or "word/document.xml" not in names:
                raise RuntimeError("conversion output is not a DOCX")
            if not archive.read("word/document.xml").strip():
                raise RuntimeError("DOCX document body is empty")
    elif reader_mode in {"audio", "video"}:
        validate_media = validate_native_media_output if native_media else validate_media_output
        validate_media(path, reader_mode)
    else:
        _validate_flat_output(path, reader_mode)


def validate_chm_epub(path: Path) -> None:
    with zipfile.ZipFile(path) as archive:
        try:
            container = ET.fromstring(archive.read("META-INF/container.xml"))
            rootfile = container.find(".//{*}rootfile")
            opf_path = rootfile.attrib["full-path"]
            package = ET.fromstring(archive.read(opf_path))
        except (KeyError, ET.ParseError, AttributeError) as exc:
            raise RuntimeError("converted CHM EPUB has no package document") from exc

        label = "converted CHM EPUB"
        manifest, spine = _epub_spine(package, label)
        readable_characters = 0
        base = posixpath.dirname(opf_path)
        for idref in spine:
            document_path = _epub_spine_path(manifest.get(idref), base, label)
            try:
                document = archive.read(document_path).decode("utf-8", "replace")
            except KeyError as exc:
                raise RuntimeError("converted CHM EPUB spine document is missing") from exc
            # CHM reports active content before attempting to parse the spine XML.
            _validate_epub_embeds(document, label)
            try:
                root = ET.fromstring(document)
            except ET.ParseError as exc:
                raise RuntimeError("converted CHM EPUB has malformed spine content") from exc
            readable_characters += _epub_body_characters(root)
        if readable_characters < 20:
            raise RuntimeError("converted CHM EPUB has no readable content")


def validate_office_pdf(path: Path, item: dict, work: Path, source: Path | None = None) -> None:
    text = command_output(["pdftotext", str(path), "-"])
    has_cjk_path = bool(CJK_RE.search(item.get("path", "")))
    if has_cjk_path and not CJK_RE.search(text):
        try:
            rasterize_pdf(path, work)
        except RuntimeError as exc:
            if (source is None or item.get("profile") not in {
                    "libreoffice-pdf-office-v2", "libreoffice-pdf-office-xlsx-v3", "libreoffice-pdf-symbols-v3"
                    } or "blank interior page" not in str(exc)):
                raise
            candidate = normalized_office_pdf(source, work)
            shutil.move(candidate, path)
            rasterize_pdf(path, work)
        validate_output(path, "pdf")
        return
    if not embedded_pdf_fonts(path):
        outline_pdf_fonts(path, work)
        validate_output(path, "pdf")


def _prepare_conversion_item(item: dict, source: Path, source_bytes: int) -> dict:
    if item.get("profile") == NATIVE_MEDIA_PROFILE:
        item = prepare_native_media_item(item, source)
    if item["extension"] in {"asx", "asf", "rm", "rmvb"}:
        item = dict(item)
        item["source_media_mode"] = source_media_mode(source)
        if item["extension"] in {"asx", "asf"}:
            if item["source_media_mode"] == "audio":
                item.update(profile=AUDIO_OPUS_PROFILE, reader_mode="audio", output_name="audio.webm")
            else:
                item.update(profile=VIDEO_AV1_PROFILE, reader_mode="video", output_name="video.mp4")
    if item["extension"] in {"mht", "mhtml"} and source_bytes > MAX_MHTML_SOURCE_BYTES:
        raise RuntimeError("MHTML source exceeds size limit")
    return item


def _artifact_location(item: dict, digest: str, reusable: dict | None) -> tuple[str, dict | None]:
    identity = reusable_object_key(
        digest, item["profile"], extension=item["extension"],
        source_revision=item["source_revision"], key=item["key"],
    )
    existing = (reusable or {}).get(identity)
    profile_path = object_profile_path(
        item["profile"], extension=item["extension"],
        source_revision=item["source_revision"], key=item["key"],
    )
    if item.get("output_name") == "page-manifest.json":
        profile_path = hashlib.sha256(
            f"{item['key']}\0{item['profile']}".encode("utf-8")
        ).hexdigest()[:16]
    reusable_path = existing.get("path") if existing else None
    object_path = reusable_path or f"objects/{digest[:2]}/{digest}/{profile_path}/{item['output_name']}"
    validate_storage_path(object_path)
    return object_path, existing


def _validate_artifact_output(path: Path, item: dict) -> None:
    if item.get("output_name") == "page-manifest.json":
        validate_page_manifest(path)
    else:
        validate_output(path, item["reader_mode"], native_media=item.get("profile") == NATIVE_MEDIA_PROFILE)


def _download_reusable_artifact(target: Path, item: dict, existing: dict) -> bool:
    try:
        asset_url = f"https://huggingface.co/datasets/{READER_ASSETS_REPO}/resolve/main/{existing['path']}"
        download_existing(asset_url, target, existing["sha256"])
    except Exception as error:
        if not is_remote_not_found(error):
            raise
        # The manifest can outlive the dataset object. Rebuild at the same
        # content-addressed path from the source.
        print(f"reusable Reader object missing; rebuilding "
              f"{item.get('repo', '')}/{item.get('path', item['key'])}")
        return False
    if target.stat().st_size != existing["bytes"]:
        raise RuntimeError("reusable reader artifact size mismatch")
    return True


def _install_staged_pages(temporary: Path, target: Path) -> None:
    staged_pages = temporary.parent / "pages"
    final_pages = target.parent / "pages"
    if not staged_pages.is_dir():
        raise RuntimeError("spreadsheet page stream is missing")
    if final_pages.exists():
        shutil.rmtree(final_pages)
    shutil.move(staged_pages, final_pages)


def _convert_artifact(item: dict, source: Path, target: Path, work: Path,
                      digest: str, object_path: str) -> None:
    temporary = work / item["output_name"]
    if item.get("output_name") == "page-manifest.json":
        convert_file(item, source, temporary, work, digest, object_path)
    else:
        convert_file(item, source, temporary, work)
    if item["reader_mode"] == "epub" and item["extension"] != "chm":
        sanitize_chm_epub(temporary, work)
    _validate_artifact_output(temporary, item)
    if item["extension"] in {"odt", "rtf", "chm"}:
        validate_html_content(temporary)
    if (item["extension"] in {"doc", "docx", "htm", "html", "ppt", "pptx", "pps", "odp",
                             "xls", "xlsx", "csv", "ods", "wps"}
            and item["reader_mode"] == "pdf" and item.get("output_name") != "page-manifest.json"):
        validate_office_pdf(temporary, item, work, source)
    validate_reader_content(temporary, item, work)
    if item.get("output_name") == "page-manifest.json":
        # Install pages before their manifest, while the artifact lock is held.
        _install_staged_pages(temporary, target)
    shutil.move(temporary, target)


def _ensure_artifact(item: dict, source: Path, target: Path, work: Path,
                     digest: str, object_path: str, existing: dict | None) -> bool:
    reused = existing is not None
    with artifact_lock(target):
        if target.exists():
            _validate_artifact_output(target, item)
            if item["extension"] == "chm":
                if item["reader_mode"] == "epub":
                    validate_chm_epub(target)
                else:
                    validate_html_content(target)
            validate_reader_content(target, item, work)
            if existing and file_sha256(target) != existing["sha256"]:
                raise RuntimeError("reusable reader artifact digest mismatch")
            return reused
        if existing:
            if _download_reusable_artifact(target, item, existing):
                _validate_artifact_output(target, item)
                validate_reader_content(target, item, work)
                return True
            reused = False
        _convert_artifact(item, source, target, work, digest, object_path)
        return reused


def _build_chapter_bundle(item: dict, source: Path, target: Path, work: Path,
                          bundle: Path, object_path: str) -> str:
    try:
        from . import epub_chapters
    except ImportError:
        import epub_chapters
    chapter_source = target
    if item["extension"] == "epub":
        # Preserve the original spine, text and links. Normalizing
        # an EPUB again can split chapters and alter source text.
        chapter_source = source
    elif item["extension"] in {"mobi", "azw3", "fb2"}:
        chapter_source = work / "chapter-source.epub"
        run_checked(["ebook-convert", str(source), str(chapter_source), "--flow-size", "0"],
                    timeout_seconds=EPUB_COMMAND_TIMEOUT_SECONDS)
        validate_output(chapter_source, "epub")
    # Calibre versions can produce different bytes under one profile. Hash all
    # resources so those builds never overwrite each other's immutable URLs.
    staged_chapters = work / "chapter-bundle"
    epub_chapters.build_bundle(
        chapter_source, staged_chapters,
        include_all_documents=item["extension"] == "chm",
        preserve_toc_targets=item["extension"] == "chm",
    )
    chapter_parent = (Path(*Path(object_path).parts[:3])
                      / epub_chapters.bundle_version(staged_chapters)
                      / f"{Path(object_path).parent.name}-{EPUB_CHAPTER_PROFILE}")
    chapter_dir = bundle / chapter_parent / EPUB_CHAPTER_BUNDLE_DIR
    with artifact_lock(chapter_dir):
        if not (chapter_dir / "chapter-manifest.json").is_file():
            chapter_dir.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(staged_chapters, chapter_dir)
    return (chapter_parent / EPUB_CHAPTER_BUNDLE_DIR / "chapter-manifest.json").as_posix()


def _validate_private_chm_input(item: dict, exact_source_bytes: int | None, digest: str,
                                source_bytes: int, pinned_path: Path) -> None:
    if (item['extension'] != 'chm' or exact_source_bytes is not None
            or not isinstance(digest, str) or not re.fullmatch('[0-9a-f]{64}', digest)
            or type(source_bytes) is not int or source_bytes <= 0
            or pinned_path.is_symlink() or not pinned_path.is_file()):
        raise ValueError('requires a private, verified CHM input')


def _acquire_source(item: dict, source: Path, exact_source_bytes: int | None,
                    exact_chm_input: tuple[Path, str, int] | None) -> tuple[str, int]:
    if exact_chm_input is None:
        download_options = {} if exact_source_bytes is None else {"exact_bytes": exact_source_bytes}
        return download_source(item["source_url"], source, **download_options)
    pinned_path, digest, source_bytes = exact_chm_input
    _validate_private_chm_input(item, exact_source_bytes, digest, source_bytes, pinned_path)
    shutil.copyfile(pinned_path, source)
    with source.open('rb') as stream:
        if source.stat().st_size != source_bytes or hashlib.file_digest(stream, 'sha256').hexdigest() != digest:
            raise ValueError('private CHM bytes differ from the pinned input')
    return digest, source_bytes


def convert_item(item: dict, bundle: Path, reusable: dict | None = None, *,
                 exact_source_bytes: int | None = None,
                 exact_chm_input: tuple[Path, str, int] | None = None) -> dict:
    # A stale generic queue must not download, reuse or create a derivative.
    # Native DjVu admission/probing belongs to the account render worker.
    _reject_retired_djvu(item["extension"])
    with tempfile.TemporaryDirectory(prefix="reader-convert-") as root:
        work = Path(root)
        source = work / f"source.{item['extension']}"
        digest, source_bytes = _acquire_source(
            item, source, exact_source_bytes, exact_chm_input)
        item = _prepare_conversion_item(item, source, source_bytes)
        object_path, existing = _artifact_location(item, digest, reusable)
        target = bundle / object_path
        target.parent.mkdir(parents=True, exist_ok=True)
        reused = _ensure_artifact(item, source, target, work, digest, object_path, existing)
        chapter_manifest_path = None
        chapter_bundle_error = None
        if needs_epub_chapters(item["extension"], item["reader_mode"], source_bytes):
            try:
                chapter_manifest_path = _build_chapter_bundle(item, source, target, work, bundle, object_path)
            except Exception as exc:
                chapter_bundle_error = f"{type(exc).__name__}: {exc}"
                print(f"warning: {item['repo']}/{item['path']}: EPUB chapter bundle skipped: "
                      f"{chapter_bundle_error}")
        result = {
            "key": item["key"], "status": "ready", "source_revision": item["source_revision"],
            "source_sha256": digest, "source_bytes": source_bytes,
            "source_extension": item["extension"], "profile": item["profile"],
            "reader_mode": item["reader_mode"], "path": object_path, "bytes": target.stat().st_size,
            "sha256": file_sha256(target), "reused": reused,
        }
        if (work / 'symbol-conversion.json').is_file():
            evidence = target.parent/'symbol-conversion.json'
            shutil.copyfile(work/'symbol-conversion.json', evidence)
            result['symbol_conversion'] = {'path': evidence.relative_to(bundle).as_posix(),
                'sha256': file_sha256(evidence), 'bytes': evidence.stat().st_size}
        if item["extension"] == "epub" and item["reader_mode"] == "pdf":
            result["fallback_path"] = object_path
        if item.get("output_name") == "page-manifest.json":
            result["page_stream"] = True
            result["page_count"] = json.loads(target.read_text(encoding="utf-8"))["page_count"]
        if chapter_manifest_path:
            result["chapter_manifest"] = chapter_manifest_path
            result["chapter_bundle_profile"] = EPUB_CHAPTER_PROFILE
        elif needs_epub_chapters(item["extension"], item["reader_mode"], source_bytes):
            result["chapter_bundle_profile"] = EPUB_CHAPTER_PROFILE
            result["chapter_bundle_error"] = chapter_bundle_error or "chapter bundle was not produced"
        return result


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--queue", type=Path, default=Path("output/reader-assets/queue.json"))
    parser.add_argument("--bundle", type=Path, default=Path("output/reader-assets/bundle"))
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    queue_data = load_json(args.queue)
    queue = queue_data.get("items", [])
    reusable = {} if queue_data.get("force_rebuild") else queue_data.get("objects", {})
    if args.bundle.exists():
        shutil.rmtree(args.bundle)
    args.bundle.mkdir(parents=True)
    results = []
    if args.dry_run:
        print(f"dry run: would convert {len(queue)} reader asset(s)")
    else:
        def convert(item):
            try:
                return convert_item(item, args.bundle, reusable)
            except Exception as exc:
                print(f"failed: {item['repo']}/{item['path']}: {type(exc).__name__}: {exc}")
                traceback.print_exc()
                return {
                    "key": item["key"], "status": "failed", "source_revision": item["source_revision"],
                    "source_extension": item["extension"], "profile": item["profile"],
                    "error": conversion_error_class(exc),
                }
        with concurrent.futures.ThreadPoolExecutor(max_workers=CONVERSION_WORKERS) as executor:
            results.extend(executor.map(convert, queue))
    bundle_data = {
        "version": 1,
        "results": results,
        "force_rebuild": bool(queue_data.get("force_rebuild")),
        "bucket_migration": bool(queue_data.get("bucket_migration")),
    }
    if queue_data.get("authoritative_snapshot") is True:
        bundle_data["active_keys"] = queue_data.get("active_keys", [])
        bundle_data["authoritative_snapshot"] = True
    (args.bundle / "bundle.json").write_bytes(canonical_json(bundle_data, pretty=True))
    failed = sum(item["status"] == "failed" for item in results)
    print(f"converted {len(results) - failed}; failed {failed}")
    return 1 if results and failed == len(results) else 0


if __name__ == "__main__":
    raise SystemExit(main())
