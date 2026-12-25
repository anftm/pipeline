#!/usr/bin/env python3
"""Build a sanitized, independently fetchable EPUB chapter bundle."""

import hashlib
import gzip
import html
import json
import posixpath
import re
import zipfile
from collections import Counter
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit
import xml.etree.ElementTree as ET
from html.parser import HTMLParser

MAX_CHAPTER_RESOURCES = 10000
MAX_CHAPTER_RESOURCE_BYTES = 512 * 1024 * 1024
MAX_CACHED_STYLESHEETS = 128
MAX_CACHED_STYLESHEET_BYTES = 1024 * 1024
SEARCH_TEXT_PROFILE = "dom-text-v1"

try:
    from .convert_reader_assets import (
        normalize_chapter_anchors, sanitize_css, sanitize_html_document, sanitize_xml_document,
    )
    from .ebook_toc_evidence import repair_inline_navigation_targets, repair_volume_targets
    from .reader_assets import canonical_json, validate_chapter_manifest
except ImportError:
    from convert_reader_assets import (
        normalize_chapter_anchors, sanitize_css, sanitize_html_document, sanitize_xml_document,
    )
    from ebook_toc_evidence import repair_inline_navigation_targets, repair_volume_targets
    from reader_assets import canonical_json, validate_chapter_manifest


def _zip_path(base: str, href: str) -> str:
    parsed = urlsplit(str(href or ""))
    if parsed.scheme or parsed.netloc:
        raise ValueError("external EPUB resource")
    path = unquote(parsed.path)
    # Reject scheme-looking or rooted paths even after decoding. Escaped
    # literal # and ? belong to the ZIP filename, not the URI delimiter.
    if re.match(r"^[A-Za-z][A-Za-z0-9+.-]*:", path):
        raise ValueError("external EPUB resource")
    result = posixpath.normpath(posixpath.join(base, path))
    if result.startswith(("/", "../")) or result == ".." or "\\" in result:
        raise ValueError("unsafe EPUB resource path")
    return result


def bundle_version(output: Path) -> str:
    """Include chapters and every resource in an immutable bundle identity."""
    digest = hashlib.sha256()
    for path in sorted(file for file in output.rglob('*') if file.is_file()):
        digest.update(path.relative_to(output).as_posix().encode('utf-8') + b'\0')
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()[:16]


def _safe_resource_path(path: str) -> str:
    def replace(match):
        value = match.group()
        return "_x00_" if value.lower() == "x00" else f"_x{ord(value):02x}_"

    return re.sub(r"x00|[\x00-\x1f\x7f]", replace, path, flags=re.IGNORECASE)


def _local_name(node) -> str:
    return node.tag.rsplit("}", 1)[-1].lower() if isinstance(node.tag, str) else ""


def _parse_package_xml(raw: bytes):
    """Parse package XML and repair undeclared prefixes used by old EPUBs."""
    raw = re.sub(rb"\s+xmlns:xmlns\s*=\s*(['\"])[^'\"]*\1", b"", raw,
                 flags=re.IGNORECASE)
    # Expat treats the commonly generated declaration ``encoding="utf8"``
    # differently from ``utf-8`` when non-ASCII text follows. Normalize only
    # that exact XML-declaration spelling; the bytes themselves remain intact.
    raw = re.sub(rb"^((?:\xef\xbb\xbf)?\s*<\?xml\b[^?]*?\bencoding\s*=\s*['\"])utf8(['\"])",
                 rb"\1utf-8\2", raw, count=1, flags=re.IGNORECASE)
    try:
        return ET.fromstring(raw)
    except ET.ParseError as error:
        message = str(error)
        if "invalid token" in message and re.search(rb"[\x00-\x08\x0b\x0c\x0e-\x1f]", raw):
            # Broken converters leak C0 control bytes that XML 1.0 forbids.
            return _parse_package_xml(re.sub(rb"[\x00-\x08\x0b\x0c\x0e-\x1f]", b"", raw))
        if "invalid token" in message and b"<!--" in raw:
            # Some converters generate comments containing the `--` sequence
            # (for example a title with "--"), which XML 1.0 rejects even
            # though ET would otherwise drop comment nodes from the tree.
            cleaned = re.sub(rb"<!--.*?-->", b"", raw, flags=re.S)
            if cleaned != raw:
                try:
                    return ET.fromstring(cleaned)
                except ET.ParseError:
                    pass
        if "unbound prefix" not in message:
            raise
        text = raw.decode("utf-8", "replace")
        match = re.search(r"<([A-Za-z_][\w.-]*)(?:\s[^>]*)?>", text, re.S)
        if not match:
            raise
        root_tag = match.group(1)
        declared = set(re.findall(r"xmlns:([A-Za-z_][\w.-]*)\s*=", match.group(0)))
        used = set(re.findall(r"(?<!xmlns:)([A-Za-z_][\w.-]*):[A-Za-z_][\w.-]*", text))
        # Namespace declaration attributes also match the prefix scanner as
        # ``xmlns:name``. The reserved ``xmlns`` and ``xml`` prefixes must
        # never be declared.
        missing = sorted(prefix for prefix in used
                         if prefix not in declared and prefix not in {root_tag, "xmlns", "xml"})
        if not missing:
            raise
        replacement = match.group(0)[:-1] + "".join(
            f' xmlns:{prefix}="urn:reader-repair:{prefix}"' for prefix in missing
        ) + ">"
        repaired = text[:match.start()] + replacement + text[match.end():]
        return ET.fromstring(repaired.encode("utf-8"))


def _node_text(node) -> str:
    return re.sub(r"\s+", " ", " ".join(node.itertext())).strip()


def _parse_navigation_xml(raw: bytes):
    try:
        return _parse_package_xml(raw)
    except ET.ParseError as error:
        if "undefined entity" not in str(error):
            raise
    # Broken EPUB navigation sometimes uses HTML named entities without a
    # declaration. Expand only known names to XML numeric references; do not
    # re-decode XML built-ins, numeric references, or unknown entity names.
    def numeric(match):
        entity = match.group(1)
        if entity is None:
            return match.group(0)
        name = entity.decode('ascii')
        value = html.entities.html5.get(name + ';')
        if value is None or name in {'amp', 'apos', 'gt', 'lt', 'quot'}:
            return match.group(0)
        return ''.join(f'&#{ord(char)};' for char in value).encode('ascii')
    return _parse_package_xml(re.sub(
        rb'<!\[CDATA\[.*?\]\]>|<!--.*?-->|<\?.*?\?>|&([a-zA-Z][a-zA-Z0-9]+);', numeric, raw, flags=re.S))


def _toc_candidate(item: dict, base: str, names: set[str], preferred_ncx: str | None):
    media_type = item.get("media-type", "").lower()
    is_nav = 'nav' in item.get('properties', '').split()
    spine_ncx = preferred_ncx is not None and item.get('id') == preferred_ncx
    if not (is_nav or spine_ncx or media_type == 'application/x-dtbncx+xml'):
        return None
    try:
        toc_path = _zip_path(base, item.get("href", ""))
    except ValueError:
        return None
    # EPUB2 names its navigation item via spine@toc. Some real packages
    # mark that exact NCX as text/xml; do not scan unrelated XML members.
    is_ncx = media_type == 'application/x-dtbncx+xml' or (spine_ncx and toc_path.lower().endswith('.ncx'))
    if toc_path not in names or not (is_ncx or is_nav):
        return None
    return toc_path, is_ncx


def _toc_entries(archive: zipfile.ZipFile, opf_path: str, manifest: dict, names: set[str],
                 readable: set[str], preferred_ncx: str | None) -> list[dict]:
    """Read the first usable navigation tree, independently of spine splits."""
    base = posixpath.dirname(opf_path)
    def priority(item):
        return ("nav" not in item.get("properties", "").split(), item.get('id') != preferred_ncx)
    candidates = sorted(manifest.values(), key=priority)
    fallback = []
    for item in candidates:
        candidate = _toc_candidate(item, base, names, preferred_ncx)
        if candidate is None:
            continue
        toc_path, is_ncx = candidate
        try:
            root = _parse_navigation_xml(archive.read(toc_path))
        except (ET.ParseError, LookupError):
            continue
        entries = _navigation_entries(root, toc_path, is_ncx)
        if any(entry['source_path'] in readable for entry in entries):
            return entries
        # Keep the existing repair path if neither nav nor NCX names a
        # readable document; do not let that mask an independently usable NCX.
        if not fallback:
            fallback = entries
    return fallback


def _first_element(nodes, name, default=None):
    return next((node for node in nodes if _local_name(node) == name), default)


def _nav_list_href(anchor, nested):
    href = anchor.get("href")
    if href:
        return href
    # An unlinked group shares its first child's destination.
    first = next((child for ol in nested for child in ol.iter()
                  if _local_name(child) == "a" and child.get("href")), None)
    return first.get("href") if first is not None else None


def _navigation_entries(root, toc_path, is_ncx):
    entries = []

    def add(label, href, depth):
        if not href:
            return
        try:
            target = _zip_path(posixpath.dirname(toc_path), href)
        except ValueError:
            # Broken generated books occasionally contain TOC targets that
            # escape the EPUB root. Do not let one unusable navigation entry
            # reject the readable spine or expose a path outside the bundle.
            return
        entries.append({"title": label, "source_path": target,
                        "fragment": unquote(urlsplit(href).fragment), "depth": depth})

    def ncx(parent, depth=0):
        for node in parent:
            if _local_name(node) != "navpoint":
                continue
            content = _first_element(node, "content")
            label = _first_element(node, "navlabel")
            if content is not None:
                add(_node_text(label) if label is not None else "", content.get("src"), depth)
            ncx(node, depth + 1)

    def nav_list(parent, depth=0):
        for li in parent:
            if _local_name(li) != "li":
                continue
            anchor = next((child for child in li if _local_name(child) in {"a", "span"}), None)
            nested = [child for child in li if _local_name(child) == "ol"]
            if anchor is not None:
                href = _nav_list_href(anchor, nested)
                add(_node_text(anchor), href, depth)
            for ol in nested:
                nav_list(ol, depth + 1)

    if is_ncx and _local_name(root) == "ncx":
        for node in root.iter():
            if _local_name(node) == "navmap":
                ncx(node)
    else:
        for nav in root.iter():
            kinds = nav.get("{http://www.idpf.org/2007/ops}type", "").split()
            if _local_name(nav) == "nav" and ("toc" in kinds or nav.get("role") == "doc-toc"):
                for ol in nav:
                    if _local_name(ol) == "ol":
                        nav_list(ol)
    return entries


def _placeholder_title(title: str) -> bool:
    return not title.strip() or title.strip().lower() in {"unknown text", "untitled", "unknown", "无标题"}


def _matches_anchor(node, fragment):
    return node.get("id") == fragment or node.get("name") == fragment


def _usable_node_title(node):
    text = _node_text(node)
    return text if text and len(text) <= 500 and not _placeholder_title(text) else ""


def _first_content_title(nodes):
    for node in nodes:
        if _local_name(node) in {"h1", "h2", "h3", "h4", "h5", "h6", "p"}:
            text = _usable_node_title(node)
            if text:
                return text
    return ""


def _target_title(document: str, fragment: str = "", *, root=None) -> str:
    if root is None:
        try:
            root = ET.fromstring(document)
        except ET.ParseError:
            return _document_title(document)
    body = _first_element(root.iter(), "body", root)
    nodes = list(body.iter())
    if fragment:
        start = next((i for i, node in enumerate(nodes) if _matches_anchor(node, fragment)), -1)
        if start < 0:
            return ""
        return _usable_node_title(nodes[start]) or _first_content_title(nodes[start:])
    text = _first_content_title(nodes)
    if text:
        return text
    title_node = _first_element(root.iter(), "title")
    title = _node_text(title_node) if title_node is not None else ""
    return "" if _placeholder_title(title) else title


COVER_TITLES = {"start", "cover", "titlepage", "title page", "封面", "扉页", "目录", "总目录"}


def _cover_like(record: dict) -> bool:
    title = str(record.get("title") or "").strip().lower()
    return (record.get("source_path", "").lower().endswith(("titlepage.xhtml", "cover.xhtml"))
            or title in COVER_TITLES)


def _fallback_toc(records: list[dict]) -> list[dict]:
    """A TOC whose only entry is the cover sends readers to a blank page."""
    toc = []
    for record in records:
        if _cover_like(record):
            continue
        title = str(record.get("title") or "").strip()
        if _placeholder_title(title):
            title = f"章节 {record['index']}"
        toc.append({"title": title, "chapter": record["index"], "fragment": "", "depth": 0})
    return toc


def _merged_chm_inline_targets(root):
    """Index exact book-internal labels with existing, unique merged page anchors."""
    ids = Counter()
    for node in root.iter():
        for value in {node.get('id'), node.get('name')} - {None, ''}:
            ids[value] += 1
    targets = {}
    for node in root.iter():
        if _local_name(node) != 'a':
            continue
        href = node.get('href') or ''
        if not re.fullmatch(r'#chm-page-[0-9]+', href):
            continue
        label = _normalized_label(''.join(node.itertext()))
        if label:
            targets.setdefault(label, set()).add(href[1:])
    return {label: values for label, values in targets.items()
            if len(values) == 1 and ids[next(iter(values))] == 1}


def _bundle_toc_title(entry, record, root):
    title = entry["title"]
    if _placeholder_title(title):
        title = _target_title(record["clean"], entry["fragment"], root=root)
    if _placeholder_title(title):
        document_title = _document_title(record["clean"])
        title = (document_title if document_title and not _placeholder_title(document_title)
                 else f"章节 {record['index']}")
    return title


def _merged_inline_fragment(source, root, fragment, title, inline_targets):
    if fragment or root is None or posixpath.basename(source) != 'chm-fallback.html':
        return fragment
    if source not in inline_targets:
        inline_targets[source] = _merged_chm_inline_targets(root)
    targets = inline_targets[source].get(_normalized_label(title), set())
    return next(iter(targets)) if len(targets) == 1 else fragment


def _bundle_toc_fragment(entry, root, title, inline_targets, preserve_targets,
                         shared_by_distinct_labels):
    fragment = entry["fragment"]
    if fragment and root is not None and not _has_anchor(root, fragment):
        # Keep a usable chapter destination when the source TOC points at
        # an anchor omitted by the source document or its sanitizer.
        fragment = ""
    if preserve_targets:
        return fragment
    if (root is not None and (not fragment or shared_by_distinct_labels)
            and not entry.get('verified_target')):
        fragment = usable_toc_fragment(root, fragment, title)
    return _merged_inline_fragment(entry['source_path'], root, fragment, title, inline_targets)


def bundle_toc(entries: list[dict], records: list[dict], *, preserve_targets: bool = False) -> list[dict]:
    by_source = {record["source_path"]: record for record in reversed(records)}
    toc = []
    documents, inline_targets = {}, {}
    label_by_target = {}
    for entry in entries:
        key = entry['source_path'], entry['fragment']
        label_by_target.setdefault(key, set()).add(_normalized_label(entry['title']))
    for entry in entries:
        record = by_source.get(entry["source_path"])
        if record is None:
            # Broken packages often put cover/nav pages in the TOC without
            # putting them in the readable spine. Preserve the actual spine
            # and omit only the unusable navigation item.
            continue
        if entry["source_path"] not in documents:
            try:
                documents[entry["source_path"]] = ET.fromstring(record["clean"])
            except ET.ParseError:
                documents[entry["source_path"]] = None
        root = documents[entry["source_path"]]
        title = _bundle_toc_title(entry, record, root)
        shared_by_distinct_labels = len(label_by_target[entry['source_path'], entry['fragment']]) > 1
        fragment = _bundle_toc_fragment(
            entry, root, title, inline_targets, preserve_targets, shared_by_distinct_labels)
        toc.append({"title": title, "chapter": record["index"],
                    "fragment": fragment, "depth": entry["depth"]})
    if (all(not item["fragment"] for item in toc)
            and all(_cover_like(next((r for r in records if r["index"] == item["chapter"]), {}))
                    for item in toc)):
        # Some packages declare only an unanchored cover/start page in their
        # navigation. A navigation tree with anchored destinations (including
        # a whole book packaged in one file) is real navigation and must stay.
        # Readable chapters exist, so rebuild an empty/cover-only navigation
        # from their titles rather than sending every reader to a blank cover.
        rebuilt = _fallback_toc(records)
        if rebuilt:
            return rebuilt
    return toc


def _normalized_label(value: str) -> str:
    return re.sub(r"[\s\u00a0]+", "", str(value or "")).casefold()


def _heading_score(text: str, label: str) -> int | None:
    if text == label:
        return 0
    if text.startswith(label) or label.startswith(text[: len(label)]):
        return 1
    if label in text:
        return 2
    return None


def _heading_node(root, title: str):
    """Find the heading a navigation label names, ignoring the source anchor.

    Some source packages point several navigation entries at the same in-page
    footnote anchor (duokan "note1"/"footnote1"), or at an anchor whose text is not
    the label. Trusting that anchor sends readers to the wrong poem or section, so a
    label that matches a heading in this document wins over a shared/generic anchor.
    """
    label = _normalized_label(title)
    if len(label) < 2:
        return None
    candidates = []
    for node in root.iter():
        if _local_name(node) not in {"h1", "h2", "h3", "h4", "h5", "h6", "p", "div"}:
            continue
        text = _normalized_label(_node_text(node) or node.get('title', ''))
        if not text or len(text) > 120:
            continue
        score = _heading_score(text, label)
        if score is not None:
            candidates.append((score, node))
    return _unique_best_heading(candidates)


def _unique_best_heading(candidates):
    if not candidates:
        return None
    best_score = min(score for score, _ in candidates)
    best = [node for score, node in candidates if score == best_score]
    return best[0] if len(best) == 1 else None


def _chapter_headings(clean: str) -> list[str]:
    """Normalized heading labels of one sanitized chapter, in document order.

    Sanitized MOBI/EPUB documents keep the `html:` prefix and often put the visible title in
    the `title` attribute of an empty heading element, so both shapes have to be read.
    """
    labels = []
    # Self-closing headings (<h1 title="..." />) are common in converted books, so match the
    # opening tag and treat the element as empty unless a body follows before the next tag.
    for match in re.finditer(r"<(?:html:)?h([1-6])\b([^>]*?)(?:/>|>(.*?)</(?:html:)?h\1>)",
                             clean, re.I | re.S):
        text = _normalized_label(re.sub(r"<[^>]+>", "", match.group(3) or ""))
        if not text:
            attribute = re.search(r'\btitle\s*=\s*"([^"]*)"', match.group(2))
            text = _normalized_label(attribute.group(1)) if attribute else ""
        if text:
            labels.append(text)
    return labels


def relocate_toc_entries(toc_entries: list[dict], records: list[dict]) -> list[dict]:
    """Correct repeated broken targets only when a unique heading owns the label."""
    paths = {record['source_path'] for record in records}
    by_label = {}
    for record in records:
        for heading in _chapter_headings(record.get('clean') or ''):
            by_label.setdefault(heading, set()).add(record['source_path'])
    destinations = Counter((entry['source_path'], entry['fragment']) for entry in toc_entries)
    return [_relocate_entry(entry, paths, by_label, destinations) for entry in toc_entries]


def _relocate_entry(entry, paths, by_label, destinations):
    source = entry['source_path']
    label = _normalized_label(entry['title'])
    matches = by_label.get(label, ())
    fragment = entry['fragment']
    # An existing path is not overridden by a heading alone unless the
    # source repeats its destination. Never cross chapters on fuzzy matches.
    if (len(matches) != 1 or source in matches or
            (source in paths and destinations[source, fragment] == 1)):
        return entry
    return dict(entry, source_path=next(iter(matches)), fragment='')


def _has_anchor(root, fragment):
    return any(_matches_anchor(node, fragment) for node in root.iter())


def usable_toc_fragment(root, fragment: str, title: str) -> str:
    """Return the anchor the reader should land on for this navigation label.

    A label that names a heading in this document is always preferred: sharing an anchor
    between entries (or pointing at a footnote/generic anchor) is what makes a directory
    jump land on the wrong verse. Without a matching heading the source anchor stays, and a
    missing anchor falls back to the chapter start.
    """
    node = _heading_node(root, title)
    if node is None:
        if not fragment:
            return ""
        return fragment if _has_anchor(root, fragment) else ""
    for key in ("id", "name"):
        value = str(node.get(key) or "").strip()
        if value:
            return value
    # A heading without an id cannot improve the source target. Do not let a
    # generic surrounding text match erase a valid merged-CHM page anchor.
    return fragment if _has_anchor(root, fragment) else ""


def _inline_targets_by_label(items, chapter_paths):
    result = {}
    for item in items:
        target = chapter_paths.get(item['source_path'])
        label = re.sub(r'\s+', ' ', item['title']).strip()
        if not target or not label:
            continue
        if item.get('fragment'):
            target += '#' + quote(item['fragment'], safe='')
        result.setdefault(label, set()).add(target)
    return result


def link_inline_toc(clean: str, record: dict, chapter_paths: dict[str, str],
                    records: list[dict], toc_entries: list[dict]) -> str:
    """Link plain paragraph TOCs found in EPUBs that omitted hrefs entirely."""
    candidates = _inline_targets_by_label(records, chapter_paths)
    candidates.update(_inline_targets_by_label(toc_entries, chapter_paths))
    targets = {label: next(iter(options)) for label, options in candidates.items() if len(options) == 1}
    if (len(targets) < 2 or re.search(r"<(?:html:)?a\b", clean, re.I)
            or not ("目录" in record.get("title", "")
                    or sum(clean.count(html.escape(title)) for title in targets) >= 2)):
        return clean
    paragraph = re.compile(r"(<(?:html:)?p\b[^>]*>)(\s*)([^<]+?)(\s*)(</(?:html:)?p>)", re.I)
    def replace(match):
        title = re.sub(r"\s+", " ", match.group(3)).strip()
        target = targets.get(title)
        if not target:
            return match.group(0)
        return (f'{match.group(1)}{match.group(2)}<a href="{html.escape(target, quote=True)}">'
                f'{match.group(3)}</a>{match.group(4)}{match.group(5)}')
    return paragraph.sub(replace, clean)


def _can_share_resource(path: str) -> bool:
    return Path(path).suffix.lower() in {
        ".avif", ".bmp", ".gif", ".jpeg", ".jpg", ".png", ".webp",
        ".eot", ".otf", ".ttf", ".woff", ".woff2",
    }


class _TextExtractor(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []
        self.skip_depth = 0

    def handle_starttag(self, tag, attrs):
        if tag.rsplit(":", 1)[-1].lower() in {"script", "style", "noscript"}:
            self.skip_depth += 1

    def handle_endtag(self, tag):
        if tag.rsplit(":", 1)[-1].lower() in {"script", "style", "noscript"} and self.skip_depth:
            self.skip_depth -= 1

    def handle_data(self, data):
        if not self.skip_depth:
            self.parts.append(data)


class _TitleExtractor(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []
        self.capture = False

    def handle_starttag(self, tag, attrs):
        if tag.rsplit(":", 1)[-1].lower() in {"title", "h1", "h2", "h3"} and not self.parts:
            self.capture = True

    def handle_endtag(self, tag):
        if tag.rsplit(":", 1)[-1].lower() in {"title", "h1", "h2", "h3"}:
            self.capture = False

    def handle_data(self, data):
        if self.capture:
            self.parts.append(data)


def _document_title(document: str) -> str:
    parser = _TitleExtractor()
    parser.feed(document)
    parser.close()
    return re.sub(r"\s+", " ", html.unescape(" ".join(parser.parts))).strip()


def _chapter_text(document: str) -> str:
    parser = _TextExtractor()
    parser.feed(document)
    parser.close()
    # HTMLParser already decoded markup references once. A second unescape
    # would turn displayed literals such as '&nbsp;' or '&#0' into other text.
    return re.sub(r"\s+", " ", " ".join(parser.parts)).strip()


def write_search_index(output: Path, chapters: list[dict]) -> dict:
    """Index exact verified chapter bytes; mark the DOM mapping convention."""
    search_chapters = []
    for chapter in chapters:
        data = (output / chapter["path"]).read_bytes()
        if len(data) != chapter["bytes"] or hashlib.sha256(data).hexdigest() != chapter["sha256"]:
            raise ValueError("chapter bytes differ before search indexing")
        search_chapters.append({"index": chapter["index"], "title": chapter["title"],
                                "path": chapter["path"], "text": _chapter_text(data.decode("utf-8"))})
    search_data = canonical_json({"version": 1, "kind": "epub-search-index",
                                 "text_profile": SEARCH_TEXT_PROFILE, "chapters": search_chapters})
    search_bytes = gzip.compress(search_data, mtime=0)
    target = output / "epub-search-index.json.gz"
    target.write_bytes(search_bytes)
    return {"path": target.name, "bytes": len(search_bytes),
            "sha256": hashlib.sha256(search_bytes).hexdigest(), "text_profile": SEARCH_TEXT_PROFILE}


def _zip_member(archive, path):
    """Resolve a package path without rejecting case-only directory mismatches."""
    if not isinstance(path, str) or not path:
        raise ValueError("invalid EPUB package path")
    names = archive.namelist()
    if path in names:
        return path
    matches = [name for name in names if name.casefold() == path.casefold()]
    if len(matches) == 1:
        return matches[0]
    if matches:
        raise ValueError("ambiguous EPUB package path case")
    raise KeyError(path)


def _read_package(archive):
    container = _parse_package_xml(archive.read(_zip_member(archive, "META-INF/container.xml")))
    rootfile = _first_element(container.iter(), "rootfile")
    if rootfile is None:
        raise ValueError("EPUB package is missing")
    opf_path = _zip_member(archive, rootfile.attrib.get("full-path", ""))
    opf = _parse_package_xml(archive.read(opf_path))
    manifest = {node.attrib.get("id", ""): node.attrib for node in opf.iter() if _local_name(node) == "item"}
    return opf_path, opf, manifest


def _chapter_document_paths(base, opf, manifest, include_all_documents):
    documents = _manifest_documents(base, manifest)
    spine = _spine_document_paths(base, opf, manifest, documents)
    if include_all_documents:
        return spine + [path for path in sorted(documents) if path not in spine]
    return spine


def _manifest_documents(base, manifest):
    documents = set()
    for item in manifest.values():
        if ("nav" in item.get("properties", "").split()
                or item.get("media-type", "").lower() not in {"application/xhtml+xml", "text/html"}):
            continue
        try:
            path = _zip_path(base, item.get("href", ""))
        except ValueError:
            # An out-of-root manifest item cannot be a valid EPUB chapter.
            continue
        documents.add(path)
    return documents


def _spine_document_paths(base, opf, manifest, documents):
    paths = []
    for ref in opf.iter():
        if _local_name(ref) != "itemref":
            continue
        item = manifest.get(ref.attrib.get("idref"))
        if not item or "nav" in item.get("properties", "").split():
            continue
        try:
            candidate = _zip_path(base, item.get("href", ""))
        except ValueError:
            continue
        if candidate in documents:
            paths.append(candidate)
    return paths


def _toc_titles(toc_entries):
    titles = {}
    for entry in toc_entries:
        if not _placeholder_title(entry["title"]):
            titles.setdefault(entry["source_path"], entry["title"])
    return titles


def _sanitize_chapter(archive, source_path):
    document = archive.read(source_path).decode("utf-8", "replace")
    try:
        clean = sanitize_xml_document(document)
    except RuntimeError as exc:
        if str(exc) != "EPUB XML content is malformed":
            raise
        # Some EPUBs label HTML as XHTML but contain recoverable HTML. Keep
        # the html/body document root so body ids and TOC anchors survive.
        clean = sanitize_xml_document(sanitize_html_document(document, allow_relative=True))
    return normalize_chapter_anchors(clean)


def _mark_chapter_resources(clean, source_path, names):
    resources = set()

    def rewrite(match):
        value = match.group(2)
        try:
            resource = _zip_path(posixpath.dirname(source_path), value)
        except ValueError as error:
            if str(error) == "unsafe EPUB resource path":
                return ""
            return match.group(0)
        if resource not in names or resource.lower().endswith((".xhtml", ".html", ".htm")):
            return match.group(0)
        resources.add(resource)
        safe_resource = _safe_resource_path(resource)
        return f'{match.group(1)}="../resources/__CHAPTER_RESOURCE__/{safe_resource}"'

    clean = re.sub(r'((?:src|href))=["\']([^"\'#]+)["\']', rewrite, clean, flags=re.I)
    return clean, resources


def _collect_chapter_records(archive, names, document_paths, titles):
    records = []
    resource_usage = Counter()
    for number, source_path in enumerate(document_paths, 1):
        if source_path not in names:
            # Keep readable chapters when a broken package has one stale spine entry.
            continue
        clean = _sanitize_chapter(archive, source_path)
        chapter_index = len(records) + 1
        clean, resources = _mark_chapter_resources(clean, source_path, names)
        title = titles.get(source_path) or _target_title(clean) or _document_title(clean) or f"章节 {number}"
        records.append({"index": chapter_index, "source_path": source_path,
                        "title": title, "clean": clean, "resources": resources})
        resource_usage.update(resources)
    if not records:
        raise ValueError("EPUB spine has no readable chapters")
    return records, resource_usage


def _rewrite_chapter_links(clean, source_path, chapter_paths):
    def rewrite(match):
        value = html.unescape(match.group(2))
        if value.startswith("#"):
            return match.group(0)
        try:
            original = _zip_path(posixpath.dirname(source_path), value)
            fragment = urlsplit(value).fragment
        except ValueError as error:
            if str(error) == "unsafe EPUB resource path":
                return ""
            return match.group(0)
        target = chapter_paths.get(original)
        if target is None:
            return match.group(0)
        if fragment:
            target += "#" + fragment
        return f'{match.group(1)}="{html.escape(target, quote=True)}"'

    return re.sub(r'(?<![\w:-])(href)\s*=\s*["\']([^"\']*)["\']', rewrite, clean, flags=re.I)


def _bundle_toc_entries(archive, opf_path, opf, manifest, names, document_paths,
                        verified_toc, preserve_toc_targets):
    if verified_toc is not None and not preserve_toc_targets:
        raise ValueError('verified TOC requires exact target preservation')
    if verified_toc is not None:
        return verified_toc
    spine = next((node for node in opf.iter() if _local_name(node) == 'spine'), None)
    return _toc_entries(
        archive, opf_path, manifest, names, names.intersection(document_paths),
        spine.get('toc') if spine is not None else None)


def _repair_toc_entries(toc_entries, records):
    # Keep a verified local navigation target ahead of heading heuristics.
    relocated = relocate_toc_entries(toc_entries, records)
    documents = {record['source_path']: record['clean'] for record in records}
    order = {record['source_path']: record['index'] for record in reversed(records)}
    resolve = lambda path, href: _zip_path(posixpath.dirname(path), href)
    confirmed = repair_volume_targets(toc_entries, documents, order, resolve)
    repaired = [fallback if exact is original else dict(exact, verified_target=True)
                for original, exact, fallback in zip(toc_entries, confirmed, relocated, strict=True)]
    # An explicit in-book contents page is stronger evidence than a legacy
    # NCX that lost its fragment or still points at a page-break anchor.
    return repair_inline_navigation_targets(repaired, documents, order, resolve)


def _cached_resource_bytes(archive, resource, resource_usage, cache):
    data = cache["data"].get(resource)
    if data is not None:
        return data
    data = archive.read(resource)
    if not resource.lower().endswith(".css"):
        return data
    data = sanitize_css(data.decode("utf-8", "replace")).encode("utf-8")
    if (resource_usage[resource] > 1
            and len(cache["data"]) < MAX_CACHED_STYLESHEETS
            and len(data) <= cache["remaining"]):
        cache["data"][resource] = data
        cache["remaining"] -= len(data)
    return data


def _write_chapter_resources(archive, output, record, clean, resource_usage, cache):
    resources = record["resources"]
    resource_bytes = sum(archive.getinfo(resource).file_size for resource in resources)
    if len(resources) > MAX_CHAPTER_RESOURCES or resource_bytes > MAX_CHAPTER_RESOURCE_BYTES:
        raise ValueError("EPUB chapter resource budget exceeded")
    for resource in sorted(resources):
        prefix = ("shared" if resource_usage[resource] > 1 and _can_share_resource(resource)
                  else f'chapter-{record["index"]:04d}')
        safe_resource = _safe_resource_path(resource)
        target = output / "resources" / prefix / safe_resource
        target.parent.mkdir(parents=True, exist_ok=True)
        data = _cached_resource_bytes(archive, resource, resource_usage, cache)
        if not target.exists():
            target.write_bytes(data)
        clean = clean.replace(f"../resources/__CHAPTER_RESOURCE__/{safe_resource}",
                              f"../resources/{prefix}/{safe_resource}")
    return clean


def _write_chapters(archive, output, records, inline_entries, resource_usage, include_resources):
    # Resolve links only after every readable spine item has its final name.
    # Original filenames cannot be used after chapters move into the bundle.
    chapter_paths = {}
    for record in records:
        chapter_paths.setdefault(record["source_path"], f'chapter-{record["index"]:04d}.xhtml')
    stylesheet_cache = {"data": {}, "remaining": MAX_CACHED_STYLESHEET_BYTES}
    chapters = []
    for record in records:
        index = record["index"]
        source_path = record["source_path"]
        clean = _rewrite_chapter_links(record["clean"], source_path, chapter_paths)
        clean = link_inline_toc(clean, record, chapter_paths, records, inline_entries)
        if include_resources:
            clean = _write_chapter_resources(
                archive, output, record, clean, resource_usage, stylesheet_cache)
        target = output / "chapters" / f"chapter-{index:04d}.xhtml"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(clean, encoding="utf-8")
        data = target.read_bytes()
        chapters.append({"index": index, "title": record["title"], "source_path": source_path,
                         "path": target.relative_to(output).as_posix(), "bytes": len(data),
                         "sha256": hashlib.sha256(data).hexdigest()})
    return chapters


def build_bundle(epub: Path, output: Path, *, fallback: str | None = None,
                 include_resources: bool = True, include_all_documents: bool = False,
                 preserve_toc_targets: bool = False, verified_toc: list[dict] | None = None) -> dict:
    """Write chapter files and return the validated manifest.

    The output directory contains only files intended for a dataset commit.
    """
    output.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(epub) as archive:
        names = set(archive.namelist())
        opf_path, opf, manifest = _read_package(archive)
        document_paths = _chapter_document_paths(posixpath.dirname(opf_path), opf, manifest, include_all_documents)
        toc_entries = _bundle_toc_entries(
            archive, opf_path, opf, manifest, names, document_paths, verified_toc, preserve_toc_targets)
        titles = _toc_titles(toc_entries)
        records, resource_usage = _collect_chapter_records(archive, names, document_paths, titles)
        if not preserve_toc_targets:
            toc_entries = _repair_toc_entries(toc_entries, records)
        toc = bundle_toc(toc_entries, records, preserve_targets=preserve_toc_targets)
        # Reuse the final, validated TOC destinations (including their anchors)
        # rather than re-inferring them for text-only in-book contents.
        inline_entries = [dict(item, source_path=records[item['chapter'] - 1]['source_path'])
                          for item in toc]
        chapters = _write_chapters(
            archive, output, records, inline_entries, resource_usage, include_resources)
    result = {"version": 1, "kind": "epub-chapters", "chapters": chapters,
              "search_index": write_search_index(output, chapters)}
    result["toc"] = toc
    if fallback:
        result["fallback"] = fallback
    validate_chapter_manifest(result)
    (output / "chapter-manifest.json").write_bytes(canonical_json(result, pretty=True))
    return result
