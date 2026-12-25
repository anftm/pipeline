#!/usr/bin/env python3
"""Shared contracts for incremental VoiceOfML reader assets."""

import json
import hashlib
import posixpath
import re
import urllib.parse
from pathlib import Path

MANIFEST_VERSION = 1
CHAPTER_MANIFEST_VERSION = 1
READER_ASSETS_REPO = "vomebook/Reader-Assets"
READER_ASSETS_BUCKET = "vomebook/reader-assets-v2"
MANIFEST_NAME = "manifest.json"
# Chapter manifests make multi-file books cheap to open: the Reader fetches the
# manifest and nearby chapters instead of downloading the complete archive.
# Native ebook chapter bundles include an on-demand full-text search index.
CHM_CHAPTER_SPLIT_BYTES = 16 * 1024 * 1024
EPUB_CHAPTER_BUNDLE_DIR = "epub-chapters"
EPUB_CHAPTER_PROFILE = "epub-chapters-v8-bucket"
SPREADSHEET_HTML_PROFILE = "libreoffice-native-html-spreadsheet-v1"
# Retained for validation of already-published image-stream manifests.
SPREADSHEET_PAGE_PROFILE = "libreoffice-html-pages-spreadsheet-v6"
SPREADSHEET_EXTENSIONS = frozenset({"xls", "xlsx", "csv", "ods"})
NATIVE_MEDIA_PROFILE = "native-media-cdn-v1"
AUDIO_OPUS_PROFILE = "ffmpeg-audio-opus-webm-v3"
VIDEO_AV1_PROFILE = "ffmpeg-video-mp4-av1-aac-v2"
BUCKET_NATIVE_MEDIA_EXTENSIONS = {
    **{extension: (NATIVE_MEDIA_PROFILE, "audio", f"audio.{extension}") for extension in (
        "mp3", "wav", "m4a", "flac", "mpga",
    )},
    **{extension: (NATIVE_MEDIA_PROFILE, "video", f"video.{extension}") for extension in (
        "mp4", "mov",
    )},
}
NATIVE_TEXT_EXTENSIONS = frozenset({"txt", "md", "markdown", "vcf", "ini"})
NATIVE_TEXT_PROFILES = frozenset({
    "strict-utf8-bom-v1", "strict-utf8-bom-v1-markdown-images-v1",
})
NATIVE_MEDIA_DIRECT_PROOFS = frozenset({"native-browser-media-codec-v1"})
NATIVE_TEXT_DIRECT_PROOFS = frozenset({
    "strict-utf8-worker-v1", "strict-utf8-ledger-v1",
    "strict-utf8-profile-v1", "strict-utf8-object-v1",
})
MAX_NATIVE_TEXT_SOURCE_BYTES = 512 * 1024 * 1024
NATIVE_MEDIA_EXTENSIONS = frozenset(BUCKET_NATIVE_MEDIA_EXTENSIONS)
BUCKET_NATIVE_EXTENSIONS = {
    "txt": ("native-text-v1", "text", "document.txt"),
    "md": ("native-markdown-v1", "markdown", "document.md"),
    "markdown": ("native-markdown-v1", "markdown", "document.md"),
    "jpg": ("native-image-webp-v1", "image", "document.webp"),
    "jpeg": ("native-image-webp-v1", "image", "document.webp"),
    "png": ("native-image-webp-v1", "image", "document.webp"),
    "bmp": ("native-image-webp-v1", "image", "document.webp"),
    "webp": ("native-image-webp-v1", "image", "document.webp"),
    "vcf": ("native-text-v1", "text", "document.txt"),
    "ini": ("native-text-v1", "text", "document.txt"),
}
CONVERTIBLE_EXTENSIONS = {
    "doc": ("libreoffice-docx-v2", "docx", "document.docx"),
    "docx": ("docx-native-v2", "docx", "document.docx"),
    "epub": ("foliate-original-v1", "foliate", "document.epub"),
    "htm": ("sanitized-html-v5", "html", "document.html"),
    "html": ("sanitized-html-v5", "html", "document.html"),
    "mobi": ("foliate-original-v1", "foliate", "document.mobi"),
    "azw3": ("foliate-original-v1", "foliate", "document.azw3"),
    "fb2": ("foliate-original-v1", "foliate", "document.fb2"),
    "odt": ("calibre-odt-html-v1", "html", "document.html"),
    "rtf": ("calibre-rtf-html-v1", "html", "document.html"),
    "chm": ("calibre-chm-epub-v4-source-text", "epub", "document.epub"),
    "ppt": ("libreoffice-pdf-office-v2", "pdf", "document.pdf"),
    "pptx": ("libreoffice-pdf-symbols-v3", "pdf", "document.pdf"),
    "pps": ("libreoffice-pdf-office-v2", "pdf", "document.pdf"),
    "odp": ("libreoffice-pdf-office-v2", "pdf", "document.pdf"),
    "xls": ("libreoffice-pdf-office-v2", "pdf", "document.pdf"),
    "xlsx": ("libreoffice-pdf-office-xlsx-v3", "pdf", "document.pdf"),
    "csv": ("libreoffice-pdf-office-v2", "pdf", "document.pdf"),
    "ods": ("libreoffice-pdf-office-v2", "pdf", "document.pdf"),
    "wps": ("libreoffice-pdf-office-v2", "pdf", "document.pdf"),
    "mht": ("sanitized-mhtml-v6", "html", "document.html"),
    "mhtml": ("sanitized-mhtml-v6", "html", "document.html"),
    "ps": ("ghostscript-pdf-v5", "pdf", "document.pdf"),
    "caj": ("caj-family-pdf-v2", "pdf", "document.pdf"),
    "kdh": ("caj-family-pdf-v2", "pdf", "document.pdf"),
    "nh": ("caj-family-pdf-v2", "pdf", "document.pdf"),
    # PDZ is a Chaoxing/ssReader container; conversion is done locally and
    # imported through the converted-PDF ingest tool rather than CI.
    "pdz": ("chaoxing-pdz-pdf-v1", "pdf", "document.pdf"),
    "ape": (AUDIO_OPUS_PROFILE, "audio", "audio.webm"),
    "aac": (AUDIO_OPUS_PROFILE, "audio", "audio.webm"),
    "wma": (AUDIO_OPUS_PROFILE, "audio", "audio.webm"),
    "amr": (AUDIO_OPUS_PROFILE, "audio", "audio.webm"),
    "asx": ("ffmpeg-media-auto-v1", "video", "video.mp4"),
    "flac": (AUDIO_OPUS_PROFILE, "audio", "audio.webm"),
    "m4a": (AUDIO_OPUS_PROFILE, "audio", "audio.webm"),
    "mpga": (AUDIO_OPUS_PROFILE, "audio", "audio.webm"),
    "wav": (AUDIO_OPUS_PROFILE, "audio", "audio.webm"),
    "flv": (VIDEO_AV1_PROFILE, "video", "video.mp4"),
    "f4v": (VIDEO_AV1_PROFILE, "video", "video.mp4"),
    "rm": (VIDEO_AV1_PROFILE, "video", "video.mp4"),
    "rmvb": (VIDEO_AV1_PROFILE, "video", "video.mp4"),
    "mkv": (VIDEO_AV1_PROFILE, "video", "video.mp4"),
    "avi": (VIDEO_AV1_PROFILE, "video", "video.mp4"),
    "mpg": (VIDEO_AV1_PROFILE, "video", "video.mp4"),
    "mpeg": (VIDEO_AV1_PROFILE, "video", "video.mp4"),
    "mts": (VIDEO_AV1_PROFILE, "video", "video.mp4"),
    "ts": (VIDEO_AV1_PROFILE, "video", "video.mp4"),
    "wmv": (VIDEO_AV1_PROFILE, "video", "video.mp4"),
    "asf": (VIDEO_AV1_PROFILE, "video", "video.mp4"),
    "mov": (VIDEO_AV1_PROFILE, "video", "video.mp4"),
    "mp4": (VIDEO_AV1_PROFILE, "video", "video.mp4"),
}
PROTECTED_PDF_CONTRACT = ("qpdf-decrypted-v1", "pdf", "document.pdf")
GBK_PDF_CONTRACT = ("gbk-font-repair-v2", "pdf", "document.pdf")
GBK_PDF_FOLDER = "A4 毛泽东主席/03-03 建国以来毛泽东文稿 林一章版"
GBK_PDF_MZDBL_FOLDER = "毛泽东著作"
GBK_PDF_REPAIR_FOLDERS = (
    "A1 马克思&恩格斯/01-04 马克思恩格斯全集 林一章新版",
    "A1 马克思&恩格斯/02-05 马克思恩格斯选集 林一章版",
    "A2 列宁/02-06 列宁选集 林一章版（博览网版）",
    "A3 斯大林/01-04 斯大林全集 林一章旧版",
    "A3 斯大林/02-01 斯大林选集 林一章旧版（博览网版）",
    "A4 毛泽东主席/02-03 毛泽东选集 林一章版 第一版",
    "A4 毛泽东主席/02-05 毛泽东选集 林一章版（博览网版）第二版",
    "其他/鲁迅/鲁迅全集 林一章版",
)
KNOWN_GBK_PDFS = {
    ("VoiceOfML/Teachers", f"{GBK_PDF_FOLDER}/{name}.pdf")
    for name in (
        "合订本", "第1册 (1949.9-1950.12)", "第2册 (1951.1-1951.12)",
        "第3册 (1952.1-1952.12)", "第4册 (1953.1-1954.12)",
        "第5册 (1955.1-1955.12)", "第6册 (1956.1-1957.12)",
        "第7册 (1958.1-1958.12)", "第8册 (1959.1-1959.12)",
        "第9册 (1960.1-1961.12)", "第10册 (1962.1-1963.12)",
        "第11册 (1964.1-1965.12)",
    )
} | {
    ("VoiceOfML/MZDBL-Library",
     f"{GBK_PDF_MZDBL_FOLDER}/毛泽东著作 建国以来毛泽东文稿{volume}.pdf")
    for volume in range(1, 12)
}


def known_gbk_pdf(repo: str, path: str) -> bool:
    return (repo, path) in KNOWN_GBK_PDFS or (
        repo == "VoiceOfML/Teachers" and isinstance(path, str) and path.lower().endswith(".pdf")
        and any(path.startswith(folder + "/") for folder in GBK_PDF_REPAIR_FOLDERS)
    )


PASSWORD_RE = re.compile(
    r"(?:密码|口令|password|passwd)\s*(?:[：:=]\s*|(?=[A-Za-z0-9]))"
    r"([^\s\]〕】）)},，；;]+)",
    re.IGNORECASE,
)
KNOWN_SOURCE_PASSWORDS = {
    ("VoiceOfML/MLMRL-Library", "基础入门书单/入门答疑/风正集.pdf"): "230505",
    ("VoiceOfML/MLMRL-Hub", "000269/1870520043_3072_风正集230220.pdf"): "230220",
    ("VoiceOfML/MLMRL-Hub", "001346/1870520043_15344_风正集230123.pdf"): "230123",
    ("VoiceOfML/MLMRL-Hub", "001346/1870520043_15348_风正集230505.pdf"): "230505",
}


def conversion_contract(extension: str, key: str = "") -> tuple[str, str, str]:
    return CONVERTIBLE_EXTENSIONS[extension]


def needs_epub_chapters(extension: str, reader_mode: str, source_bytes: int) -> bool:
    """All supported native ebook formats use the independently fetched chapter stream."""
    # CHM navigation includes groups and repeated fragment targets. The flat
    # chapter bundle cannot represent that tree; keep its repaired native EPUB.
    return ((extension in {"epub", "mobi", "azw3", "fb2"} and reader_mode == "foliate")
            or (extension == "chm" and reader_mode == "epub"))


def source_password(repo: str, path: str) -> str:
    match = PASSWORD_RE.search(path)
    if match:
        value = match.group(1)
        suffix = Path(path).suffix
        return value[:-len(suffix)] if suffix and value.lower().endswith(suffix.lower()) else value
    return KNOWN_SOURCE_PASSWORDS.get((repo, path), "")


def reusable_object_key(source_sha256: str, profile: str, *, extension: str = "",
                        source_revision: str = "", key: str = "") -> str:
    identity = f"{source_sha256}\0{profile}"
    if extension in {"htm", "html"}:
        identity += f"\0{source_revision}\0{key}"
    return identity


def object_profile_path(profile: str, *, extension: str = "", source_revision: str = "", key: str = "") -> str:
    if extension not in {"htm", "html"}:
        return profile
    context = hashlib.sha256(f"{source_revision}\0{key}".encode("utf-8")).hexdigest()[:16]
    return f"{profile}-{context}"


def validate_object_path(path: str) -> str:
    if (not isinstance(path, str) or not path.startswith("objects/") or "\\" in path
            or path.startswith("/") or any(part in {"", ".", ".."} for part in path.split("/"))):
        raise ValueError("invalid reader asset object path")
    return path


def validate_storage_path(path: str) -> str:
    """Validate immutable Reader objects, chapter objects, or lifecycle staging."""
    if isinstance(path, str) and path.startswith("staging/"):
        if "\\" in path or path.startswith("/") or any(part in {"", ".", ".."} for part in path.split("/")):
            raise ValueError("invalid reader staging path")
        return path
    if isinstance(path, str) and path.startswith("ebook-chapters/"):
        validate_object_path(path[len("ebook-chapters/"):])
        return path
    return validate_object_path(path)


def validate_chapter_manifest_path(path: str) -> str:
    """Accept chapter manifests stored under the legacy ebook-chapters prefix."""
    if isinstance(path, str) and path.startswith("ebook-chapters/"):
        validate_object_path(path[len("ebook-chapters/"):])
        return path
    return validate_object_path(path)


def validate_chapter_manifest(manifest: dict) -> dict:
    if not isinstance(manifest, dict) or manifest.get("version") != CHAPTER_MANIFEST_VERSION:
        raise ValueError("unsupported EPUB chapter manifest version")
    chapters = manifest.get("chapters")
    if manifest.get("kind") != "epub-chapters" or not isinstance(chapters, list) or not chapters:
        raise ValueError("invalid EPUB chapter manifest")
    seen = set()
    for index, chapter in enumerate(chapters, 1):
        _validate_epub_chapter(chapter, index, seen)
    toc = manifest.get("toc")
    if toc is not None:
        _validate_epub_toc(toc, len(chapters))
    search_index = manifest.get("search_index")
    if search_index is not None:
        _validate_epub_search_index(search_index)
    if manifest.get("fallback") is not None:
        validate_object_path(manifest["fallback"])
    return manifest


def _validate_epub_chapter(chapter, index, seen):
    if not isinstance(chapter, dict) or chapter.get("index") != index:
        raise ValueError("EPUB chapters must be ordered")
    path = chapter.get("path")
    if (not isinstance(path, str) or path.startswith("/") or "\\" in path
            or any(part in {"", ".", ".."} for part in path.split("/"))
            or not path.startswith("chapters/") or path in seen):
        raise ValueError("invalid EPUB chapter path")
    seen.add(path)
    _validate_epub_chapter_metadata(chapter)


def _validate_epub_chapter_metadata(chapter):
    if (not isinstance(chapter.get("title", ""), str)
            or not isinstance(chapter.get("bytes"), int) or chapter["bytes"] <= 0):
        raise ValueError("invalid EPUB chapter metadata")
    if not re.fullmatch(r"[0-9a-f]{64}", str(chapter.get("sha256", ""))):
        raise ValueError("invalid EPUB chapter digest")


def _validate_epub_toc(toc, chapter_count):
    if not isinstance(toc, list):
        raise ValueError("invalid EPUB TOC")
    for entry in toc:
        if (not isinstance(entry, dict) or not isinstance(entry.get("title"), str)
                or not entry["title"].strip()
                or type(entry.get("chapter")) is not int
                or not 1 <= entry["chapter"] <= chapter_count
                or type(entry.get("depth")) is not int or not 0 <= entry["depth"] <= 64
                or not isinstance(entry.get("fragment"), str)):
            raise ValueError("invalid EPUB TOC entry")


def _validate_epub_search_index(search_index):
    if not isinstance(search_index, dict):
        raise ValueError("invalid EPUB search index metadata")
    search_path = search_index.get("path")
    if (not isinstance(search_path, str) or search_path != "epub-search-index.json.gz"
            or search_index.get("bytes", 0) <= 0
            or not re.fullmatch(r"[0-9a-f]{64}", str(search_index.get("sha256", "")))):
        raise ValueError("invalid EPUB search index metadata")
    if "text_profile" in search_index and search_index["text_profile"] != "dom-text-v1":
        raise ValueError("unsupported EPUB search text profile")


def expected_native_text_profile(extension: str) -> str:
    ext = str(extension or "").lower().lstrip(".")
    return "strict-utf8-bom-v1-markdown-images-v1" if ext in {"md", "markdown"} else "strict-utf8-bom-v1"


def is_native_text_extension(extension: str) -> bool:
    return str(extension or "").lower().lstrip(".") in NATIVE_TEXT_EXTENSIONS


def is_native_browser_media_extension(extension: str) -> bool:
    return str(extension or "").lower().lstrip(".") in NATIVE_MEDIA_EXTENSIONS


def native_media_direct_allowed(extension: str, source_bytes) -> bool:
    """Browser-native media may bypass Opus/WebM or AV1/MP4 at any size."""
    return (str(extension or "").lower().lstrip(".") in NATIVE_MEDIA_EXTENSIONS
            and type(source_bytes) is int and source_bytes > 0)


def eligible_native_media_direct_checkpoint(entry) -> bool:
    return (valid_native_media_direct_checkpoint(entry)
            and native_media_direct_allowed(entry.get("extension"), entry.get("source_bytes")))


def valid_native_media_direct_checkpoint(entry) -> bool:
    if not isinstance(entry, dict):
        return False
    key = entry.get("key")
    repo, path = entry.get("repo"), entry.get("path")
    extension = entry.get("extension")
    if (not isinstance(key, str) or key.count("\0") != 1
            or not all(key.split("\0", 1))
            or repo != key.split("\0", 1)[0] or path != key.split("\0", 1)[1]
            or not isinstance(extension, str)
            or extension.lower().lstrip(".") not in NATIVE_MEDIA_EXTENSIONS
            or entry.get("mode") not in {"audio", "video"}):
        return False
    contract = BUCKET_NATIVE_MEDIA_EXTENSIONS.get(extension.lower().lstrip("."))
    if contract is None or (entry.get("mode"), entry.get("profile")) != (contract[1], contract[0]):
        return False
    source_bytes = entry.get("source_bytes")
    return (entry.get("proof") in NATIVE_MEDIA_DIRECT_PROOFS
            and re.fullmatch(r"[0-9a-f]{40}", str(entry.get("source_revision", ""))) is not None
            and re.fullmatch(r"[0-9a-f]{64}", str(entry.get("source_sha256", ""))) is not None
            and type(source_bytes) is int and source_bytes > 0)


def valid_native_direct_checkpoint(entry) -> bool:
    if not isinstance(entry, dict):
        return False
    extension = entry.get("extension")
    key = entry.get("key")
    if (not isinstance(key, str) or key.count("\0") != 1
            or not isinstance(extension, str)
            or extension.lower().lstrip(".") not in NATIVE_TEXT_EXTENSIONS):
        return False
    source_bytes = entry.get("source_bytes")
    return (entry.get("profile") == expected_native_text_profile(extension)
            and entry.get("proof") in NATIVE_TEXT_DIRECT_PROOFS
            and re.fullmatch(r"[0-9a-f]{40}", str(entry.get("source_revision", ""))) is not None
            and re.fullmatch(r"[0-9a-f]{64}", str(entry.get("source_sha256", ""))) is not None
            and entry.get("source_encoding") in {"utf-8", "utf-8-sig"}
            and (source_bytes is None or (type(source_bytes) is int
                 and 0 <= source_bytes <= MAX_NATIVE_TEXT_SOURCE_BYTES)))


def source_conversion_contract(repo: str, path: str, extension: str, source_bytes: int = 0):
    if extension in CONVERTIBLE_EXTENSIONS:
        return CONVERTIBLE_EXTENSIONS[extension]
    if extension == "pdf" and known_gbk_pdf(repo, path):
        return GBK_PDF_CONTRACT
    if extension == "pdf" and source_password(repo, path):
        return PROTECTED_PDF_CONTRACT
    return None


def bucket_conversion_contract(repo: str, path: str, extension: str, source_bytes: int = 0):
    """Return the contract used when moving every static Reader format to the bucket."""
    if extension == "pdf":
        special = source_conversion_contract(repo, path, extension, source_bytes)
        if special:
            return special
        return ("pdf-staging-v1", "pdf", "document.pdf")
    if extension in BUCKET_NATIVE_EXTENSIONS:
        return BUCKET_NATIVE_EXTENSIONS[extension]
    if extension in BUCKET_NATIVE_MEDIA_EXTENSIONS:
        return BUCKET_NATIVE_MEDIA_EXTENSIONS[extension]
    if extension in {"xls", "xlsx", "csv", "ods"}:
        return (SPREADSHEET_HTML_PROFILE, "html", "document.html")
    contract = source_conversion_contract(repo, path, extension, source_bytes)
    if contract and contract[1] in {"docx", "html", "text", "markdown", "image", "pdf", "foliate", "epub", "audio", "video"}:
        return contract
    return None


def conversion_dependencies(extension: str, reader_mode: str) -> dict:
    """Describe local-only conversion inputs that never become bucket objects."""
    if extension == "chm":
        return {"kind": "chm-expanded-html", "lifetime": "runner", "final_mode": reader_mode}
    if extension in {"mobi", "azw3", "fb2"} and reader_mode == "foliate":
        return {"kind": "temporary-epub", "lifetime": "runner", "final_mode": reader_mode}
    return {"kind": "none", "lifetime": "none", "final_mode": reader_mode}


def empty_manifest() -> dict:
    return {"version": MANIFEST_VERSION, "files": {}}


def _validate_ready_storage(entry):
    validate_storage_path(entry.get("path"))
    if "chapter_manifest" in entry:
        validate_chapter_manifest_path(entry["chapter_manifest"])
    if "fallback_path" in entry:
        validate_object_path(entry["fallback_path"])
    if entry.get("chapter_bucket") not in {None, READER_ASSETS_BUCKET}:
        raise ValueError("invalid chapter bucket")
    if "chapter_manifest" in entry and not entry["chapter_manifest"].endswith("/chapter-manifest.json"):
        raise ValueError("invalid chapter manifest path")
    if "chapter_manifest" in entry and entry.get("reader_mode") not in {"epub", "foliate", "pdf"}:
        raise ValueError("chapter manifest requires EPUB or PDF reader mode")


def _validate_manifest_entry(key, entry):
    if not isinstance(key, str) or not isinstance(entry, dict):
        raise ValueError("reader manifest file entries must be objects")
    status = entry.get("status", "ready")
    if status not in {"ready", "failed"}:
        raise ValueError("reader manifest file entry has invalid status")
    if status != "ready":
        return
    _validate_ready_storage(entry)
    if "reader_mode" in entry and entry.get("reader_mode") not in {"pdf", "epub", "foliate", "docx", "html", "text", "markdown", "image", "audio", "video"}:
        raise ValueError("reader manifest ready entry has invalid reader mode")
    if "bytes" in entry and (not isinstance(entry.get("bytes"), int) or entry["bytes"] <= 0):
        raise ValueError("reader manifest ready entry has invalid byte count")
    if "sha256" in entry and not re.fullmatch(r"[0-9a-f]{64}", str(entry.get("sha256", ""))):
        raise ValueError("reader manifest ready entry has invalid digest")


def validate_manifest(manifest: dict) -> dict:
    if not isinstance(manifest, dict) or manifest.get("version") != MANIFEST_VERSION:
        raise ValueError("unsupported reader manifest version")
    if not isinstance(manifest.get("files"), dict):
        raise ValueError("reader manifest files must be an object")
    if "orphans" in manifest and not isinstance(manifest["orphans"], dict):
        raise ValueError("reader manifest orphans must be an object")
    for key, entry in manifest["files"].items():
        _validate_manifest_entry(key, entry)
    for path, entry in manifest.get("orphans", {}).items():
        validate_object_path(path)
        if isinstance(entry, dict) and entry.get("path") not in {None, path}:
            raise ValueError("reader asset orphan path mismatch")
    return manifest


def decode_search_payload(data) -> list[dict]:
    if isinstance(data, list):
        return data
    if not isinstance(data, dict):
        return []
    repos, folders, records = data.get("rp", []), data.get("fd", []), []
    for item in data.get("rc", []):
        if not isinstance(item, list) or len(item) < 6:
            continue
        repo = repos[item[0]] if isinstance(item[0], int) and 0 <= item[0] < len(repos) else ""
        folder = folders[item[3]] if isinstance(item[3], int) and 0 <= item[3] < len(folders) else []
        record = {"Repo": repo, "File": item[1], "Extension": item[2], "Folder": folder, "Size": item[4]}
        if len(item) > 6 and isinstance(item[6], str) and item[6]:
            record["Storage"] = item[6]
        records.append(record)
    return records


def relative_path(record: dict) -> str:
    storage = record.get("Storage")
    if isinstance(storage, str) and storage:
        return storage
    name, extension = str(record.get("File") or ""), str(record.get("Extension") or "")
    filename = f"{name}.{extension}" if extension else name
    folders = [str(part) for part in (record.get("Folder") or [])]
    return posixpath.join(*folders, filename) if folders else filename


def asset_key(repo: str, path: str) -> str:
    return f"{repo}\0{path}"


UNSUPPORTED_CAJ_MARKERS = (
    'File is pure-text HN; cannot convert to pdf',
    'Unknown file type.',
    'struct.error: unpack requires a buffer of 12 bytes',
    'Command mutool returned non-zero exit status',
    'read length must be non-negative or -1',
    'unusual image offset',
)


def unsupported_caj_error(error: str) -> bool:
    return isinstance(error, str) and any(marker in error for marker in UNSUPPORTED_CAJ_MARKERS)


def unsupported_caj_failure(entry: dict) -> bool:
    if not isinstance(entry, dict) or entry.get('extension') not in {'caj', 'kdh', 'nh'}:
        return False
    if entry.get('failure_kind') == 'unsupported-source':
        return True
    return unsupported_caj_error(entry.get('error'))


UNSUPPORTED_EBOOK_MARKERS = (
    "KeyError: 'META-INF/container.xml'",
    'EPUB package is missing',
    'invalid EPUB package path',
    'ambiguous EPUB package path case',
    'BadZipFile',
    'File is not a zip file',
    'ET.ParseError',
    'ProfileValidationError',
)


def unsupported_ebook_error(error: str) -> bool:
    return isinstance(error, str) and (
        error.startswith('KeyError:') or any(marker in error for marker in UNSUPPORTED_EBOOK_MARKERS))


def unsupported_ebook_failure(entry: dict) -> bool:
    extension = entry.get('source_extension', entry.get('extension')) if isinstance(entry, dict) else None
    if extension not in {'epub', 'mobi', 'azw3', 'fb2'}:
        return False
    if entry.get('failure_kind') == 'unsupported-source':
        return True
    return unsupported_ebook_error(entry.get('error'))


def source_url(repo: str, revision: str, path: str) -> str:
    return f"https://huggingface.co/datasets/{repo}/resolve/{revision}/{urllib.parse.quote(path, safe='/')}"


def load_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def canonical_json(data: dict, *, pretty: bool = False) -> bytes:
    if pretty:
        text = json.dumps(data, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    else:
        text = json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return text.encode("utf-8")
