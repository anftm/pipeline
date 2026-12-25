#!/usr/bin/env python3
"""Read-only, bucket-qualified inventory and dependency graph for Reader GC."""

from __future__ import annotations

import argparse
import bisect
import functools
import gzip
import hashlib
import json
import posixpath
import re
import sys
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

try:
    from .reader_bucket_store import HubBucketStore, S3BucketStore
    from .shared import READER_ASSETS_BUCKET, PDF_OCR_INPUT_BUCKET, LEGACY_RETIRED_READER_BUCKETS
    from . import reader_lifecycle, ccrd_lifecycle, ccrd_bootstrap_retention, ccrd_raw_staging_pin
    from .reader_gc_stream import catalog_json
    from .reader_image_avif import avif_pages
except ImportError:
    from reader_bucket_store import HubBucketStore, S3BucketStore
    from shared import READER_ASSETS_BUCKET, PDF_OCR_INPUT_BUCKET, LEGACY_RETIRED_READER_BUCKETS
    import reader_lifecycle
    import ccrd_lifecycle
    import ccrd_bootstrap_retention
    import ccrd_raw_staging_pin
    from reader_gc_stream import catalog_json
    from reader_image_avif import avif_pages


# Ownership and reference observation are different scopes. Legacy archive and
# CCRD may retain Reader objects, but Reader GC never owns their deletion.
READER_BUCKETS = (READER_ASSETS_BUCKET,)
EXTERNAL_REFERENCE_BUCKETS = (PDF_OCR_INPUT_BUCKET, ccrd_lifecycle.BUCKET)
BUCKETS = (*READER_BUCKETS, *EXTERNAL_REFERENCE_BUCKETS)
# Retired Reader buckets keep historical provenance metadata; they are never
# inventoried or deleted and references to them do not pin live objects.
LEGACY_RETIRED_BUCKETS = frozenset(LEGACY_RETIRED_READER_BUCKETS)
CATALOG_REF = (READER_ASSETS_BUCKET, "reader-index/reader_catalog.json")
RETIREMENT_REF = (READER_ASSETS_BUCKET, "reader-index/v3/retirement.json")
ACKED = {"hf": True, "pages": True}
SCHEDULED_SCOPE = 'scheduled-retired-assets'
# Keep every extant base-catalog generation in the streaming projection and
# graph walk; this duration exceeds the entire representable datetime range.
KEEP_CATALOG_HISTORY = timedelta.max.days
MANAGED_PREFIXES = (
    "objects/", "ebook-chapters/", "staging/", "pages/", "documents/",
    "chapters/", "media/", "native/", "derived/",
    "reader-index/snapshots/",
)
READER_REFERENCE_PREFIXES = (*MANAGED_PREFIXES, "reader-index/")
OCR_INPUT_ROOT_PATTERN = r"objects/[0-9a-f]{2}/([0-9a-f]{64})/[0-9a-f]{16}/ocr-input"
OCR_INPUT_FILE_PATTERN = OCR_INPUT_ROOT_PATTERN + r"/page-[0-9]{6}\.png"
# Run journals are the audit trail of the collector itself, mirrored as Actions
# artifacts. Control receipts are small point-in-time records. They are
# deliberately retained even though no root references them.
RETAINED_PREFIXES = ("reader-index/gc/", "reader-index/reader_gc_acknowledgments.json")
PATH_FIELDS = {
    "path", "paths", "object", "fallback", "manifest", "manifest_path", "root",
    "new_path", "reader_assets_path", "ocr_manifest", "p", "o", "i", "w", "j", "r",
    "c", "f", "pd", "document", "stream", "text", "resources", "inputs", "outputs",
}
REFERENCE_FIELDS = PATH_FIELDS | {"references"}
SKIPPED_FIELDS = {"orphans", "source_url", "source_path", "source", "error", "observations", "components"}
BUCKET_FIELDS = {
    "p": "b", "o": "ob", "c": "cb", "f": "fb", "pd": "pdb",
    "i": "ibucket", "w": "wbucket", "j": "jbucket", "r": "rbucket",
    "reader_assets_path": "reader_assets_bucket",
}
MANIFEST_KINDS = {
    "pdf-pages", "image-page-stream", "image-pages", "pdf-render", "pdf-render-range",
    "pdf-ocr", "ebook-chapters", "pdf-derived-source", "office-document-stream",
    "spreadsheet-html-stream", "text-document-stream", "web-document-stream",
    "static-pdf-stream", "pdf-document-stream", "static-pdf-document-stream", "epub-chapters",
    "pdf-text-layer-index", "pdf-text-partition", "pdf-text-review",
    "pdf-reading", "pdf-preview-partition",
}


def managed_prefixes(bucket: str) -> tuple[str, ...]:
    return ccrd_lifecycle.MANAGED_PREFIXES if bucket == ccrd_lifecycle.BUCKET else MANAGED_PREFIXES


RETIRED_SWF_INDEX = re.compile(r"media/swf/index(?:-0[0-7])?\.json\Z")


def is_root(path: str, bucket: str | None = None) -> bool:
    if bucket == ccrd_lifecycle.BUCKET:
        return ccrd_lifecycle.is_root(path)
    name = posixpath.basename(path)
    if path.startswith((
            "reader-index/generations/", "reader-index/snapshots/") + RETAINED_PREFIXES):
        return False
    # SWF stays on its original dataset URL; its retired index is only
    # unreferenced managed data until the next collector removes it.
    if RETIRED_SWF_INDEX.fullmatch(path):
        return False
    return (path.startswith("reader-index/") and path.endswith((".json", ".json.gz"))) or (
        name == "index.json" or name.startswith("index-") and name.endswith(".json"))


def is_manifest(path: str) -> bool:
    name = posixpath.basename(path)
    return name.endswith("-manifest.json") or name.startswith("render-range-") and name.endswith(".json")


def decode(raw: bytes) -> dict:
    payload = json.loads(gzip.decompress(raw) if raw.startswith(b"\x1f\x8b") else raw)
    if not isinstance(payload, dict):
        raise ValueError("expected a JSON object")
    return payload


def _valid_object_path(path):
    return (path and not path.startswith("/") and "\\" not in path and "\0" not in path
            and all(part not in {".", "..", ""} for part in path.split("/")))


def _valid_retired_input(path, item, *, identity, pattern):
    match = re.fullmatch(pattern, path)
    return (match is not None and isinstance(item, dict) and item.get(identity) == path
            and item.get("bucket") == PDF_OCR_INPUT_BUCKET and item.get("source_sha256") == match[1])


def _skip_record_field(record, key, item):
    if key in SKIPPED_FIELDS:
        return True
    # Structured text resources can carry cross-bucket references.
    if key == "text":
        return not isinstance(item, (dict, list))
    return key == "path" and (record.get("kind") in {"pdf-render", "pdf-render-range"} or (
        record.get("repo") and "new_path" not in record and any(
            name in record for name in ("object", "manifest", "reader_assets_path"))))


def _valid_retirement_state(payload):
    return (payload.get("version") == 1
            and reader_lifecycle.dual_acked(payload.get('replacement_acks'))
            and isinstance(payload.get("resources"), list) and isinstance(payload.get("retired_paths"), list))


def _valid_acknowledgment(payload):
    current = payload.get("current")
    return (payload.get("version") == 1 and isinstance(current, dict)
            and isinstance(current.get("generation"), str) and isinstance(current.get("catalog_sha256"), str))


def _valid_progress_book_summary(item):
    return (isinstance(item, dict) and isinstance(item.get("generation"), str)
            and isinstance(item.get("pages"), list)
            and all(type(page) is int and page >= 1 for page in item["pages"]))


def _valid_progress_migration(item):
    return item is None or (isinstance(item, dict)
            and item.get("path") == "reader-index/pdf_ocr_progress.json"
            and type(item.get("bytes")) is int and item["bytes"] > 0
            and re.fullmatch(r"[0-9a-f]{64}", str(item.get("sha256", ""))) is not None)


def _valid_progress_index(payload):
    books = payload.get("books")
    migrated = payload.get("migrated_from")
    return (payload.get("version") == 1 and isinstance(books, dict)
            and all(isinstance(key, str) and _valid_progress_book_summary(item) for key, item in books.items())
            and _valid_progress_migration(migrated))


def _valid_progress_shard(payload):
    files = payload.get("files")
    key = payload.get("key")
    if payload.get("version") != 1 or not isinstance(key, str) or not key:
        return False
    if not isinstance(files, dict) or set(files) != {key}:
        return False
    entry = files[key]
    return (isinstance(entry, dict) and isinstance(entry.get("generation"), str)
            and isinstance(entry.get("pages"), dict)
            and all(isinstance(page, dict) and str(page.get("p")) == number
                    for number, page in entry["pages"].items()))


def _valid_task_state(payload):
    return (payload.get("version") == 1 and isinstance(payload.get("tasks"), dict)
            and isinstance(payload.get("days"), dict)
            and all(isinstance(task, dict) for task in payload["tasks"].values()))


def _valid_correction_proposal(payload):
    try:
        try:
            from .pdf_text_layer import sha
        except ImportError:
            from pdf_text_layer import sha
        for field in ("base_generation", "raw_sha256", "page_identity"):
            sha(payload.get(field))
        return (payload.get("version") == 1 and type(payload.get("page")) is int
                and payload["page"] >= 1 and isinstance(payload.get("replacements"), list)
                and isinstance(payload.get("evidence"), dict))
    except (ValueError, TypeError):
        return False


ROOT_KIND_RULES = {
    "reader-v3-retirement": (_valid_retirement_state, "invalid retirement state"),
    "reader-gc-acknowledgments": (_valid_acknowledgment, "invalid GC acknowledgment"),
    "pdf-ocr-progress-index": (_valid_progress_index, "invalid PDF OCR progress index"),
    "pdf-ocr-progress-book": (_valid_progress_shard, "invalid PDF OCR progress shard"),
    "reader-v3-automation": (_valid_task_state, "invalid v3 task state"),
    "reader-v3-correction-state": (_valid_task_state, "invalid v3 task state"),
    "pdf-text-correction": (_valid_correction_proposal, "invalid v3 correction proposal"),
}


def _versioned_root_error(payload, version_field, collection, error):
    return None if payload.get(version_field) == 1 and isinstance(payload.get(collection), dict) else error


def _catalog_schema_error(payload):
    if (payload.get("version") != 1 or payload.get("kind") != "reader-catalog"
            or not isinstance(payload.get("generations"), dict)):
        return "invalid catalog"
    current = payload.get("current")
    if not isinstance(current, dict) or current.get("generation") not in payload["generations"]:
        return "missing current catalog generation"
    return None


def _root_schema_error(payload, path):
    # The kind selects the schema ahead of any filename-based rule.
    rule = ROOT_KIND_RULES.get(payload.get("kind"))
    if rule is not None:
        valid, error = rule
        return None if valid(payload) else error
    if "lifecycle" in posixpath.basename(path):
        return None if isinstance(payload.get("orphans", {}), dict) else "invalid lifecycle"
    if path.endswith("reader_assets.json.gz"):
        return _versioned_root_error(payload, "v", "f", "invalid sidecar")
    if path.endswith("reader_catalog.json"):
        return _catalog_schema_error(payload)
    if path.endswith("reader_gc_state.json"):
        return _versioned_root_error(payload, "version", "orphans", "invalid GC state")
    return None if any(isinstance(payload.get(key), (dict, list)) for key in (
        "files", "resources", "leases", "generations")) else "unknown root schema"


def _root_entries_error(payload):
    # Every accepted root schema inherits these collection and entry checks.
    for key in ("files", "f", "resources", "leases", "generations"):
        entries = payload.get(key)
        if entries is None:
            continue
        if not isinstance(entries, (dict, list)):
            return "invalid root entries"
        entries = entries.values() if isinstance(entries, dict) else entries
        if any(not isinstance(entry, dict) for entry in entries):
            return "invalid root entry"
    return None


def _rollback_snapshot(entry):
    if (isinstance(entry, dict) and entry.get('withdrawal_reset_id')
            and not reader_lifecycle.dual_acked(entry.get('replacement_acks'))):
        return entry.get('snapshot')
    return None


def _valid_djvu_page_resources(payload, count, codec):
    images = payload.get("images")
    return (payload.get("source_format") == "djvu" and isinstance(images, list) and len(images) == count
            and all(isinstance(entry, dict)
                    and re.fullmatch(r"[0-9a-f]{64}", str(entry.get("sha256", "")))
                    and type(entry.get("bytes")) is int and entry["bytes"] >= 1
                    and (codec != "mixed" or entry.get("codec") in {"png", "webp", "jxl"})
                    for entry in images))


class ReferenceGraph:
    def __init__(self, store, include_input: bool = True, generation_grace_days: int = 0,
                 progress=None, workers: int = 8, max_rounds: int = 20, full_passes: int = 3,
                 deadline: float | None = None, processing_supersessions=None,
                 consumer_resources=(), *, verify_bootstrap_pins=False,
                 verify_collection_pins=False):
        if verify_bootstrap_pins and verify_collection_pins:
            raise ValueError('bootstrap report and collection pin verification are mutually exclusive')
        self.store = store
        self.include_input = include_input
        self.files = {}
        self.ordered = {}
        self.references = set()
        self.pending = set()
        self.seen = set()
        self.root_hashes = {}
        self.blockers = set()
        self.missing = set()
        self.ambiguous = set()
        self.trees = set()
        self.djvu_visual_sources = set()
        self.generation_grace_days = generation_grace_days
        self.catalog = {}
        self.retired_roots = set()
        self.retired_inputs = set()
        self.retired_input_roots = set()
        self.ignored_retired_pins = set()
        self.progress = progress or (lambda *args, **kwargs: None)
        self.workers = max(1, workers)
        self.max_rounds = max(1, max_rounds)
        self.full_passes = max(1, full_passes)
        self.deadline = deadline
        self.started = time.monotonic()
        self.lock = threading.Lock()
        self.origin = None
        # Per-origin facts are replaced whenever that origin is re-read, so a
        # root that changes during the scan is judged by its latest version.
        self.direct = {}
        self.handoffs = {}
        self.unreadable = {}
        self.failures = Counter()
        self.deferred = set()
        self.catalog_ids = set()
        self.retired_acked = set()
        self.fingerprints = {}
        self.root_names = {}
        self.expected_resources = {}
        self.bootstrap_pins = {} if verify_bootstrap_pins else None
        # Explicit collection mode: verify every observed raw staging pin's
        # declared members by content before the graph may authorize candidates.
        self.collection_pins = {} if verify_collection_pins else None
        self.observed_bootstrap_pin_paths = set()
        self.loaded_digests = {}
        self.resource_warnings = []
        self.external_pins = set()
        self.externally_traversed = set()
        self.active_external_pin = False
        self.released_processing = {}
        self.processing_supersessions = processing_supersessions or {}
        self.consumer_resources = {(item['bucket'], item['path']) for item in consumer_resources}

    def read_catalog(self, ref):
        parser = functools.partial(catalog_json, grace_days=self.generation_grace_days)
        if hasattr(self.store, "read_graph_json"):
            return self.store.read_graph_json(*ref, parser=parser)
        raw = self.store.read_bytes(*ref)
        return parser([raw], raw.startswith(b"\x1f\x8b"))

    def load(self, ref: tuple[str, str]) -> dict | None:
        try:
            if ref == CATALOG_REF:
                payload, digest = self.read_catalog(ref)
            elif (ref[0] == ccrd_lifecycle.BUCKET
                  and (ref[1] == 'control/cw0-publication-head.json'
                       or ref[1].startswith(('control/cw0-publications/', ccrd_raw_staging_pin.PIN_PREFIX)))):
                # These validators need complete documents, not graph projections.
                raw = self.store.read_bytes(*ref)
                if ref[1].startswith(ccrd_raw_staging_pin.PIN_PREFIX):
                    payload = ccrd_raw_staging_pin._json(raw, ccrd_raw_staging_pin.MAX_PIN, 'pin', canonical=True)
                else:
                    payload = decode(raw)
                digest = hashlib.sha256(raw).hexdigest()
            elif hasattr(self.store, "read_graph_json"):
                payload, digest = self.store.read_graph_json(*ref)
            else:
                raw = self.store.read_bytes(*ref)
                payload, digest = decode(raw), hashlib.sha256(raw).hexdigest()
        except Exception as error:
            # A permissions/transport failure must never resemble an empty root.
            status = getattr(getattr(error, "response", None), "status_code", None)
            detail = f" HTTP {status}" if status else ""
            with self.lock:
                self.unreadable[ref] = f"unreadable JSON: {ref[0]}:{ref[1]} ({type(error).__name__}{detail})"
                self.failures[ref] += 1
            return None
        with self.lock:
            self.unreadable.pop(ref, None)
            self.loaded_digests[ref] = digest
            etag = getattr(self.store, "read_etags", {}).get(ref)
            self.fingerprints[ref] = ("etag", etag) if etag else ("sha256", digest)
            if is_root(ref[1], ref[0]):
                self.root_hashes[ref] = digest
        return payload

    def note_checksum(self, ref, expected) -> bool:
        """Record a retained-resource drift; only runtime roles block.

        Provenance bytes (a converted document manifest) are advisory: the
        export's text and document identity are verified independently, so a
        rewritten manifest must not mark the whole graph incomplete.
        """
        # Only Reader-sidecar provenance is advisory. Anything inside the CCRD
        # bucket is an authoritative lifecycle document: a checksum mismatch
        # there can hide a corrupted release and must fail closed.
        if expected.get("role") == "provenance" and ref[0] != ccrd_lifecycle.BUCKET:
            with self.lock:
                self.resource_warnings.append(f"provenance checksum drifted: {ref[0]}:{ref[1]}")
            return False
        self.blockers.add(f"retained resource checksum mismatch: {ref[0]}:{ref[1]}")
        return True

    def handoff_resolved(self, generation) -> bool:
        return isinstance(generation, str) and (
            generation in self.catalog_ids or generation in self.retired_acked)

    def merge_catalog(self, payload: dict):
        self.catalog = payload
        self.catalog_ids.update(name for name in payload.get("generations", {}) if isinstance(name, str))
        for name, entry in (payload.get("retired_generations") or {}).items():
            if (isinstance(entry, dict) and entry.get("replacement_generation")
                    and reader_lifecycle.dual_acked(entry.get('replacement_acks'))):
                self.retired_acked.add(name)

    def merge_retirement(self, state: dict):
        for path, item in state.get("retired_inputs", {}).items():
            if _valid_retired_input(path, item, identity="path", pattern=OCR_INPUT_FILE_PATTERN):
                self.retired_inputs.add((PDF_OCR_INPUT_BUCKET, path))
            else:
                self.blockers.add("invalid retired OCR input identity")
        self._merge_retired_input_roots(state.get("retired_input_roots") or {})
        for path in state["retired_paths"]:
            if not isinstance(path, str) or not re.fullmatch(
                    r"reader-index/(?:v3/(?:promotions/[0-9a-f]{64}\.json|generations/[0-9a-f]{64}/catalog\.json|candidates/[0-9a-f]{64}\.json|history-replacements/derived-pdf/[0-9a-f]{64}/[0-9a-f]{64}/catalog\.json)|gc/image-history-catalog-parents/(?:v1/[0-9a-f]{64}\.json|v2/[0-9a-f]{64}\.json\.gz)|processing/[a-z0-9][a-z0-9_-]*\.json)", path):
                self.blockers.add("invalid retired root path")
            else:
                self.retired_roots.add((READER_ASSETS_BUCKET, path))

    def _merge_retired_input_roots(self, roots):
        for root, item in roots.items():
            if not _valid_retired_input(root, item, identity="root", pattern=OCR_INPUT_ROOT_PATTERN):
                self.blockers.add("invalid retired OCR input root")
                continue
            released_at = item.get('released_at')
            if released_at:
                try:
                    released = datetime.fromisoformat(str(released_at).replace('Z', '+00:00'))
                    if released.tzinfo is None:
                        raise ValueError('release time needs timezone')
                except ValueError:
                    self.blockers.add('invalid retired OCR input release time')
                    continue
                if datetime.now(timezone.utc) - released < timedelta(days=1):
                    continue
            self.retired_input_roots.add(root)

    def process(self, ref, payload):
        self.origin = ref
        self.active_external_pin = ref in self.external_pins
        if self.active_external_pin:
            self.externally_traversed.add(ref)
        self.direct[ref] = set()
        self.handoffs.pop(ref, None)
        self.released_processing.pop(ref, None)
        try:
            if not self.validate(payload, *ref):
                return
            if ref == CATALOG_REF:
                self.merge_catalog(payload)
            elif ref == RETIREMENT_REF:
                self.merge_retirement(payload)
            self.walk(payload, *ref)
        finally:
            self.origin = None
            self.active_external_pin = False

    def input_retired(self, ref) -> bool:
        if ref in self.retired_inputs:
            return True
        bucket, path = ref
        return (bucket == PDF_OCR_INPUT_BUCKET and path.endswith(".png")
                and path.rsplit("/", 1)[0] in self.retired_input_roots)

    def mark(self, bucket: str, path: str, *, tree: bool = False, external_pin: bool = False):
        if bucket not in BUCKETS:
            self.blockers.add(f"unsupported reference bucket: {bucket}")
            return
        if not _valid_object_path(path):
            self.blockers.add(f"invalid object path: {bucket}:{path}")
            return
        ref = (bucket, path)
        pinned = external_pin or self.active_external_pin
        if pinned:
            self.external_pins.add(ref)
        if self._record_reference(ref, tree=tree):
            self._schedule_document(ref)
            if bucket != ccrd_lifecycle.BUCKET:
                self._protect_bundle(bucket, path, tree=tree, external_pin=pinned)

    def _record_reference(self, ref, *, tree):
        """Record the reference and decide whether its target can be expanded now."""
        if self.input_retired(ref) and ref not in self.external_pins and not tree:
            return False
        self.references.add(ref)
        if not tree and self.origin is not None:
            self.direct.setdefault(self.origin, set()).add(ref)
        bucket, path = ref
        if bucket not in self.files:
            self.blockers.add(f"referenced bucket was not inventoried: {bucket}")
            return False
        if path not in self.files[bucket] and not tree:
            # Judged against the final inventory; may also appear later.
            self.deferred.add(ref)
            return False
        return True

    def _schedule_document(self, ref):
        bucket, path = ref
        graph_document = (ccrd_lifecycle.is_document(path) if bucket == ccrd_lifecycle.BUCKET else
                          is_manifest(path) or is_root(path) or path.startswith("reader-index/snapshots/"))
        if not graph_document:
            return
        if ref in self.seen:
            if ref not in self.external_pins or ref in self.externally_traversed:
                return
            self.seen.discard(ref)
        self.pending.add(ref)

    def _protect_bundle(self, bucket, path, *, tree, external_pin):
        # HTML/CSS/XHTML, fonts, media companions and manifest siblings are an
        # immutable bundle. Keep the whole bundle instead of parsing markup.
        root = path if tree else posixpath.dirname(path)
        if not root or is_root(path) or (bucket, root) in self.trees:
            return
        self.trees.add((bucket, root))
        prefix = root + "/"
        ordered = self.ordered[bucket]
        start = bisect.bisect_left(ordered, prefix)
        end = bisect.bisect_left(ordered, prefix + "\U0010ffff")
        for child in ordered[start:end]:
            child_ref = (bucket, child)
            self.references.add(child_ref)
            if external_pin:
                self.external_pins.add(child_ref)
            if is_manifest(child) and child_ref not in self.seen:
                self.pending.add(child_ref)

    def protect_historical_djvu_visuals(self, bucket: str, source: str):
        """Pin old reading images until an independent retirement protocol exists.

        A whole-source tree would also pin unrelated OCR-input metadata and make
        previously retired provenance look like a live missing reference. Only
        immutable visual paths are guarded; existing graphs still own OCR/text.
        """
        if (bucket, source) not in self.djvu_visual_sources:
            self.djvu_visual_sources.add((bucket, source))
        prefix = f"objects/{source[:2]}/{source}/"
        ordered = self.ordered.get(bucket, [])
        start, end = bisect.bisect_left(ordered, prefix), bisect.bisect_left(ordered, prefix + "\U0010ffff")
        for path in ordered[start:end]:
            if (
                    re.search(r"/(?:preview|pages)/page-[0-9]{6}\.(?:png|jxl|webp|jpeg|svg)$", path)
                    or path.endswith('/page-manifest.json')
                    or re.search(r"/preview/partition-[0-9]{6}-[0-9]{6}-manifest\.json$", path)):
                self.references.add((bucket, path))

    def path(self, value: str, bucket: str, origin: str, explicit: bool, field: str):
        tree = field == "root"
        relative = None
        if is_manifest(origin) and field in PATH_FIELDS:
            relative = posixpath.join(posixpath.dirname(origin), value)
            if value.startswith(("pages/page-", "chapters/chapter-", "resources/")) or (
                    relative in self.files.get(bucket, set())):
                self.mark(bucket, relative, tree=tree)
                return
        # A bucket-qualified CCRD reference can use its separate OCR namespace.
        ccrd_path = (bucket == ccrd_lifecycle.BUCKET and explicit
                     and value.startswith(ccrd_lifecycle.MANAGED_PREFIXES))
        if ccrd_path or value.startswith(READER_REFERENCE_PREFIXES):
            if explicit:
                self.mark(bucket, value, tree=tree)
            else:
                self._mark_unqualified(value, bucket, tree=tree)
        elif relative is not None and not value.startswith(("https:", "http:")):
            # Only manifests use bundle-relative paths. Index `path` fields
            # commonly describe upstream source files and are not object keys.
            self.mark(bucket, relative, tree=tree)

    def _contains_target(self, bucket, files, value, *, tree):
        if value in files:
            return True
        if not tree:
            return False
        prefix = value + "/"
        ordered = self.ordered.get(bucket)
        if ordered is None:
            return any(path.startswith(prefix) for path in files)
        index = bisect.bisect_left(ordered, prefix)
        return index < len(ordered) and ordered[index].startswith(prefix)

    def _mark_unqualified(self, value, bucket, *, tree):
        matches = [candidate for candidate, files in self.files.items()
                   if self._contains_target(candidate, files, value, tree=tree)]
        if len(matches) > 1:
            self.ambiguous.add(value)
        if not matches:
            # Retain a missing edge in the bucket inferred from the path.
            if "/ocr-input/" in value:
                bucket = PDF_OCR_INPUT_BUCKET
            elif value.lower().endswith(".jxl"):
                bucket = READER_ASSETS_BUCKET
            matches = [bucket]
        for candidate in matches:
            self.mark(candidate, value, tree=tree)

    def walk(self, value, bucket: str, origin: str, explicit: bool = False, field: str = ""):
        if bucket == ccrd_lifecycle.BUCKET and not field:
            self._walk_ccrd(value, origin)
        elif isinstance(value, dict):
            for item, target, qualified, key in self._project_record(value, bucket, origin, explicit):
                self.walk(item, target, origin, qualified, key)
        elif isinstance(value, list):
            for item in value:
                self.walk(item, bucket, origin, explicit, field)
        elif isinstance(value, str) and field in REFERENCE_FIELDS:
            self.path(value, bucket, origin, explicit, field)

    def _project_record(self, value, bucket, origin, explicit):
        """Select children lazily so each edge is walked before the next is projected."""
        kind = value.get("kind")
        if kind == "dataset-source":
            self._check_dataset_primary(value)
            return ()
        if (kind == "reader-reading-catalog" and "derived_pdf_redirects" in value
                and not self._walk_redirects(value, bucket, origin)):
            return ()
        if kind == "reader-v3-retirement":
            return ((value.get("resources", []), bucket, explicit, "resources"),)
        if kind == "reader-v3-automation":
            return self._project_automation(value, bucket, explicit)
        if origin.endswith("reader_catalog.json") and kind == "reader-catalog":
            return self._project_catalog(value, bucket, explicit)
        if (origin.startswith("reader-index/processing/") and value.get("status") == "released"
                and self._record_processing_handoff(value, bucket, origin)):
            return ()
        return self._project_fields(value, bucket, origin, explicit)

    def _walk_ccrd(self, value, origin):
        for ref in ccrd_lifecycle.references(value, origin):
            key = ref['bucket'], ref['path']
            previous = self.expected_resources.get(key)
            if previous and (previous['sha256'], previous['bytes']) != (ref['sha256'], ref['bytes']):
                self.blockers.add(f"conflicting retained resource identity: {key[0]}:{key[1]}")
                continue
            self.expected_resources[key] = ref
            if key in self.loaded_digests and self.loaded_digests[key] != ref['sha256']:
                self.note_checksum(key, ref)
            self.mark(*key, external_pin=True)

    def _check_dataset_primary(self, value):
        # A dataset original is outside the four-bucket graph. Log a bounded
        # fingerprint of its identity without exposing its path or revision.
        fingerprint = hashlib.sha256(repr(value).encode('utf-8', 'backslashreplace')).hexdigest()[:16]
        try:
            try:
                from .pdf_reading_v3 import validate_dataset_primary
            except ImportError:
                from pdf_reading_v3 import validate_dataset_primary
            repo, source_path = value.get('repo'), value.get('path')
            if not isinstance(repo, str) or not isinstance(source_path, str):
                raise ValueError('invalid dataset identity')
            validate_dataset_primary(value, repo + '\0' + source_path, value.get('sha256'))
        except (ValueError, TypeError, KeyError):
            self.blockers.add(f'invalid dataset primary: {fingerprint}')
        else:
            # Exact dataset revision availability must be checked under the fence.
            self.blockers.add(f'dataset primary availability not verified: {fingerprint}')

    def _walk_redirects(self, value, bucket, origin):
        try:
            try:
                from .reader_page_redirects import validated as validate_redirects
            except ImportError:
                from reader_page_redirects import validated as validate_redirects
            mappings = validate_redirects(value)
        except ValueError:
            self.blockers.add(f'invalid derived PDF redirects: {bucket}:{origin}')
            return False
        for old, new in mappings.items():
            self.path(old, READER_ASSETS_BUCKET, origin, True, 'path')
            self.path(new, READER_ASSETS_BUCKET, origin, True, 'path')
        return True

    def _project_automation(self, value, bucket, explicit):
        for task in value.get("tasks", {}).values():
            candidate = task.get("candidate") or {}
            if task.get("status") == "published" and (candidate.get("bucket"), candidate.get("path")) in self.retired_roots:
                continue
            task = dict(task)
            spec = dict(task.get("spec") or {})
            if spec.get("primary_source"):
                planned = spec.pop("primary", None)
                if isinstance(planned, dict):
                    target = (planned.get("bucket"), planned.get("path"))
                    if target[1] in self.files.get(target[0], set()):
                        yield planned, bucket, explicit, "primary"
            task["spec"] = spec
            yield task, bucket, explicit, "task"

    def _project_catalog(self, value, bucket, explicit):
        if 'redirect_sidecar_pending' in value:
            self.blockers.add('sidecar reconciliation is pending; deletion is not authorized')
        current = (value.get("current") or {}).get("generation")
        for generation in (value.get("generations") or {}).values():
            if isinstance(generation, dict) and reader_lifecycle.generation_live(
                    generation, current, grace_days=self.generation_grace_days):
                yield generation, bucket, explicit, "generation"
        for entry in (value.get('retired_generations') or {}).values():
            snapshot = _rollback_snapshot(entry)
            if snapshot:
                yield snapshot, bucket, explicit, 'snapshot'

    def _processing_supersession(self, ref, generation):
        supersession = self.processing_supersessions.get(ref)
        if supersession:
            current = self.catalog.get('current', {}).get('generation')
            accepted = self.catalog.get('generations', {}).get(current, {})
            if (supersession.get('record_sha256') != self.loaded_digests.get(ref)
                    or supersession.get('original_generation') != generation
                    or supersession.get('replacement_generation') != current
                    or supersession.get('sidecar_sha256') != accepted.get('sidecar_sha256')):
                self.blockers.add(f"processing supersession identity changed: {ref[0]}:{ref[1]}")
                return None
        return supersession

    def _record_processing_handoff(self, value, bucket, origin):
        """Return whether the replacement catalog owns this root's resources."""
        generation = value.get("generation")
        ref = (bucket, origin)
        supersession = self._processing_supersession(ref, generation)
        owner = self.origin or ref
        if self.handoff_resolved(generation) or supersession:
            if value.get('kind') == 'reader-processing-roots':
                self.released_processing[owner] = {
                    'generation': generation, 'sha256': self.loaded_digests.get(ref),
                    'operation': value.get('operation'), 'run': value.get('run'),
                    'released_at': value.get('released_at'),
                    **({'supersession': supersession} if supersession else {})}
            return True
        # Resolve against every catalog version read during the scan. Until
        # then keep walking the processing root to protect its resources.
        self.handoffs[owner] = generation
        return False

    def _walk_processing_roots(self, paths):
        # Keep existing processing metadata for the next publisher handoff.
        # Missing historical records use verified retirement receipts instead.
        if not isinstance(paths, list):
            return
        for path in paths:
            if (isinstance(path, str) and path.startswith("reader-index/processing/")
                    and path in self.files.get(READER_ASSETS_BUCKET, set())):
                if (READER_ASSETS_BUCKET, path) in self.retired_roots:
                    self.blockers.add(
                        f"retired processing root remains referenced: {path}")
                    continue
                self.mark(READER_ASSETS_BUCKET, path)

    def _field_bucket(self, record, key, item, origin):
        target = record.get(BUCKET_FIELDS.get(key, ""))
        if key == "o":
            # `ob` also means OCR object bytes in compact page entries.
            if not isinstance(target, str):
                target = record.get("obucket")
            if not target and origin.endswith("reader_assets.json.gz"):
                target = record.get("b")
        if isinstance(item, str) and not target:
            if key == 'i':
                return PDF_OCR_INPUT_BUCKET
            if key == 'j':
                if (item not in self.files.get(READER_ASSETS_BUCKET, set())
                        and item in self.files.get(PDF_OCR_INPUT_BUCKET, set())):
                    return PDF_OCR_INPUT_BUCKET
                return READER_ASSETS_BUCKET
        return target

    def _project_fields(self, value, bucket, origin, explicit):
        context = value.get("bucket")
        if context in LEGACY_RETIRED_BUCKETS:
            return
        if context is not None:
            if not isinstance(context, str) or context not in BUCKETS:
                self.blockers.add(f"invalid bucket in {bucket}:{origin}")
                return
            bucket, explicit = context, True
        for key, item in value.items():
            if key == "processing_roots":
                self._walk_processing_roots(item)
            elif not _skip_record_field(value, key, item):
                target = self._field_bucket(value, key, item, origin)
                if not isinstance(target, str):
                    yield item, bucket, explicit, key
                elif target in LEGACY_RETIRED_BUCKETS:
                    continue
                elif target in BUCKETS:
                    yield item, target, True, key
                else:
                    self.blockers.add(f"unsupported reference bucket: {target}")

    def validate(self, payload: dict, bucket: str, path: str) -> bool:
        ref = (bucket, path)
        expected = self.expected_resources.get(ref)
        if (expected and self.loaded_digests.get(ref) != expected['sha256']
                and self.note_checksum(ref, expected)):
            return False
        if bucket == ccrd_lifecycle.BUCKET:
            return self._validate_ccrd(payload, path)
        if is_root(path, bucket):
            error = _root_schema_error(payload, path) or _root_entries_error(payload)
            if error:
                self.blockers.add(f"{error}: {bucket}:{path}")
                return False
        elif is_manifest(path):
            return self._validate_manifest(payload, bucket, path)
        return True

    def _validate_ccrd(self, payload, path):
        try:
            declared = ccrd_lifecycle.references(payload, path)
        except (ValueError, KeyError, TypeError) as error:
            self.blockers.add(f"invalid CCRD lifecycle schema: {path} ({type(error).__name__})")
            return False
        if path.startswith(ccrd_raw_staging_pin.PIN_PREFIX):
            if self.bootstrap_pins is not None:
                if payload['kind'] != ccrd_raw_staging_pin.BOOTSTRAP_KIND:
                    self.blockers.add('raw staging pin member verification only supports v2 bootstrap pins')
                else:
                    self.bootstrap_pins[path] = len(ccrd_lifecycle.canonical(payload)), declared
            elif self.collection_pins is not None:
                if payload['kind'] != ccrd_raw_staging_pin.BOOTSTRAP_KIND:
                    self.blockers.add('raw staging pin member verification only supports v2 bootstrap pins')
                else:
                    self.collection_pins[path] = len(ccrd_lifecycle.canonical(payload)), declared
            else:
                self.blockers.add('raw staging pin member verification is report-only; collection remains blocked')
        return True

    def _validate_manifest(self, payload, bucket, path):
        kind = payload.get("kind")
        if kind not in MANIFEST_KINDS:
            self.blockers.add(f"unknown manifest kind: {bucket}:{path}")
            return False
        if kind in {"pdf-text-layer-index", "pdf-reading"}:
            if not self._validate_v3_manifest(payload, bucket, path):
                return False
        if not self._validate_avif_manifest(payload, bucket, path):
            return False
        if kind in {"pdf-pages", "image-page-stream", "image-pages"}:
            count = payload.get("page_count")
            if type(count) is not int or count < 1:
                self.blockers.add(f"invalid page count: {bucket}:{path}")
                return False
            if kind == "pdf-pages":
                return self._validate_pdf_pages(payload, bucket, path, count)
        return True

    def _validate_avif_manifest(self, payload, bucket, path):
        if not (path.startswith('pages/image/') and path.endswith('/page-manifest.json')):
            return True
        try:
            avif_pages(payload, path)
        except ValueError as error:
            self.blockers.add(f'{error} ({bucket})')
            return False
        # The normal manifest walk marks every validated relative page path
        # (including a missing child) from the bundle root.
        return True

    def _validate_v3_manifest(self, payload, bucket, path):
        try:
            try:
                from .pdf_reading_v3 import validate_text_manifest, validate_reading_manifest
            except ImportError:
                from pdf_reading_v3 import validate_text_manifest, validate_reading_manifest
            validator = validate_text_manifest if payload["kind"] == "pdf-text-layer-index" else validate_reading_manifest
            validator(payload)
            if (payload["kind"] == "pdf-reading" and payload["primary"]["kind"] == "djvu"
                    and payload["preview"].get("status") == "skipped"):
                # Keep historical visuals until a separate four-bucket
                # migration and consumer acknowledgment retire them.
                self.protect_historical_djvu_visuals(bucket, payload["source_sha256"])
        except (ValueError, KeyError, TypeError):
            self.blockers.add(f"invalid v3 manifest: {bucket}:{path}")
            return False
        return True

    def _validate_pdf_pages(self, payload, bucket, path, count):
        root = posixpath.dirname(path)
        codec = payload.get('codec', 'webp')
        if codec not in {'webp', 'jxl', 'png', 'mixed'}:
            self.blockers.add(f"unknown page codec: {bucket}:{path}")
            return False
        if codec in {'png', 'mixed'} and not _valid_djvu_page_resources(payload, count, codec):
            self.blockers.add(f'invalid mixed DjVu page resources: {bucket}:{path}')
            return False
        for number in range(1, count + 1):
            page_codec = payload['images'][number - 1]['codec'] if codec == 'mixed' else codec
            self.mark(bucket, f"{root}/pages/page-{number:06d}.{page_codec}")
        return True

    def inventory(self, bucket):
        self.progress("inventory", bucket=bucket)
        files = self.store.list_files(bucket, ("",))
        self.progress("inventory-complete", bucket=bucket, objects=len(files))
        return files

    def remember_bootstrap_paths(self, bucket, roots):
        if ((self.bootstrap_pins is not None or self.collection_pins is not None)
                and bucket == ccrd_lifecycle.BUCKET):
            self.observed_bootstrap_pin_paths.update(
                path for path in roots if path.startswith(ccrd_raw_staging_pin.PIN_PREFIX))

    def set_inventory(self, bucket, files):
        self.files[bucket] = files
        self.ordered[bucket] = sorted(files)
        self.root_names[bucket] = {path for path in files if is_root(path, bucket)}
        self.remember_bootstrap_paths(bucket, self.root_names[bucket])

    def _schedule_reads(self, pool, inflight, active_refs):
        while self.pending and len(inflight) < self.workers * 2:
            ref = self.pending.pop()
            if ref in active_refs or ref in self.seen:
                continue
            self.seen.add(ref)
            active_refs.add(ref)
            inflight[pool.submit(self.load, ref)] = ref

    def _finish_read(self, ref, payload):
        # A pin can queue a repeat during a read. A successful process() sees
        # the latest pin, and failures go through root_round's bounded retries.
        if payload is not None or ref not in self.seen:
            self.pending.discard(ref)
            self.seen.add(ref)
        if payload is not None:
            self.process(ref, payload)

    def drain(self, pool):
        # Keep every reader busy: one slow object must not stall a whole batch.
        inflight, active_refs, checked = {}, set(), 0
        while True:
            self._schedule_reads(pool, inflight, active_refs)
            if not inflight:
                return
            if self.deadline is not None and time.monotonic() > self.deadline:
                for future in inflight:
                    future.cancel()
                self.pending.update(inflight.values())
                raise TimeoutError("GC scan deadline reached")
            remaining = None if self.deadline is None else max(0, self.deadline - time.monotonic())
            done, _ = wait(inflight, timeout=min(30, remaining) if remaining is not None else 30,
                           return_when=FIRST_COMPLETED)
            for future in done:
                ref = inflight.pop(future)
                active_refs.remove(ref)
                self._finish_read(ref, future.result())
                checked += 1
                if checked % 1024 == 0:
                    print(f"GC graph: checked {len(self.seen)} roots/manifests; {len(self.pending)} pending; "
                          f"{time.monotonic() - self.started:.0f}s", flush=True)
                    self.progress("reference-traversal", checked=len(self.seen), pending=len(self.pending))

    def changed(self, ref) -> bool:
        recorded = self.fingerprints.get(ref)
        if recorded is None:
            return True
        listed = getattr(self.store, "root_etags", {}).get(ref[0], {})
        if recorded[0] == "etag" and ref[1] in listed:
            return listed[ref[1]] != recorded[1]
        try:
            actual = self.store.digest(*ref) if hasattr(self.store, "digest") else (
                hashlib.sha256(self.store.read_bytes(*ref)).hexdigest())
        except FileNotFoundError:
            return True
        except Exception as error:
            self.unreadable[ref] = f"root recheck failed: {ref[0]}:{ref[1]} ({type(error).__name__})"
            self.failures[ref] += 1
            return False
        return actual != self.root_hashes.get(ref)

    def protect_additions(self, bucket, added):
        for path in added:
            parent = posixpath.dirname(path)
            while parent:
                if (bucket, parent) in self.trees:
                    ref = (bucket, path)
                    self.references.add(ref)
                    if is_manifest(path) and ref not in self.seen:
                        self.pending.add(ref)
                    break
                parent = posixpath.dirname(parent)

    def list_roots(self, bucket):
        if bucket == ccrd_lifecycle.BUCKET:
            return {path for path in self.store.list_files(bucket, ('control/', 'current.json'))
                    if is_root(path, bucket)}
        if hasattr(self.store, "list_roots"):
            parents = {posixpath.dirname(path) + "/" for path in self.root_names.get(bucket, set())
                       if not path.startswith("reader-index/") and "/" in path}
            return set(self.store.list_roots(bucket, parents))
        return {path for path in self.store.list_files(bucket, ("",)) if is_root(path, bucket)}

    def _check_bucket_roots(self, bucket, work):
        roots = self.list_roots(bucket)
        self.root_names[bucket] = roots
        self.remember_bootstrap_paths(bucket, roots)
        for path in sorted(roots):
            ref = (bucket, path)
            if ref in self.retired_roots:
                continue
            if ref not in self.seen:
                work.add(ref)
                self.references.add(ref)
            elif ref not in self.unreadable and self.changed(ref):
                work.add(ref)

    def root_round(self, pool, round_number) -> bool:
        """Read every listed root at its current version; True when nothing changed."""
        self.drain(pool)
        work = set()
        for bucket in tuple(self.files):
            self.progress("root-inventory-recheck", bucket=bucket, round=round_number)
            self._check_bucket_roots(bucket, work)
        work.update(ref for ref in self.unreadable if self.failures[ref] < 3
                    and (ref[1] in self.root_names.get(ref[0], set())
                         or ref[1] in self.files.get(ref[0], set())))
        self.progress("root-content-recheck", roots=len(self.root_hashes), changed=len(work),
                      round=round_number)
        if not work and not self.pending:
            return True
        print(f"GC graph: round {round_number} re-reading {len(work)} new or changed roots; "
              f"{time.monotonic() - self.started:.0f}s", flush=True)
        self.seen.difference_update(work)
        self.pending.update(work)
        return False

    def full_pass(self) -> bool:
        """Refresh object existence; True unless it revealed roots in new locations."""
        new_roots = False
        for bucket in tuple(self.files):
            self.progress("inventory-refresh", bucket=bucket)
            latest = self.store.list_files(bucket, ("",))
            previous, known = self.files[bucket], self.root_names.get(bucket, set())
            self.files[bucket] = latest
            self.ordered[bucket] = sorted(latest)
            self.protect_additions(bucket, latest - previous)
            for protected_bucket, source in self.djvu_visual_sources:
                if protected_bucket == bucket:
                    self.protect_historical_djvu_visuals(bucket, source)
            roots = {path for path in latest if is_root(path, bucket)}
            self.remember_bootstrap_paths(bucket, roots)
            new_roots |= bool(roots - known)
            self.root_names[bucket] = known | roots
        for ref in list(self.deferred):
            if ref[1] in self.files.get(ref[0], set()):
                self.deferred.discard(ref)
                previous, self.origin = self.origin, None
                self.mark(*ref)
                self.origin = previous
        return not new_roots and not self.pending

    def converge(self, pool) -> bool:
        """Converge on roots with cheap root-only listings, then confirm with a full inventory."""
        rounds = 0
        for _ in range(self.full_passes):
            while True:
                rounds += 1
                if rounds > self.max_rounds:
                    return False
                try:
                    if self.root_round(pool, rounds):
                        break
                except TimeoutError:
                    raise
                except Exception as error:
                    self.blockers.add(f"root inventory recheck failed ({type(error).__name__})")
                    return True
            try:
                if self.full_pass():
                    return True
            except Exception as error:
                self.blockers.add(f"root inventory recheck failed ({type(error).__name__})")
                return True
        return False

    def _live_origin(self, ref):
        bucket, path = ref
        if ref in self.retired_roots and ref not in self.external_pins:
            return False
        inventory = self.root_names if is_root(path, bucket) else self.files
        return path in inventory.get(bucket, set())

    def _missing_target(self, ref):
        bucket, path = ref
        return ((not self.input_retired(ref) or ref in self.external_pins)
                and bucket in self.files and path not in self.files[bucket])

    def _retire_unpinned_processing(self, explicit):
        # A completed handoff lets the accepted catalog own the resources, but
        # metadata observers may still pin the released processing record.
        for ref in self.released_processing:
            if ref not in self.external_pins and ref not in explicit:
                self.retired_roots.add(ref)
                self.references.discard(ref)

    def finalize(self):
        explicit = set().union(*self.direct.values())
        self._retire_unpinned_processing(explicit)
        # A journaled retirement exempts stale OCR input edges, but a missing
        # external pin is still a blocker. Only live origins contribute to missing.
        self.ignored_retired_pins = {ref for ref in explicit if self.input_retired(ref)}
        self.missing = {ref for origin, refs in self.direct.items() if self._live_origin(origin)
                        for ref in refs if self._missing_target(ref)}
        for ref, message in self.unreadable.items():
            if self._live_origin(ref):
                self.blockers.add(message)
        for ref, generation in self.handoffs.items():
            if self._live_origin(ref) and not self.handoff_resolved(generation):
                self.blockers.add(f"released root lacks catalog handoff: {ref[0]}:{ref[1]}")

    def _inventory_buckets(self):
        if not self.include_input:
            self.blockers.add("input bucket inventory was explicitly skipped")
        try:
            self.store.root_predicate = is_root
        except AttributeError:
            pass
        for bucket in BUCKETS:
            if bucket == PDF_OCR_INPUT_BUCKET and not self.include_input:
                continue
            if self.deadline is not None and time.monotonic() >= self.deadline:
                self.blockers.add(f"GC scan deadline reached before {bucket} inventory")
                break
            try:
                self.set_inventory(bucket, self.inventory(bucket))
                print(f"GC graph: inventory {bucket} objects={len(self.files[bucket])}; "
                      f"{time.monotonic() - self.started:.0f}s", flush=True)
            except Exception as error:
                self.blockers.add(f"inventory unavailable: {bucket} ({type(error).__name__})")
        if self.deadline is not None and time.monotonic() >= self.deadline:
            self.blockers.add("GC scan deadline reached before root traversal")
        required = (READER_ASSETS_BUCKET, "reader-index/reader_assets.json.gz")
        if required[1] not in self.files.get(required[0], set()):
            self.blockers.add("canonical Reader sidecar is missing")

    def _seed_roots(self):
        # The catalog and retirement journal decide handoffs and retired
        # roots, so ingest them before scheduling any processing roots.
        for ref in (CATALOG_REF, RETIREMENT_REF):
            if ref[1] in self.files.get(ref[0], set()):
                self.references.add(ref)
                self.seen.add(ref)
                payload = self.load(ref)
                if payload is not None:
                    self.process(ref, payload)
        for bucket, roots in self.root_names.items():
            for path in sorted(roots):
                ref = (bucket, path)
                if ref not in self.retired_roots and ref not in self.seen:
                    self.references.add(ref)
                    self.pending.add(ref)
        for ref in sorted(self.consumer_resources):
            self.mark(*ref)

    def build(self) -> dict:
        self._inventory_buckets()
        timed_out = False
        pool = ThreadPoolExecutor(max_workers=self.workers)
        try:
            if self.deadline is not None and time.monotonic() >= self.deadline:
                raise TimeoutError('GC scan deadline reached')
            self._seed_roots()
            if not self.converge(pool):
                self.blockers.add(f"root inventory did not stabilize after {self.max_rounds} rounds")
        except TimeoutError:
            timed_out = True
            self.blockers.add(f"GC scan deadline reached with {len(self.pending)} unread roots/manifests")
        finally:
            # A context-manager __exit__ would call shutdown(wait=True),
            # silently waiting for slow S3 requests after our deadline.
            pool.shutdown(wait=not timed_out, cancel_futures=timed_out)
        # A timed-out worker may still finish a network call and mutate graph
        # bookkeeping. Do not touch shared graph state until it has stopped.
        if timed_out:
            report = {'version': 1, 'mode': 'report-only', 'graph_complete': False,
                      'blockers': ['GC scan deadline reached; partial inventory discarded'],
                      'buckets': {}, 'deletion_authorized': False, 'workers_may_still_be_running': True,
                      'consistency': 'deadline reached; partial inventory discarded'}
            if self.bootstrap_pins is not None:
                report['verified_bootstrap_pins'] = []
            elif self.collection_pins is not None:
                report['verified_collection_pins'] = []
            return report
        self.finalize()
        return self._report()

    def _bucket_candidates(self, unreferenced, retired, complete):
        if not complete or self.bootstrap_pins is not None:
            return []
        return sorted(set(unreferenced) | set(retired))

    def _bucket_report(self, bucket, files, complete):
        managed = managed_prefixes(bucket)
        retired, unreferenced, retained, unmanaged = [], [], [], []
        referenced = 0
        for path in files:
            ref = (bucket, path)
            # Journals and control receipts are reported even when referenced.
            is_retained = path.startswith(RETAINED_PREFIXES)
            if is_retained:
                retained.append(path)
            if ref in self.references:
                referenced += 1
                continue
            # Retirement is independent of the managed content prefixes.
            is_retired = ref in self.retired_roots
            if is_retired:
                retired.append(path)
            if path.startswith(managed):
                unreferenced.append(path)
            elif not is_retired and not is_retained:
                unmanaged.append(path)
        formats = Counter(
            "".join(Path(path).suffixes[-2:]).lower() if path.endswith(".gz")
            else Path(path).suffix.lower() or "(none)" for path in files)
        return {
            "objects": len(files),
            "referenced": referenced,
            "formats": dict(sorted(formats.items())),
            "unreferenced": sorted(unreferenced),
            "retired": sorted(retired),
            "retained": sorted(retained),
            "candidates": self._bucket_candidates(unreferenced, retired, complete),
            "unmanaged": sorted(unmanaged),
        }

    def _bootstrap_verification(self):
        verification = {}
        if self.bootstrap_pins is None:
            return verification
        verification['verified_bootstrap_pins'] = []
        if self.observed_bootstrap_pin_paths != self.bootstrap_pins.keys():
            self.blockers.add('not every observed raw staging pin was validated as a v2 bootstrap root')
        if not self.blockers:
            try:
                verification['verified_bootstrap_pins'] = ccrd_bootstrap_retention.verify_closure(
                    self.store, self.bootstrap_pins, deadline=self.deadline)
            except ccrd_bootstrap_retention.VerificationError as error:
                self.blockers.add(str(error))
        return verification

    def _collection_pin_verification(self):
        verification = {}
        if self.collection_pins is None:
            return verification
        verification['verified_collection_pins'] = []
        if self.observed_bootstrap_pin_paths != self.collection_pins.keys():
            self.blockers.add('not every observed raw staging pin was validated as a v2 bootstrap root')
        if self.collection_pins and not self.blockers:
            try:
                verification['verified_collection_pins'] = ccrd_bootstrap_retention.verify_closure(
                    self.store, self.collection_pins, deadline=self.deadline)
            except ccrd_bootstrap_retention.VerificationError as error:
                self.blockers.add(str(error))
        return verification

    def _report(self):
        self.missing.update(ref for ref in self.consumer_resources if not self.input_retired(ref)
                            and ref[1] not in self.files.get(ref[0], ()))
        if self.missing:
            self.blockers.add("referenced objects are missing")
        verification = self._bootstrap_verification()
        verification.update(self._collection_pin_verification())
        complete = not self.blockers
        buckets = {bucket: self._bucket_report(bucket, files, complete) for bucket, files in self.files.items()}
        consistency = ("read-only v2 retention report: separate object observations, not an atomic snapshot"
                       if self.bootstrap_pins is not None else
                       "converged: every current root read at its latest listed version; "
                       "references from earlier root versions unioned conservatively")
        return {
            "version": 1, "mode": "report-only", "graph_complete": complete,
            "consistency": consistency,
            "scanned_at": datetime.now(timezone.utc).isoformat(),
            "deletion_enabled": False,
            "warnings": sorted(set(self.resource_warnings)),
            "deletion_blockers": ["remaining producers lack shared mutation coordination"],
            "blockers": sorted(self.blockers), "buckets": buckets,
            "missing": [f"{b}:{p}" for b, p in sorted(self.missing)],
            "ambiguous_paths": sorted(self.ambiguous),
            "processing_retirements": [{"bucket": bucket, "path": path, **evidence}
                for (bucket, path), evidence in sorted(self.released_processing.items())
                if (bucket, path) in self.retired_roots and (bucket, path) not in self.references],
            "roots": [f"{b}:{p}" for b, p in sorted(self.root_hashes)],
            **verification,
        }


def read_gc_state(store) -> dict:
    try:
        payload = decode(store.read_bytes(READER_ASSETS_BUCKET, "reader-index/reader_gc_state.json"))
    except FileNotFoundError:
        return {"version": 1, "kind": "reader-gc-state", "orphans": {}}
    if payload.get("version") != 1 or payload.get("kind") != "reader-gc-state" \
            or not isinstance(payload.get("orphans"), dict):
        raise RuntimeError("invalid Reader GC state")
    return payload


def orphan_observations(state, report):
    if 'verified_bootstrap_pins' in report:
        raise RuntimeError('bootstrap pin verification reports cannot authorize orphan observations')
    if not report.get("graph_complete"):
        raise RuntimeError("reference graph is incomplete; refusing orphan observations")
    current = {f"{bucket}:{path}" for bucket, data in report["buckets"].items()
               for path in data.get("candidates", [])}
    return current, {key: value for key, value in state.get("orphans", {}).items()
                     if key in current and isinstance(value, dict)}


def plan_retention(state: dict, report: dict, grace_days: int, limit: int, today=None) -> tuple[dict, dict]:
    current, orphans = orphan_observations(state, report)
    if grace_days < 0 or limit < 0:
        raise ValueError("orphan grace and limit must be non-negative")
    today = today or date.today()
    for key in sorted(current):
        orphans.setdefault(key, {"first_seen": today.isoformat()})
    updated = {"version": 1, "kind": "reader-gc-state", "orphans": dict(sorted(orphans.items()))}
    cutoff = today - timedelta(days=grace_days)
    eligible = []
    for key, value in updated["orphans"].items():
        try:
            if date.fromisoformat(value["first_seen"]) <= cutoff:
                eligible.append(key)
        except (KeyError, TypeError, ValueError):
            continue
    eligible = sorted(eligible)[:limit] if limit else sorted(eligible)
    return updated, {"marked": len(current), "past_grace": len(eligible),
                     "past_grace_paths": eligible, "deletion_authorized": False}


def _first_observed_at(value, now):
    try:
        first = datetime.fromisoformat(value['first_seen_at'])
        if first.utcoffset() is None or first > now:
            return None
    except (KeyError, TypeError, ValueError, OverflowError):
        return None
    return first


def plan_scheduled_retention(state, report, allowed, *, now=None):
    """Track an elapsed-time observation without backdating legacy dates."""
    current, orphans = orphan_observations(state, report)
    current.intersection_update(allowed)
    now = datetime.now(timezone.utc) if now is None else now
    if now.utcoffset() is None:
        raise ValueError('observation time must be timezone-qualified')
    now = now.astimezone(timezone.utc)
    cutoff = now - timedelta(hours=24)
    eligible = set()
    for key, value in orphans.items():
        if key not in current and 'first_seen_at' in value:
            orphans[key] = {k: v for k, v in value.items() if k != 'first_seen_at'}
    for key in current:
        value = orphans.get(key, {'first_seen': now.date().isoformat()})
        first = _first_observed_at(value, now)
        if first is None:
            # Missing, date-only, malformed or future state must wait a full
            # day from this complete scheduled observation. Keep manual dates.
            orphans[key] = {**value, 'first_seen_at': now.isoformat()}
        elif first <= cutoff:
            eligible.add(tuple(key.split(':', 1)))
    return {'version': 1, 'kind': 'reader-gc-state', 'orphans': orphans}, eligible


def report_exit_code(report: dict, allow_incomplete: bool = False) -> int:
    """A report-only scan may race with writers and intentionally stay incomplete.

    Retention and deletion never use this escape hatch: they require a complete
    graph and pause every producer for the authoritative scan.
    """
    return 0 if report.get("graph_complete") or allow_incomplete else 1


def _scan_arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--skip-input-bucket", action="store_true")
    parser.add_argument("--record-observations", action="store_true")
    parser.add_argument("--verify-bootstrap-pins", action="store_true",
                        help="stream and verify v2 pin members in a read-only report with no collection candidates")
    parser.add_argument("--storage", choices=("hub", "s3"), default="hub")
    parser.add_argument("--grace-days", type=int, default=0)
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--generation-grace-days", type=int, default=0)
    parser.add_argument("--workers", type=int, default=8,
                        help="parallel root/manifest readers")
    parser.add_argument("--max-rounds", type=int, default=20,
                        help="root-only convergence rounds before reporting an unstable snapshot")
    parser.add_argument("--deadline-minutes", type=int, default=0,
                        help="write an incomplete report instead of exceeding this wall-clock budget")
    parser.add_argument("--snapshot-retries", type=int, default=2,
                        help="retry transient root/object races before returning an incomplete graph")
    parser.add_argument("--allow-incomplete", action="store_true",
                        help="exit zero when a report-only scan cannot converge; never authorizes retention")
    args = parser.parse_args()
    if (args.grace_days < 0 or args.limit < 0 or args.generation_grace_days < 0
            or args.deadline_minutes < 0 or args.snapshot_retries < 0 or args.snapshot_retries > 5
            or not 1 <= args.workers <= 128 or not 1 <= args.max_rounds <= 60):
        parser.error("grace periods, deadline and limit must be non-negative")
    if args.verify_bootstrap_pins and (args.record_observations or args.allow_incomplete):
        parser.error('--verify-bootstrap-pins cannot record observations or allow an incomplete report')
    return args


def _run_deadline_scan(args):
    # Python joins pool workers at interpreter exit even after shutdown(wait=False).
    # A stuck storage call in the child must not block the parent's report.
    # Never forward --record-observations: only the parent may write them.
    import subprocess
    import tempfile
    with tempfile.TemporaryDirectory(prefix='reader-gc-deadline-') as directory:
        partial = Path(directory) / 'report.json'
        command = [sys.executable, str(Path(__file__).resolve()), '--output', str(partial),
                   '--storage', args.storage, '--grace-days', str(args.grace_days),
                   '--limit', str(args.limit), '--generation-grace-days', str(args.generation_grace_days),
                   '--workers', str(args.workers), '--max-rounds', str(args.max_rounds),
                   '--snapshot-retries', str(args.snapshot_retries)]
        if args.skip_input_bucket:
            command.append('--skip-input-bucket')
        if args.verify_bootstrap_pins:
            command.append('--verify-bootstrap-pins')
        try:
            result = subprocess.run(command, timeout=args.deadline_minutes * 60, check=False)
        except subprocess.TimeoutExpired:
            report = {'version': 1, 'mode': 'report-only', 'graph_complete': False,
                      'blockers': ['GC scan exceeded wall-clock deadline; child process terminated'],
                      'buckets': {}, 'deletion_authorized': False,
                      'consistency': 'deadline reached; partial inventory discarded'}
            if args.verify_bootstrap_pins:
                report['verified_bootstrap_pins'] = []
            return report
        if not partial.is_file():
            raise RuntimeError('GC scan child failed without a report')
        report = json.loads(partial.read_text(encoding='utf-8'))
        if not isinstance(report, dict) or type(report.get('graph_complete')) is not bool:
            raise ValueError('GC scan child returned an invalid report')
        if report['graph_complete'] and result.returncode != 0:
            raise RuntimeError('GC scan child failed after producing a complete report')
        return report


def _scan_with_retries(store, args):
    transient_markers = ("root inventory did not stabilize", "unreadable JSON", "root recheck failed",
                         "root inventory recheck failed")
    report = None
    for attempt in range(args.snapshot_retries + 1):
        report = ReferenceGraph(store, not args.skip_input_bucket, args.generation_grace_days,
                                workers=args.workers, max_rounds=args.max_rounds, deadline=None,
                                verify_bootstrap_pins=args.verify_bootstrap_pins).build()
        if args.verify_bootstrap_pins or report.get('workers_may_still_be_running') or any(
                "deadline reached" in blocker for blocker in report.get("blockers", [])):
            break
        if report["graph_complete"] or not any(
                any(marker in blocker for marker in transient_markers)
                for blocker in report.get("blockers", [])) or attempt == args.snapshot_retries:
            break
        delay = min(30, 2 ** attempt)
        print(f"GC snapshot changed during read; retrying in {delay}s "
              f"({attempt + 2}/{args.snapshot_retries + 1})", flush=True)
        time.sleep(delay)
    assert report is not None
    return report


def _open_scan_store(storage):
    return HubBucketStore() if storage == "hub" else S3BucketStore()


def _plan_scan_retention(store, report, args):
    state, report["retention"] = plan_retention(read_gc_state(store), report, args.grace_days, args.limit)
    if args.record_observations:
        store.put_json(READER_ASSETS_BUCKET, "reader-index/reader_gc_state.json", state)


def main() -> int:
    args = _scan_arguments()
    bounded = bool(args.deadline_minutes)
    if bounded:
        report = _run_deadline_scan(args)
        if report['graph_complete'] and args.record_observations:
            _plan_scan_retention(_open_scan_store(args.storage), report, args)
    else:
        store = _open_scan_store(args.storage)
        report = _scan_with_retries(store, args)
        if report['graph_complete'] and not args.verify_bootstrap_pins:
            _plan_scan_retention(store, report, args)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
                           encoding="utf-8")
    if not bounded:
        for bucket, counts in report["buckets"].items():
            print(f"{bucket}: objects={counts['objects']} referenced={counts['referenced']} "
                  f"unreferenced={len(counts['unreferenced'])} unmanaged={len(counts['unmanaged'])}")
    print(f"graph_complete={report['graph_complete']} deletion_enabled=False report={args.output}")
    if not bounded and not report["graph_complete"]:
        print("::warning::Reader GC report did not converge; deletion_enabled=False")
    return report_exit_code(report, args.allow_incomplete)


if __name__ == "__main__":
    raise SystemExit(main())
