"""Bounded CAS detachment and explicit retirement for Reader processing roots.

The canonical format indexes are mutable stream checkpoints.  Detachment removes
only released processing-root references whose generation is resolved by the
legacy Reader catalog.  Explicit retirement only adds unreferenced, aged orphan
records to the retirement journal; ordinary Reader GC still proves deletion.
"""
from __future__ import annotations

import concurrent.futures
import copy
import hashlib
import json
import re
from datetime import datetime, timedelta, timezone

try:
    from . import publish_reader_v3 as publication
    from . import reader_lifecycle as lifecycle
    from . import reader_v3_retirement as history
    from . import reader_stream_checkpoint_cas as checkpoints
except ImportError:
    import publish_reader_v3 as publication
    import reader_lifecycle as lifecycle
    import reader_v3_retirement as history
    import reader_stream_checkpoint_cas as checkpoints

ASSETS = publication.ASSETS
STATE = "reader-index/v3/retirement.json"
CATALOG = "reader-index/reader_catalog.json"
PROCESSING_PREFIX = "reader-index/processing/"
RETENTION_DAYS = 1
MAX_DETACH_INDEXES = 128
MAX_RETIRE_RECORDS = 512
PROCESSING_RECORD = re.compile(r"reader-index/processing/[a-z0-9][a-z0-9_-]*\.json\Z")
BUCKETS = {lifecycle.READER_ASSETS_BUCKET, lifecycle.READER_ASSETS_BUCKET, lifecycle.PDF_OCR_INPUT_BUCKET}
CONTROL_ROOTS = (
    CATALOG,
    "reader-index/reader_lifecycle.json",
    "reader-index/reader_gc_consumers.json",
    "reader-index/reader_gc_acknowledgments.json",
    "reader-index/reader_gc_state.json",
    "reader-index/resource_repairs.json",
    "reader-index/chm-epub-withdrawal-retention.json",
    "reader-index/pdf_ocr_manifest.json",
    "reader-index/pdf_ocr_progress.json",
    "reader-index/pdf_ocr_progress/index.json",
    "reader-index/pdf_render_manifest.json",
    "reader-index/pdf_render_progress.json",
    "reader-index/progress/history.json",
    "reader-index/static_pdf_lifecycle.json",
    "reader-index/reader_assets.json.gz",
)


def _sharded(base):
    return [f"{base}.json"] + [f"{base}-{number:02d}.json" for number in range(8)]


def processing_index_paths():
    """Return the fixed allowlist of index roots that may carry processing refs."""
    paths = set()
    for extension in ("epub", "mobi", "azw3", "fb2", "chm"):
        paths.update(_sharded(f"chapters/ebook/{extension}/index"))
    for kind in ("audio", "video", "swf"):
        paths.update(_sharded(f"media/{kind}/index"))
    paths.update(_sharded("pages/image/index-v2"))
    paths.add("pages/image/index.json")
    for family, extensions in (("web", ("html", "htm", "mht", "mhtml")),
                               ("spreadsheet", ("xls", "xlsx", "csv", "ods")),
                               ("office", ("doc", "docx", "odt", "rtf")),
                               ("pdf", ("ppt", "pptx", "pps", "wps", "ps", "tif", "tiff"))):
        for extension in extensions:
            paths.add(f"documents/{family}/{extension}/index.json")
    paths.add("documents/text/index.json")
    return sorted(paths)


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _contains_paths(value, selected):
    if isinstance(value, str):
        return value in selected
    if isinstance(value, dict):
        return any(_contains_paths(key, selected) or _contains_paths(child, selected)
                   for key, child in value.items())
    if isinstance(value, list):
        return any(_contains_paths(child, selected) for child in value)
    return False


def _decode_json(raw, path, *, gzip_allowed=False):
    if gzip_allowed and raw.startswith(b"\x1f\x8b"):
        import gzip
        import io
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
            raw = stream.read()
    try:
        value = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("invalid JSON root: " + path) from error
    if not isinstance(value, dict):
        raise ValueError("invalid JSON root: " + path)
    return value


def _load_catalog(store):
    raw = store.read_bytes(ASSETS, CATALOG)
    value = _decode_json(raw, CATALOG)
    generations = value.get("generations")
    if (value.get("version") != 1 or value.get("kind") != "reader-catalog"
            or not isinstance(generations, dict)):
        raise ValueError("invalid legacy Reader catalog")
    resolved = {name for name in generations if isinstance(name, str) and name}
    retired = value.get("retired_generations") or {}
    if not isinstance(retired, dict):
        raise ValueError("invalid legacy Reader retired generations")
    for name, entry in retired.items():
        if (isinstance(name, str) and name and isinstance(entry, dict)
                and isinstance(entry.get("replacement_generation"), str)
                and lifecycle.dual_acked(entry.get("replacement_acks"))):
            resolved.add(name)
    return value, _sha(raw), resolved


def _read_index_snapshots(conditional_store):
    paths = processing_index_paths()

    def read(path):
        return path, conditional_store.read(ASSETS, path)

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        return dict(pool.map(read, paths))


def _record_index_refs(payload, referenced):
    for field in ("files", "failures"):
        rows = payload.get(field, [])
        if not isinstance(rows, list):
            raise ValueError("invalid Reader stream index rows")
        for row in rows:
            if not isinstance(row, dict):
                raise ValueError("invalid Reader stream index row")
            roots = row.get("processing_roots")
            if roots is None:
                continue
            if not isinstance(roots, list) or any(not isinstance(item, str) or not item for item in roots):
                raise ValueError("invalid processing_roots list")
            referenced.update(path for path in roots if path.startswith(PROCESSING_PREFIX))


def _validate_record(record, path):
    if (record.get("version") != 1 or record.get("kind") != "reader-processing-roots"
            or not isinstance(record.get("status"), str)):
        raise ValueError("invalid processing record: " + path)
    resources = record.get("resources")
    if not isinstance(resources, list):
        raise ValueError("invalid processing record resources: " + path)
    if record.get("status") != "withdrawn" and not resources:
        raise ValueError("empty processing record resources: " + path)
    for item in resources:
        if (not isinstance(item, dict) or item.get("bucket") not in BUCKETS
                or not lifecycle.valid_processing_root(item.get("bucket"), item.get("root"))):
            raise ValueError("invalid processing record resource: " + path)
    return record


def _read_records(store, paths):
    def read(path):
        try:
            raw = store.read_bytes(ASSETS, path)
        except FileNotFoundError:
            return path, None
        value = _decode_json(raw, path)
        return path, _validate_record(value, path)

    with concurrent.futures.ThreadPoolExecutor(max_workers=min(24, len(paths) or 1)) as pool:
        return dict(pool.map(read, paths))


def _detach_plan(conditional_store, store, resolved):
    snapshots = _read_index_snapshots(conditional_store)
    referenced = set()
    present_indexes = 0
    for snapshot in snapshots.values():
        if snapshot.value is None:
            continue
        present_indexes += 1
        _record_index_refs(snapshot.value, referenced)
    existing = store.list_files(ASSETS, (PROCESSING_PREFIX,))
    present = sorted(referenced & existing)
    records = _read_records(store, present)
    detached, unresolved, active = set(), [], []
    for path in present:
        record = records[path]
        if record.get("status") == "released":
            generation = record.get("generation")
            if not isinstance(generation, str) or not generation:
                raise ValueError("released processing record lacks generation: " + path)
            if generation in resolved:
                detached.add(path)
            else:
                unresolved.append(path)
        else:
            active.append(path)
    return {
        "snapshots": snapshots,
        "present_indexes": present_indexes,
        "existing": existing,
        "referenced": referenced,
        "present": present,
        "detached": detached,
        "unresolved": unresolved,
        "active": active,
    }


def _detach_payload(value, detached):
    payload = copy.deepcopy(value)
    removed_references = 0
    changed_rows = 0
    for field in ("files", "failures"):
        for row in payload.get(field, []):
            roots = row.get("processing_roots")
            if not isinstance(roots, list):
                continue
            kept = [path for path in roots if path not in detached]
            if len(kept) == len(roots):
                continue
            removed_references += len(roots) - len(kept)
            changed_rows += 1
            if kept:
                row["processing_roots"] = kept
            else:
                row.pop("processing_roots", None)
    return payload, removed_references, changed_rows


def _detach_report(options, catalog_sha, plan, writes, *, applied, outcome, failure=None):
    report = {
        "version": 1, "kind": "reader-processing-root-detachment",
        "applied": applied, "outcome": outcome,
        "expected_generation": options["expected_generation"],
        "expected_catalog_sha256": options["expected_catalog_sha256"],
        "catalog_sha256": catalog_sha,
        "index_paths": len(processing_index_paths()),
        "index_files_present": plan["present_indexes"],
        "existing_processing_records": len(plan["existing"]),
        "referenced_existing_records": len(plan["present"]),
        "released_resolved_records": len(plan["detached"]),
        "released_unresolved_records": len(plan["unresolved"]),
        "active_records": len(plan["active"]),
        "unreferenced_existing_records": len(plan["existing"] - plan["referenced"]),
        "missing_record_references": len(plan["referenced"] - plan["existing"]),
        "references_removed": sum(item["removed_references"] for item in writes),
        "rows_changed": sum(item["rows_changed"] for item in writes),
        "files_changed": len(writes),
        "max_writes": options["max_writes"],
        "writes": writes,
        "objects_deleted": False, "deletion_authorized": False,
        "ordinary_gc_required": True, "graph_complete": False, "fully_unreferenced": False,
    }
    if failure is not None:
        report["failure"] = failure
    return report


def _validate_detach_options(options):
    if (not isinstance(options, dict)
            or set(options) != {"expected_generation", "expected_catalog_sha256", "max_writes"}):
        raise ValueError("detach-processing-roots requires exact generation, catalog digest and write bound")
    if not isinstance(options["expected_generation"], str) or not re.fullmatch(r"[0-9a-f]{64}", options["expected_generation"]):
        raise ValueError("invalid expected generation")
    if not isinstance(options["expected_catalog_sha256"], str) or not re.fullmatch(r"[0-9a-f]{64}", options["expected_catalog_sha256"]):
        raise ValueError("invalid expected catalog digest")
    maximum = options["max_writes"]
    if type(maximum) is not int or not 1 <= maximum <= MAX_DETACH_INDEXES:
        raise ValueError("invalid processing detachment write bound")
    return copy.deepcopy(options)


def _default_s3():
    try:
        from .reader_bucket_store import S3BucketStore
    except ImportError:
        from reader_bucket_store import S3BucketStore
    return S3BucketStore()


def _planned_detach_changes(plan):
    changes = []
    for path, snapshot in sorted(plan["snapshots"].items()):
        if snapshot.value is None:
            continue
        payload, removed, rows = _detach_payload(snapshot.value, plan["detached"])
        if not removed:
            continue
        operation = hashlib.sha256(
            f"detach-processing-roots\0{path}\0{snapshot.raw_sha256}\0{removed}\0{rows}".encode()
        ).hexdigest()[:32]
        payload["checkpoint_operation"] = operation
        changes.append({
            "path": path, "removed_references": removed, "rows_changed": rows,
            "operation_id": operation, "payload": payload, "etag": snapshot.etag,
        })
    # Canonical indexes are written after their shards so a crash leaves the
    # old canonical reference in place instead of losing cross-file parity.
    changes.sort(key=lambda item: (
        item["path"].rsplit("/", 1)[-1] in {"index.json", "index-v2.json"}, item["path"]))
    return changes


def detach_processing_roots(store, options, *, apply=False, conditional_store=None, s3=None):
    """Conditionally remove released, resolved processing refs from stream indexes."""
    options = _validate_detach_options(options)
    s3 = s3 or _default_s3()
    conditional_store = conditional_store or checkpoints.ConditionalCheckpointStore(s3)
    pointer, _catalog = publication.current(store)
    if not pointer or pointer.get("generation") != options["expected_generation"]:
        raise ValueError("current Reader generation changed")
    _, catalog_sha, resolved = _load_catalog(s3)
    if catalog_sha != options["expected_catalog_sha256"]:
        raise ValueError("legacy Reader catalog differs from the frozen baseline")
    if apply:
        publication.assert_writer(store)
    plan = _detach_plan(conditional_store, s3, resolved)
    changes = _planned_detach_changes(plan)
    writes = [{key: item[key] for key in ("path", "removed_references", "rows_changed")}
              for item in changes]
    if len(changes) > options["max_writes"]:
        raise ValueError("processing detachment exceeds its bounded index write limit")
    if not apply:
        return _detach_report(options, catalog_sha, plan, writes, applied=False, outcome="planned")
    recorded = []
    outcome = "applied"
    failure = None
    for item in changes:
        try:
            result = conditional_store.write_once(
                ASSETS, item["path"], item["payload"], item["etag"],
                operation_id=item["operation_id"],
                before_put=lambda: publication.assert_writer(store))
        except Exception as error:
            outcome = ("conflict" if "conflict" in str(error).lower() else
                       "unknown" if "inspect before recovery" in str(error) or "unconfirmed" in str(error).lower()
                       else "error")
            failure = {"path": item["path"], "error_type": type(error).__name__}
            recorded.append({
                "path": item["path"], "removed_references": item["removed_references"],
                "rows_changed": item["rows_changed"], "write_outcome": outcome,
            })
            break
        recorded.append({
            "path": item["path"], "removed_references": item["removed_references"],
            "rows_changed": item["rows_changed"], "write_outcome": result,
        })
    return _detach_report(options, catalog_sha, plan, recorded, applied=outcome == "applied",
                          outcome=outcome, failure=failure)


def _validate_retire_options(options):
    if (not isinstance(options, dict)
            or set(options) != {"expected_generation", "expected_retirement_sha256", "retire_records"}):
        raise ValueError("retire-processing-roots requires exact generation, retirement digest and records")
    if not isinstance(options["expected_generation"], str) or not re.fullmatch(r"[0-9a-f]{64}", options["expected_generation"]):
        raise ValueError("invalid expected generation")
    if not isinstance(options["expected_retirement_sha256"], str) or not re.fullmatch(r"[0-9a-f]{64}", options["expected_retirement_sha256"]):
        raise ValueError("invalid expected retirement digest")
    records = options["retire_records"]
    if (not isinstance(records, list) or not records or records != sorted(set(records))
            or any(not isinstance(path, str) for path in records)):
        raise ValueError("retire_records must be a sorted unique list of exact processing paths")
    if len(records) > MAX_RETIRE_RECORDS:
        raise ValueError("retire_records exceeds the bounded record limit")
    if any(not PROCESSING_RECORD.fullmatch(path) for path in records):
        raise ValueError("selected path is not an exact processing record")
    return copy.deepcopy(options)


def _record_timestamp(record, path):
    stamps = []
    for field in ("created_at", "updated_at", "heartbeat_at"):
        value = record.get(field)
        if value is None:
            continue
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError as error:
            raise ValueError("invalid processing record timestamp: " + path) from error
        if parsed.tzinfo is None:
            raise ValueError("invalid processing record timestamp: " + path)
        stamps.append(parsed)
    if not stamps:
        raise ValueError("processing record lacks timestamp: " + path)
    return max(stamps)


def _scan_live_references(store, conditional_store, selected):
    snapshots = _read_index_snapshots(conditional_store)
    for path, snapshot in snapshots.items():
        if snapshot.value is not None and _contains_paths(snapshot.value, selected):
            raise ValueError("processing record remains referenced by a live index: " + path)
    paths = set(CONTROL_ROOTS)
    for prefix in ("reader-index/v3/", "reader-index/retained-"):
        paths.update(store.list_files(ASSETS, (prefix,)))
    for path in sorted(paths):
        try:
            raw = store.read_bytes(ASSETS, path)
        except FileNotFoundError:
            continue
        value = _decode_json(raw, path, gzip_allowed=path.endswith(".gz"))
        if _contains_paths(value, selected):
            raise ValueError("processing record remains referenced by a live root: " + path)
    existing = store.list_files(ASSETS, (PROCESSING_PREFIX,))
    others = sorted(path for path in existing if path not in selected)
    records = _read_records(store, others)
    for path in others:
        if _contains_paths(records[path], selected):
            raise ValueError("processing record remains referenced by another processing root: " + path)


def _prepare_processing_retirement(store, s3, conditional_store, raw, options, now):
    if _sha(raw) != options["expected_retirement_sha256"]:
        raise ValueError("retirement journal differs from the frozen baseline")
    state = json.loads(raw)
    history._validate_retirement_state(state)
    selected = set(options["retire_records"])
    if selected & set(state["retired_paths"]):
        raise ValueError("processing record is already retired")
    if _contains_paths({key: value for key, value in state.items() if key != "retired_paths"}, selected):
        raise ValueError("processing record is pinned by retirement state")
    pointer, _catalog = publication.current(store)
    if not pointer or pointer.get("generation") != options["expected_generation"]:
        raise ValueError("current Reader generation changed")
    try:
        from .reader_page_history_publish import _verified_current_promotion
    except ImportError:
        from reader_page_history_publish import _verified_current_promotion
    current_promotion_raw = _verified_current_promotion(store, pointer["generation"], pointer)
    current_promotion = json.loads(current_promotion_raw)
    target_paths = options["retire_records"]
    records = _read_records(s3, target_paths)
    for path in target_paths:
        record = records[path]
        if record is None:
            raise FileNotFoundError(path)
        if record.get("status") not in {"processing", "withdrawn"}:
            raise ValueError("processing record is not an orphan candidate: " + path)
        if record.get("status") == "processing" and not record.get("resources"):
            raise ValueError("processing record has no protected resources: " + path)
        stamp = _record_timestamp(record, path)
        if stamp > now or now - stamp < timedelta(days=RETENTION_DAYS):
            raise ValueError("processing record retention has not elapsed: " + path)
    _scan_live_references(s3, conditional_store, selected)
    after = copy.deepcopy(state)
    after["retired_paths"] = sorted(set(state["retired_paths"]) | selected)
    after["replacement_generation"] = pointer["generation"]
    after["replacement_acks"] = copy.deepcopy(current_promotion["acks"])
    if any(not history.RETIRED_PATH.fullmatch(path) for path in after["retired_paths"]):
        raise ValueError("retirement journal contains an unsupported root path")
    current_promotion_path = f"reader-index/v3/promotions/{pointer['generation']}.json"
    if current_promotion_path in after["retired_paths"] or pointer["catalog"]["path"] in after["retired_paths"]:
        raise ValueError("current generation cannot be retired")
    return {
        "before_raw": raw, "after_raw": publication.encode(after),
        "after": after, "pointer": pointer,
    }


def _processing_report(prepared, options, *, applied, outcome, cas_error=None):
    report = {
        "version": 1, "kind": "reader-processing-root-retirement",
        "applied": applied, "outcome": outcome,
        "expected_generation": options["expected_generation"],
        "retirement_path": STATE,
        "before_sha256": _sha(prepared["before_raw"]),
        "after_sha256": _sha(prepared["after_raw"]),
        "retired_records": copy.deepcopy(options["retire_records"]),
        "added_retired_paths": copy.deepcopy(options["retire_records"]),
        "retired_paths_after": len(prepared["after"]["retired_paths"]),
        "resources_remaining": len(prepared["after"]["resources"]),
        "aliases_remaining": len(prepared["after"].get("rollback_replacements", {})),
        "replacement_generation": prepared["after"]["replacement_generation"],
        "objects_deleted": False, "deletion_authorized": False,
        "ordinary_gc_required": True, "graph_complete": False, "fully_unreferenced": False,
    }
    if cas_error is not None:
        report["cas_error"] = cas_error
    return report


def retire_processing_roots(store, options, *, apply=False, conditional_store=None,
                            checkpoint_store=None, s3=None, now=None):
    """Retire exact aged orphan processing records after live reference closure."""
    options = _validate_retire_options(options)
    now = now or datetime.now(timezone.utc)
    s3 = s3 or _default_s3()
    index_store = checkpoint_store or checkpoints.ConditionalCheckpointStore(s3)
    if not apply:
        raw = s3.read_bytes(ASSETS, STATE)
        prepared = _prepare_processing_retirement(store, s3, index_store, raw, options, now)
        return _processing_report(prepared, options, applied=False, outcome="planned")
    publication.assert_writer(store)
    if conditional_store is None:
        try:
            from .reader_page_history_store import ConditionalPageHistoryStore
        except ImportError:
            from reader_page_history_store import ConditionalPageHistoryStore
        conditional_store = ConditionalPageHistoryStore(store)
    before, token = conditional_store.read_for_update(ASSETS, STATE)
    if before is None:
        raise FileNotFoundError(STATE)
    if token is None:
        raise ValueError("conditional retirement token is required")
    prepared = _prepare_processing_retirement(store, s3, index_store, before, options, now)
    observed, latest_token = conditional_store.read_for_update(ASSETS, STATE)
    if observed != before or latest_token != token:
        raise ValueError("retirement journal changed before conditional write")
    if publication.current(store)[0] != prepared["pointer"]:
        raise ValueError("current Reader generation changed before retirement write")
    publication.assert_writer(store)
    cas_error = None
    try:
        conditional_store.put_if_match(ASSETS, STATE, prepared["after_raw"], token)
    except Exception as error:
        cas_error = type(error).__name__
    try:
        actual, _ = conditional_store.read_for_update(ASSETS, STATE)
        if actual == prepared["after_raw"]:
            outcome = "applied"
        elif actual == before:
            outcome = "unknown"
        else:
            outcome = "conflict"
    except Exception:
        outcome = "unknown"
    return _processing_report(prepared, options, applied=outcome == "applied",
                              outcome=outcome, cas_error=cas_error)
