"""Retire acknowledged v3 history roots without mutating immutable generations."""

from datetime import datetime, timedelta, timezone
import concurrent.futures
import copy
import gzip
import hashlib
import io
import json
import os
import re

try:
    from . import publish_reader_v3 as publication
except ImportError:
    import publish_reader_v3 as publication

STATE = "reader-index/v3/retirement.json"
# Promotion records are immutable historical evidence. Legacy records may carry
# a longer recorded value, but the effective retention window is capped here.
RETENTION_DAYS = 1


def _load_state(store):
    try:
        state = json.loads(store.read_bytes(publication.ASSETS, STATE))
    except FileNotFoundError:
        state = {"version": 1, "kind": "reader-v3-retirement", "retired_paths": [], "resources": []}
    if state.get("kind") != "reader-v3-retirement" or state.get("version") != 1:
        raise ValueError("invalid retirement state")
    return state


def _pin_resources(state, pointer):
    resources = state.get("resources", [])
    if not isinstance(resources, list):
        raise ValueError("invalid retirement resources")
    pinned = {}
    for ref in resources + [pointer["catalog"]]:
        publication.index_resource(ref)
        key = (ref["bucket"], ref["path"])
        prior = pinned.get(key)
        if prior is not None and (prior["sha256"], prior["bytes"]) != (ref["sha256"], ref["bytes"]):
            raise ValueError("conflicting retirement resource identity")
        if prior is None:
            pinned[key] = ref
    return pinned


def _retire_promotions(store, pointer, retired, now):
    for path in sorted(store.list_files(publication.ASSETS, ("reader-index/v3/promotions/",))):
        if path == f"reader-index/v3/promotions/{pointer['generation']}.json" or path in retired:
            continue
        record = json.loads(store.read_bytes(publication.ASSETS, path))
        if record.get("kind") != "reader-reading-promotion" or record.get("acks") != {"hf": True, "pages": True}:
            continue
        created = datetime.fromisoformat(record["created_at"].replace("Z", "+00:00"))
        days = record.get("retention_days", RETENTION_DAYS)
        if created.tzinfo is None or type(days) is not int or days < 0:
            continue
        if now - created < timedelta(days=min(days, RETENTION_DAYS)):
            continue
        generation = record["generation"]
        catalog_path = f"reader-index/v3/generations/{generation}/catalog.json"
        if catalog_path == pointer["catalog"]["path"]:
            continue
        retired.update((path, catalog_path))


def _retire_processing_handoffs(store, retired, catalog):
    released = []
    for path in sorted(store.list_files(publication.ASSETS, ("reader-index/processing/v3-",))):
        if path in retired:
            continue
        record = json.loads(store.read_bytes(publication.ASSETS, path))
        if record.get("kind") != "reader-processing-roots" or record.get("status") != "uploaded":
            continue
        candidate_ref = record.get("candidate")
        if not candidate_ref:
            continue
        candidate = publication.read_index(store, candidate_ref)
        active = catalog["files"].get(candidate.get("source_key"))
        if (not active or active["source_sha256"] != candidate.get("source_sha256")
                or active["resource"] != candidate.get("reading")
                or active["reading_generation"] != candidate.get("reading_generation")):
            continue
        released.append(path)
        retired.update((path, candidate_ref["path"]))
    return released


def _write_state(store, pointer, state):
    publication.assert_writer(store)
    if publication.current(store)[0] != pointer:
        raise ValueError("retirement pointer changed")
    raw = publication.encode(state)
    store.put_bytes(publication.ASSETS, STATE, raw)
    if store.read_bytes(publication.ASSETS, STATE) != raw:
        raise ValueError("retirement journal readback failed")


def run(store, *, apply=False, now=None):
    pointer, catalog = publication.current(store)
    if not pointer:
        return {"applied": apply, "retired": []}
    history = json.loads(store.read_bytes(publication.ASSETS,
        f"reader-index/v3/promotions/{pointer['generation']}.json"))
    if history.get("acks") != {"hf": True, "pages": True}:
        return {"applied": apply, "retired": [], "blocked": "consumer-acknowledgments"}
    state = _load_state(store)
    pinned = _pin_resources(state, pointer)
    retired = set(state["retired_paths"])
    inputs = dict(state.get("retired_inputs", {}))
    now = now or datetime.now(timezone.utc)
    _retire_promotions(store, pointer, retired, now)
    released = _retire_processing_handoffs(store, retired, catalog)
    # OCR production and its remote auditing are retired. Preserve existing
    # input retirement records exactly, but do not scan the OCR registry or add
    # more release roots during the ordinary v3 history maintenance schedule.
    # These old records are not revoked here; GC applies its own current gates.
    roots = dict(state.get("retired_input_roots", {}))
    state.update(retired_paths=sorted(retired), replacement_generation=pointer["generation"],
                 resources=list(pinned.values()), replacement_acks=history["acks"], retired_inputs=inputs,
                 retired_input_roots=roots)
    if apply:
        _write_state(store, pointer, state)
    return {"applied": apply, "retired": sorted(retired), "processing_handoffs": released,
            "released_input_objects": len(inputs), "released_input_roots": len(roots),
            "released_input_pages": sum(item["pages"] for item in roots.values()),
            "skipped_input_books": {}}


ACKED = {"hf": True, "pages": True}
PROMOTIONS = "reader-index/v3/promotions/"
HISTORY_CATALOG = re.compile(
    r"reader-index/v3/history-replacements/derived-pdf/[0-9a-f]{64}/([0-9a-f]{64})/catalog\.json\Z")
GENERATION_CATALOG = re.compile(
    r"reader-index/v3/generations/([0-9a-f]{64})/catalog\.json\Z")
RETIRED_PATH = re.compile(
    r"reader-index/(?:v3/(?:promotions/[0-9a-f]{64}\.json|"
    r"generations/[0-9a-f]{64}/catalog\.json|candidates/[0-9a-f]{64}\.json|"
    r"history-replacements/derived-pdf/[0-9a-f]{64}/[0-9a-f]{64}/catalog\.json)|"
    r"gc/image-history-catalog-parents/(?:v1/[0-9a-f]{64}\.json|v2/[0-9a-f]{64}\.json\.gz)|"
    r"processing/[a-z0-9][a-z0-9_-]*\.json)\Z")
IMAGE_ARCHIVE_PATH = re.compile(
    r"reader-index/gc/image-history-catalog-parents/(?:v1/([0-9a-f]{64})\.json|"
    r"v2/([0-9a-f]{64})\.json\.gz)\Z")
IMAGE_ARCHIVE_PREFIX = "reader-index/gc/image-history-catalog-parents/"
IMAGE_LEGACY_PREFIX = "reader-index/gc/image-history-legacy/v1/"
IMAGE_V3_PREFIX = "reader-index/gc/image-history-v3/v1/"
IMAGE_CLAIMS_PREFIX = "reader-index/gc/image-history-claims/v1/"


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _contains_path(value, paths):
    if isinstance(value, str):
        return value in paths
    if isinstance(value, dict):
        return any(_contains_path(key, paths) or _contains_path(child, paths)
                   for key, child in value.items())
    if isinstance(value, list):
        return any(_contains_path(child, paths) for child in value)
    return False


def _validate_options(options):
    if (not isinstance(options, dict)
            or set(options) != {"expected_generation", "expected_retirement_sha256", "retire_roots"}):
        raise ValueError("retire-rollback-roots requires exact generation, retirement digest and root paths")
    generation = options["expected_generation"]
    digest = options["expected_retirement_sha256"]
    roots = options["retire_roots"]
    if not isinstance(generation, str) or not re.fullmatch(r"[0-9a-f]{64}", generation):
        raise ValueError("invalid expected generation")
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError("invalid expected retirement digest")
    if (not isinstance(roots, list) or not roots or roots != sorted(set(roots))
            or any(not isinstance(path, str) for path in roots)):
        raise ValueError("retire_roots must be a sorted unique list of exact paths")
    if any(not (HISTORY_CATALOG.fullmatch(path) or GENERATION_CATALOG.fullmatch(path))
           for path in roots):
        raise ValueError("selected path is not a rollback root catalog")
    return copy.deepcopy(options)


def _validate_retirement_state(state):
    if (not isinstance(state, dict) or state.get("version") != 1
            or state.get("kind") != "reader-v3-retirement"
            or not isinstance(state.get("resources"), list)
            or not isinstance(state.get("retired_paths"), list)
            or not isinstance(state.get("rollback_replacements", {}), dict)):
        raise ValueError("invalid retirement journal")
    retired = state["retired_paths"]
    if any(not isinstance(path, str) or not RETIRED_PATH.fullmatch(path) for path in retired):
        raise ValueError("invalid retired root path")
    by_path = {}
    for ref in state["resources"]:
        publication.index_resource(ref)
        if ref["path"] in by_path:
            raise ValueError("duplicate retirement resource")
        by_path[ref["path"]] = ref
    aliases = state.get("rollback_replacements", {})
    for generation, ref in aliases.items():
        if not isinstance(generation, str) or not re.fullmatch(r"[0-9a-f]{64}", generation):
            raise ValueError("invalid rollback alias generation")
        publication.index_resource(ref)
    return by_path, aliases


def _promotion(store, generation, ref, now):
    path = f"{PROMOTIONS}{generation}.json"
    raw = store.read_bytes(publication.ASSETS, path)
    value = json.loads(raw)
    if (not isinstance(value, dict) or value.get("version") != 1
            or value.get("kind") != "reader-reading-promotion"
            or value.get("generation") != generation
            or value.get("resources") != [ref]
            or value.get("acks") != ACKED):
        raise ValueError("rollback generation lacks exact dual consumer acknowledgment")
    days = value.get("retention_days")
    if type(days) is not int or days < 0:
        raise ValueError("invalid rollback generation retention")
    try:
        created = datetime.fromisoformat(str(value["created_at"]).replace("Z", "+00:00"))
    except (KeyError, ValueError) as error:
        raise ValueError("invalid rollback generation timestamp") from error
    if created.tzinfo is None or now - created < timedelta(days=min(days, RETENTION_DAYS)):
        raise ValueError("rollback generation retention has not elapsed")
    return path


def _prepare_rollback_retirement(store, raw, options, now):
    if _sha(raw) != options["expected_retirement_sha256"]:
        raise ValueError("retirement journal differs from the frozen baseline")
    state = json.loads(raw)
    by_path, aliases = _validate_retirement_state(state)
    pointer, catalog = publication.current(store)
    if not pointer or pointer["generation"] != options["expected_generation"]:
        raise ValueError("current Reader generation changed")
    current_promotion_path = f"{PROMOTIONS}{pointer['generation']}.json"
    try:
        from .reader_page_history_publish import _verified_current_promotion
    except ImportError:
        from reader_page_history_publish import _verified_current_promotion
    promotion_raw = _verified_current_promotion(store, pointer["generation"], pointer)
    current_promotion = json.loads(promotion_raw)
    selected = set(options["retire_roots"])
    pointer_paths = {ref.get("path") for ref in pointer.get("resources", []) if isinstance(ref, dict)}
    if (pointer["catalog"]["path"] in selected or selected & pointer_paths
            or _contains_path(pointer, selected) or _contains_path(catalog, selected)):
        raise ValueError("current generation cannot be retired")
    added = set()
    selected_refs = []
    for path in options["retire_roots"]:
        if path not in by_path:
            raise ValueError("selected rollback root is not a pinned retirement resource")
        ref = by_path[path]
        catalog_value = publication.validate_catalog(publication.read_index(store, ref))
        history = HISTORY_CATALOG.fullmatch(path)
        generation_path = GENERATION_CATALOG.fullmatch(path)
        expected_generation = history[1] if history else generation_path[1]
        if catalog_value["generation"] != expected_generation:
            raise ValueError("rollback root path/generation mismatch")
        if catalog_value["generation"] == pointer["generation"]:
            raise ValueError("current generation cannot be retired")
        added.add(path)
        if generation_path:
            added.add(_promotion(store, expected_generation, ref, now))
        selected_refs.append(copy.deepcopy(ref))
    removed_aliases = []
    remaining_aliases = {}
    for generation, ref in aliases.items():
        publication.index_resource(ref)
        if ref["path"] in selected:
            target = by_path.get(ref["path"])
            if (target is None or any(ref.get(field) != target.get(field)
                                      for field in ("bucket", "path", "sha256", "bytes"))):
                raise ValueError("rollback alias conflicts with selected root identity")
            removed_aliases.append(generation)
        else:
            remaining_aliases[generation] = copy.deepcopy(ref)
    remaining_resources = [copy.deepcopy(ref) for ref in state["resources"]
                           if ref["path"] not in selected]
    if any(ref["path"] in selected for ref in remaining_resources):
        raise ValueError("selected rollback root remains in retirement resources")
    if any(ref["path"] in selected for ref in remaining_aliases.values()):
        raise ValueError("selected rollback root remains in rollback aliases")
    for ref in remaining_resources:
        value = publication.read_index(store, ref)
        if _contains_path(value, selected):
            raise ValueError("remaining retirement resource references a selected rollback root")
    after = copy.deepcopy(state)
    after["resources"] = remaining_resources
    after["rollback_replacements"] = remaining_aliases
    after["retired_paths"] = sorted(set(state["retired_paths"]) | added)
    after["replacement_generation"] = pointer["generation"]
    after["replacement_acks"] = copy.deepcopy(current_promotion["acks"])
    if any(not RETIRED_PATH.fullmatch(path) for path in after["retired_paths"]):
        raise ValueError("retirement journal contains an unsupported root path")
    if current_promotion_path in after["retired_paths"] or pointer["catalog"]["path"] in after["retired_paths"]:
        raise ValueError("current generation cannot be retired")
    return {
        "before_raw": raw, "after_raw": publication.encode(after),
        "after": after, "pointer": pointer, "selected_refs": sorted(selected_refs, key=lambda ref: ref["path"]),
        "removed_aliases": sorted(removed_aliases), "added_paths": sorted(added),
    }


def _rollback_report(prepared, options, *, applied, outcome, cas_error=None):
    report = {
        "version": 1, "kind": "reader-rollback-root-retirement",
        "applied": applied, "outcome": outcome,
        "expected_generation": options["expected_generation"],
        "retirement_path": STATE,
        "before_sha256": _sha(prepared["before_raw"]),
        "after_sha256": _sha(prepared["after_raw"]),
        "selected_roots": copy.deepcopy(prepared["selected_refs"]),
        "removed_alias_generations": copy.deepcopy(prepared["removed_aliases"]),
        "added_retired_paths": copy.deepcopy(prepared["added_paths"]),
        "resources_remaining": len(prepared["after"]["resources"]),
        "aliases_remaining": len(prepared["after"]["rollback_replacements"]),
        "retired_paths_after": len(prepared["after"]["retired_paths"]),
        "replacement_generation": prepared["after"]["replacement_generation"],
        "objects_deleted": False, "deletion_authorized": False,
        "ordinary_gc_required": True, "graph_complete": False, "fully_unreferenced": False,
    }
    if cas_error is not None:
        report["cas_error"] = cas_error
    return report


def retire_rollback_roots(store, options, *, apply=False, conditional_store=None, now=None):
    """Explicitly retire frozen rollback-root pins after both consumers ack the current generation.

    This changes only the retirement journal. Catalogs, sidecars and content
    objects are never deleted here; ordinary Reader GC must prove the new graph.
    """
    options = _validate_options(options)
    now = now or datetime.now(timezone.utc)
    if not apply:
        raw = store.read_bytes(publication.ASSETS, STATE)
        prepared = _prepare_rollback_retirement(store, raw, options, now)
        return _rollback_report(prepared, options, applied=False, outcome="planned")
    publication.assert_writer(store)
    if conditional_store is None:
        try:
            from .reader_page_history_store import ConditionalPageHistoryStore
        except ImportError:
            from reader_page_history_store import ConditionalPageHistoryStore
        conditional_store = ConditionalPageHistoryStore(store)
    before, token = conditional_store.read_for_update(publication.ASSETS, STATE)
    if before is None:
        raise FileNotFoundError(STATE)
    if token is None:
        raise ValueError("conditional retirement token is required")
    if _sha(before) != options["expected_retirement_sha256"]:
        raise ValueError("retirement journal differs from the frozen baseline")
    prepared = _prepare_rollback_retirement(store, before, options, now)
    observed, latest_token = conditional_store.read_for_update(publication.ASSETS, STATE)
    if observed != before or latest_token != token:
        raise ValueError("retirement journal changed before conditional write")
    if publication.current(store)[0] != prepared["pointer"]:
        raise ValueError("current Reader generation changed before retirement write")
    publication.assert_writer(store)
    cas_error = None
    try:
        conditional_store.put_if_match(publication.ASSETS, STATE, prepared["after_raw"], token)
    except Exception as error:
        cas_error = type(error).__name__
    try:
        actual, _ = conditional_store.read_for_update(publication.ASSETS, STATE)
        if actual == prepared["after_raw"]:
            outcome = "applied"
        elif actual == before:
            outcome = "unknown"
        else:
            outcome = "conflict"
    except Exception:
        outcome = "unknown"
    return _rollback_report(prepared, options, applied=outcome == "applied",
                            outcome=outcome, cas_error=cas_error)



def _validate_image_archive_options(options):
    if (not isinstance(options, dict)
            or set(options) != {"expected_generation", "expected_retirement_sha256", "archive_paths"}):
        raise ValueError("retire-image-history-archives requires exact generation, retirement digest and archive paths")
    generation = options["expected_generation"]
    digest = options["expected_retirement_sha256"]
    paths = options["archive_paths"]
    if not isinstance(generation, str) or not re.fullmatch(r"[0-9a-f]{64}", generation):
        raise ValueError("invalid expected generation")
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError("invalid expected retirement digest")
    if (not isinstance(paths, list) or not paths or len(paths) > 256
            or paths != sorted(set(paths))
            or any(not isinstance(path, str) or not IMAGE_ARCHIVE_PATH.fullmatch(path) for path in paths)):
        raise ValueError("archive_paths must be a sorted unique bounded list of exact image history archive paths")
    return copy.deepcopy(options)


def _image_archive_key(path):
    match = IMAGE_ARCHIVE_PATH.fullmatch(path)
    if match is None:
        raise ValueError("invalid image history archive path")
    return match.group(1) or match.group(2)


def _image_history_encode(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2,
                       allow_nan=False) + "\n").encode("utf8")


def _valid_history_digest(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def _valid_history_etag(value):
    return (isinstance(value, str) and len(value) >= 2
            and value.startswith('"') and value.endswith('"')
            and not any(ord(ch) < 32 or ord(ch) == 127 for ch in value))


def _image_history_permits(store):
    permits = {}
    for path in store.list_files(publication.ASSETS, (IMAGE_V3_PREFIX,)):
        name = path[len(IMAGE_V3_PREFIX):]
        if not re.fullmatch(r"[0-9a-f]{64}\.json", name):
            raise ValueError("invalid image history v3 permit path")
        key = name[:-5]
        raw = store.read_bytes(publication.ASSETS, path)
        try:
            value = json.loads(raw)
        except (UnicodeDecodeError, ValueError) as error:
            raise ValueError("invalid image history v3 permit JSON") from error
        if (not isinstance(value, dict)
                or set(value) != {"version", "kind", "parent_sha256", "pointer", "canonical_sha256", "legacy_seal"}
                or value.get("version") != 1
                or value.get("kind") not in {"reader-image-v3-permit", "reader-web-v3-permit", "reader-office-v3-permit"}
                or value.get("parent_sha256") != key
                or _image_history_encode(value) != raw):
            raise ValueError("invalid image history v3 permit")
        if not (_valid_history_digest(value.get("canonical_sha256"))
                and _valid_history_digest(value.get("legacy_seal"))):
            raise ValueError("invalid image history v3 permit digests")
        pointer = value.get("pointer")
        if not isinstance(pointer, dict) or not _valid_history_digest(pointer.get("generation")):
            raise ValueError("invalid image history v3 permit pointer")
        for resource in pointer.get("resources") or []:
            publication.index_resource(resource)
        permits.setdefault(value["legacy_seal"], []).append(path)
    return permits


def _image_archive_journal(store, path):
    key = _image_archive_key(path)
    try:
        raw = store.read_bytes(publication.ASSETS, IMAGE_LEGACY_PREFIX + key + ".json")
    except FileNotFoundError as error:
        raise ValueError("image history archive lacks its legacy journal") from error
    if len(raw) > 8192:
        raise ValueError("invalid image history archive legacy journal")
    try:
        value = json.loads(raw)
    except (UnicodeDecodeError, ValueError) as error:
        raise ValueError("invalid image history archive legacy journal") from error
    if (not isinstance(value, dict)
            or set(value) != {"version", "kind", "parent_sha256", "record"}
            or value.get("version") != 1
            or value.get("kind") != "reader-image-legacy-journal"
            or value.get("parent_sha256") != key
            or _image_history_encode(value) != raw):
        raise ValueError("invalid image history archive legacy journal")
    record = value.get("record")
    if (not isinstance(record, dict)
            or set(record) != {"seal", "state", "catalog_etag", "sidecar_etag"}
            or not _valid_history_digest(record.get("seal"))
            or record.get("state") not in {"catalog-permitted", "sidecar-permitted", "legacy-observed"}):
        raise ValueError("invalid image history archive legacy journal")
    tags = {"catalog-permitted": (False, False), "sidecar-permitted": (True, False),
            "legacy-observed": (True, True)}
    if tags[record["state"]] != (record.get("catalog_etag") is not None,
                                 record.get("sidecar_etag") is not None):
        raise ValueError("invalid image history archive legacy journal")
    for field in ("catalog_etag", "sidecar_etag"):
        if record.get(field) is not None and not _valid_history_etag(record[field]):
            raise ValueError("invalid image history archive legacy journal")
    if record["state"] != "legacy-observed":
        raise ValueError("image history transition is not final")
    return key, record


def _assert_no_image_archive_references(store, selected):
    paths = store.list_files(publication.ASSETS, ("reader-index/",))
    for path in paths:
        if path in selected or path == "reader-index/reader_assets.json.gz":
            continue
        if path.startswith(("reader-index/gc/", "reader-index/snapshots/", "reader-index/generations/")):
            continue
        if not path.endswith((".json", ".json.gz")):
            continue
        try:
            value = _read_retained_json(store, path)
        except FileNotFoundError:
            continue
        except Exception as error:
            raise ValueError("unreadable retained root during archive retirement: " + path) from error
        if _contains_path(value, selected):
            raise ValueError("selected archive remains referenced by retained root: " + path)


def _prepare_image_archive_retirement(store, raw, options, now):
    if _sha(raw) != options["expected_retirement_sha256"]:
        raise ValueError("retirement journal differs from the frozen baseline")
    state = json.loads(raw)
    _validate_retirement_state(state)
    pointer, catalog = publication.current(store)
    if not pointer or pointer["generation"] != options["expected_generation"]:
        raise ValueError("current Reader generation changed")
    current_promotion_path = f"{PROMOTIONS}{pointer['generation']}.json"
    try:
        from .reader_page_history_publish import _verified_current_promotion
    except ImportError:
        from reader_page_history_publish import _verified_current_promotion
    promotion_raw = _verified_current_promotion(store, pointer["generation"], pointer)
    promotion = json.loads(promotion_raw)
    if promotion.get("acks") != ACKED:
        raise ValueError("current generation lacks dual ACK promotion")
    selected = set(options["archive_paths"])
    if selected & set(state["retired_paths"]):
        raise ValueError("selected image history archive is already retired")
    if (_contains_path(pointer, selected) or _contains_path(catalog, selected)
            or _contains_path(state.get("resources"), selected)
            or _contains_path(state.get("rollback_replacements"), selected)):
        raise ValueError("selected archive is still referenced by a retained root")
    claims = store.list_files(publication.ASSETS, (IMAGE_CLAIMS_PREFIX,))
    if claims:
        raise ValueError("image history claims remain; archive retirement is not authorized")
    permits = _image_history_permits(store)
    present_archives = set(store.list_files(publication.ASSETS, (IMAGE_ARCHIVE_PREFIX,)))
    for path in options["archive_paths"]:
        if path not in present_archives:
            raise ValueError("image history archive object is missing")
        key, record = _image_archive_journal(store, path)
        matches = permits.get(record["seal"], [])
        if len(matches) != 1:
            raise ValueError("image history archive lacks a unique final v3 permit: " + key)
    _assert_no_image_archive_references(store, selected)
    after = copy.deepcopy(state)
    after["retired_paths"] = sorted(set(state["retired_paths"]) | selected)
    after["replacement_generation"] = pointer["generation"]
    after["replacement_acks"] = copy.deepcopy(promotion["acks"])
    if any(not RETIRED_PATH.fullmatch(path) for path in after["retired_paths"]):
        raise ValueError("retirement journal contains an unsupported root path")
    if current_promotion_path in after["retired_paths"] or pointer["catalog"]["path"] in after["retired_paths"]:
        raise ValueError("current generation cannot be retired")
    return {
        "before_raw": raw, "after_raw": publication.encode(after),
        "after": after, "pointer": pointer, "selected_paths": sorted(selected),
        "added_paths": sorted(selected),
    }


def _image_archive_report(prepared, options, *, applied, outcome, cas_error=None):
    report = {
        "version": 1, "kind": "reader-image-history-archive-retirement",
        "applied": applied, "outcome": outcome,
        "expected_generation": options["expected_generation"],
        "retirement_path": STATE,
        "before_sha256": _sha(prepared["before_raw"]),
        "after_sha256": _sha(prepared["after_raw"]),
        "selected_archive_paths": copy.deepcopy(prepared["selected_paths"]),
        "added_retired_paths": copy.deepcopy(prepared["added_paths"]),
        "retired_paths_after": len(prepared["after"]["retired_paths"]),
        "replacement_generation": prepared["after"]["replacement_generation"],
        "objects_deleted": False, "deletion_authorized": False,
        "ordinary_gc_required": True, "graph_complete": False, "fully_unreferenced": False,
    }
    if cas_error is not None:
        report["cas_error"] = cas_error
    return report


def retire_image_history_archives(store, options, *, apply=False, conditional_store=None, now=None):
    """Retire final image-history transaction inputs; ordinary GC deletes them."""
    options = _validate_image_archive_options(options)
    now = now or datetime.now(timezone.utc)
    if not apply:
        raw = store.read_bytes(publication.ASSETS, STATE)
        prepared = _prepare_image_archive_retirement(store, raw, options, now)
        return _image_archive_report(prepared, options, applied=False, outcome="planned")
    publication.assert_writer(store)
    if conditional_store is None:
        try:
            from .reader_page_history_store import ConditionalPageHistoryStore
        except ImportError:
            from reader_page_history_store import ConditionalPageHistoryStore
        conditional_store = ConditionalPageHistoryStore(store)
    before, token = conditional_store.read_for_update(publication.ASSETS, STATE)
    if before is None:
        raise FileNotFoundError(STATE)
    if token is None:
        raise ValueError("conditional retirement token is required")
    if _sha(before) != options["expected_retirement_sha256"]:
        raise ValueError("retirement journal differs from the frozen baseline")
    prepared = _prepare_image_archive_retirement(store, before, options, now)
    observed, latest_token = conditional_store.read_for_update(publication.ASSETS, STATE)
    if observed != before or latest_token != token:
        raise ValueError("retirement journal changed before conditional write")
    if publication.current(store)[0] != prepared["pointer"]:
        raise ValueError("current Reader generation changed before retirement write")
    publication.assert_writer(store)
    cas_error = None
    try:
        conditional_store.put_if_match(publication.ASSETS, STATE, prepared["after_raw"], token)
    except Exception as error:
        cas_error = type(error).__name__
    try:
        actual, _ = conditional_store.read_for_update(publication.ASSETS, STATE)
        if actual == prepared["after_raw"]:
            outcome = "applied"
        elif actual == before:
            outcome = "unknown"
        else:
            outcome = "conflict"
    except Exception:
        outcome = "unknown"
    return _image_archive_report(prepared, options, applied=outcome == "applied",
                                 outcome=outcome, cas_error=cas_error)


def _validate_abandoned_options(options):
    if (not isinstance(options, dict)
            or set(options) != {"expected_generation", "expected_retirement_sha256", "retire_generations"}):
        raise ValueError("retire-abandoned-generations requires exact generation, retirement digest and generations")
    generation = options["expected_generation"]
    digest = options["expected_retirement_sha256"]
    generations = options["retire_generations"]
    if not isinstance(generation, str) or not re.fullmatch(r"[0-9a-f]{64}", generation):
        raise ValueError("invalid expected generation")
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError("invalid expected retirement digest")
    if (not isinstance(generations, list) or not generations
            or generations != sorted(set(generations))
            or any(not isinstance(generation, str) or not re.fullmatch(r"[0-9a-f]{64}", generation)
                   for generation in generations)):
        raise ValueError("retire_generations must be a sorted unique list of exact generation IDs")
    return copy.deepcopy(options)


def _read_retained_json(store, path):
    raw = store.read_bytes(publication.ASSETS, path)
    if raw.startswith(b"\x1f\x8b"):
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
            raw = stream.read(16 * 1024 * 1024 + 1)
        if len(raw) > 16 * 1024 * 1024:
            raise ValueError("retained Reader root expands beyond limit")
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError("invalid retained Reader root")
    return value


def _abandoned_promotion(store, generation, now):
    catalog_path = f"reader-index/v3/generations/{generation}/catalog.json"
    promotion_path = f"{PROMOTIONS}{generation}.json"
    value = json.loads(store.read_bytes(publication.ASSETS, promotion_path))
    if (not isinstance(value, dict) or value.get("version") != 1
            or value.get("kind") != "reader-reading-promotion"
            or value.get("generation") != generation):
        raise ValueError("invalid abandoned generation promotion")
    resources = value.get("resources")
    if not isinstance(resources, list) or len(resources) != 1 or not isinstance(resources[0], dict):
        raise ValueError("invalid abandoned generation catalog pin")
    ref = copy.deepcopy(resources[0])
    publication.index_resource(ref)
    if ref["path"] != catalog_path:
        raise ValueError("abandoned generation catalog path mismatch")
    acks = value.get("acks")
    if (not isinstance(acks, dict) or set(acks) != {"hf", "pages"}
            or any(type(flag) is not bool for flag in acks.values())):
        raise ValueError("invalid abandoned generation acknowledgments")
    if acks == ACKED:
        raise ValueError("abandoned generation already has dual acknowledgments")
    days = value.get("retention_days", RETENTION_DAYS)
    if type(days) is not int or days < 0:
        raise ValueError("invalid abandoned generation retention")
    try:
        created = datetime.fromisoformat(str(value["created_at"]).replace("Z", "+00:00"))
    except (KeyError, ValueError) as error:
        raise ValueError("invalid abandoned generation timestamp") from error
    if created.tzinfo is None or created > now:
        raise ValueError("invalid abandoned generation timestamp")
    if now - created < timedelta(days=min(days, RETENTION_DAYS)):
        raise ValueError("abandoned generation retention has not elapsed")
    catalog = publication.validate_catalog(publication.read_index(store, ref))
    if catalog.get("generation") != generation:
        raise ValueError("abandoned generation catalog mismatch")
    return promotion_path, catalog_path, ref


def _scan_store(store):
    if not (os.environ.get("HF_S3_ACCESS_KEY_ID") and os.environ.get("HF_S3_SECRET_ACCESS_KEY")):
        return store
    try:
        from .reader_bucket_store import S3BucketStore
    except ImportError:
        from reader_bucket_store import S3BucketStore
    return S3BucketStore()


def _assert_no_retained_generation_references(store, selected_paths, selected_generations):
    paths = []
    for prefix in ("reader-index/v3/", "reader-index/processing/"):
        paths.extend(sorted(store.list_files(publication.ASSETS, (prefix,))))

    def inspect(path):
        if path in selected_paths or path in {STATE, publication.POINTER}:
            return None
        if not path.endswith((".json", ".json.gz")):
            return None
        try:
            value = _read_retained_json(store, path)
        except FileNotFoundError:
            return None
        if (_contains_path(value, selected_paths)
                or value.get("rollback_target") in selected_generations):
            raise ValueError("abandoned generation remains referenced by another retained root")
        return None

    if not paths:
        return
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(24, len(paths))) as pool:
        list(pool.map(inspect, paths))


def _prepare_abandoned_generations(store, raw, options, now, scan=None):
    if _sha(raw) != options["expected_retirement_sha256"]:
        raise ValueError("retirement journal differs from the frozen baseline")
    state = json.loads(raw)
    _, aliases = _validate_retirement_state(state)
    pointer, catalog = publication.current(store)
    if not pointer or pointer["generation"] != options["expected_generation"]:
        raise ValueError("current Reader generation changed")
    current_promotion_path = f"{PROMOTIONS}{pointer['generation']}.json"
    try:
        from .reader_page_history_publish import _verified_current_promotion
    except ImportError:
        from reader_page_history_publish import _verified_current_promotion
    current_promotion_raw = _verified_current_promotion(store, pointer["generation"], pointer)
    current_promotion = json.loads(current_promotion_raw)
    selected_generations = options["retire_generations"]
    selected_set = set(selected_generations)
    if pointer["generation"] in selected_set:
        raise ValueError("current generation cannot be retired")
    selected_paths = set()
    for generation in selected_generations:
        catalog_path = f"reader-index/v3/generations/{generation}/catalog.json"
        promotion_path = f"{PROMOTIONS}{generation}.json"
        if catalog_path == pointer["catalog"]["path"]:
            raise ValueError("current generation cannot be retired")
        if catalog_path in state["retired_paths"] or promotion_path in state["retired_paths"]:
            raise ValueError("abandoned generation is already retired")
        selected_paths.update((promotion_path, catalog_path))
    if selected_set & set(aliases):
        raise ValueError("abandoned generation remains a rollback alias")
    if _contains_path(pointer, selected_paths) or _contains_path(catalog, selected_paths):
        raise ValueError("current generation references abandoned generation")
    if _contains_path(state, selected_paths):
        raise ValueError("abandoned generation remains pinned by retirement state")
    added = set()
    selected_refs = []
    for generation in selected_generations:
        promotion_path, catalog_path, ref = _abandoned_promotion(store, generation, now)
        added.update((promotion_path, catalog_path))
        selected_refs.append(ref)
    _assert_no_retained_generation_references(scan or store, selected_paths, selected_set)
    after = copy.deepcopy(state)
    after["retired_paths"] = sorted(set(state["retired_paths"]) | added)
    after["replacement_generation"] = pointer["generation"]
    after["replacement_acks"] = copy.deepcopy(current_promotion["acks"])
    if any(not RETIRED_PATH.fullmatch(path) for path in after["retired_paths"]):
        raise ValueError("retirement journal contains an unsupported root path")
    if current_promotion_path in after["retired_paths"] or pointer["catalog"]["path"] in after["retired_paths"]:
        raise ValueError("current generation cannot be retired")
    return {
        "before_raw": raw, "after_raw": publication.encode(after),
        "after": after, "pointer": pointer,
        "selected_refs": sorted(selected_refs, key=lambda ref: ref["path"]),
        "added_paths": sorted(added),
    }


def _abandoned_report(prepared, options, *, applied, outcome, cas_error=None):
    report = {
        "version": 1, "kind": "reader-abandoned-generation-retirement",
        "applied": applied, "outcome": outcome,
        "expected_generation": options["expected_generation"],
        "retirement_path": STATE,
        "before_sha256": _sha(prepared["before_raw"]),
        "after_sha256": _sha(prepared["after_raw"]),
        "retired_generations": copy.deepcopy(options["retire_generations"]),
        "selected_roots": copy.deepcopy(prepared["selected_refs"]),
        "added_retired_paths": copy.deepcopy(prepared["added_paths"]),
        "resources_remaining": len(prepared["after"]["resources"]),
        "aliases_remaining": len(prepared["after"].get("rollback_replacements", {})),
        "retired_paths_after": len(prepared["after"]["retired_paths"]),
        "replacement_generation": prepared["after"]["replacement_generation"],
        "objects_deleted": False, "deletion_authorized": False,
        "ordinary_gc_required": True, "graph_complete": False, "fully_unreferenced": False,
    }
    if cas_error is not None:
        report["cas_error"] = cas_error
    return report


def retire_abandoned_generations(store, options, *, apply=False, conditional_store=None, now=None, s3=None):
    """Retire aged unacknowledged historical generations after exact reference proof.

    This only adds exact catalog and promotion paths to the retirement journal.
    It never deletes content and never changes retained pins, aliases, or inputs.
    """
    options = _validate_abandoned_options(options)
    now = now or datetime.now(timezone.utc)
    scan = s3 or _scan_store(store)
    if not apply:
        raw = scan.read_bytes(publication.ASSETS, STATE)
        prepared = _prepare_abandoned_generations(store, raw, options, now, scan=scan)
        return _abandoned_report(prepared, options, applied=False, outcome="planned")
    publication.assert_writer(store)
    if conditional_store is None:
        try:
            from .reader_page_history_store import ConditionalPageHistoryStore
        except ImportError:
            from reader_page_history_store import ConditionalPageHistoryStore
        conditional_store = ConditionalPageHistoryStore(store)
    before, token = conditional_store.read_for_update(publication.ASSETS, STATE)
    if before is None:
        raise FileNotFoundError(STATE)
    if token is None:
        raise ValueError("conditional retirement token is required")
    if _sha(before) != options["expected_retirement_sha256"]:
        raise ValueError("retirement journal differs from the frozen baseline")
    prepared = _prepare_abandoned_generations(store, before, options, now, scan=scan)
    observed, latest_token = conditional_store.read_for_update(publication.ASSETS, STATE)
    if observed != before or latest_token != token:
        raise ValueError("retirement journal changed before conditional write")
    if publication.current(store)[0] != prepared["pointer"]:
        raise ValueError("current Reader generation changed before retirement write")
    publication.assert_writer(store)
    cas_error = None
    try:
        conditional_store.put_if_match(publication.ASSETS, STATE, prepared["after_raw"], token)
    except Exception as error:
        cas_error = type(error).__name__
    try:
        actual, _ = conditional_store.read_for_update(publication.ASSETS, STATE)
        if actual == prepared["after_raw"]:
            outcome = "applied"
        elif actual == before:
            outcome = "unknown"
        else:
            outcome = "conflict"
    except Exception:
        outcome = "unknown"
    return _abandoned_report(prepared, options, applied=outcome == "applied",
                             outcome=outcome, cas_error=cas_error)
