"""Retire acknowledged v3 history roots without mutating immutable generations."""

from datetime import datetime, timedelta, timezone
import copy
import hashlib
import json
import re

try:
    from . import publish_reader_v3 as publication
except ImportError:
    import publish_reader_v3 as publication

STATE = "reader-index/v3/retirement.json"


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
        if created.tzinfo is None or now - created < timedelta(days=record.get("retention_days", 30)):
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
    r"processing/(?:v3|djvu|office-chapters)-[0-9a-f]{32}\.json)\Z")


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
    if created.tzinfo is None or now - created < timedelta(days=days):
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
