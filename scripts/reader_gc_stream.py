"""Stream graph-relevant JSON without retaining OCR text or positioned spans."""
import gzip
import hashlib
import io
import re


SKIP_FIELDS = {"text", "text_spans", "layout", "blocks", "error", "source_url", "source_path",
               "source", "observations"}


class HashingReader(io.RawIOBase):
    def __init__(self, chunks):
        self.chunks = iter(chunks)
        self.buffer = b""
        self.hash = hashlib.sha256()
        self.bytes_read = 0

    def readable(self):
        return True

    def readinto(self, target):
        while not self.buffer:
            try:
                self.buffer = next(self.chunks)
                self.hash.update(self.buffer)
                self.bytes_read += len(self.buffer)
            except StopIteration:
                return 0
        size = min(len(target), len(self.buffer))
        target[:size] = self.buffer[:size]
        self.buffer = self.buffer[size:]
        return size


def _open_json_stream(chunks, compressed):
    source = HashingReader(chunks)
    stream = io.BufferedReader(source)
    decoded = gzip.GzipFile(fileobj=stream) if compressed else stream
    return source, stream, decoded


def _drain_wire(stream):
    while stream.read(65536):
        pass


def _skip_graph_field(prefix, value):
    return value in SKIP_FIELDS and not (
        value == 'source' and prefix in {'databases.RMRB', 'databases.PLA', 'archives.item'})


def graph_json(chunks, compressed=False):
    import ijson
    source, stream, decoded = _open_json_stream(chunks, compressed)
    builder = ijson.ObjectBuilder()
    skip_value, skip_depth, possible_text_resource = False, 0, False
    for prefix, event, value in ijson.parse(decoded, use_float=True):
        if skip_depth:
            skip_depth += event in {"start_map", "start_array"}
            skip_depth -= event in {"end_map", "end_array"}
            continue
        if possible_text_resource:
            possible_text_resource = False
            if event in {"start_map", "start_array"}:
                builder.event("map_key", "text")
                builder.event(event, value)
            continue
        if skip_value:
            skip_value = False
            skip_depth = int(event in {"start_map", "start_array"})
            continue
        if event == "map_key":
            if value == "text":
                if prefix.rsplit(".", 1)[-1] != "components":
                    possible_text_resource = True
                    continue
            elif _skip_graph_field(prefix, value):
                skip_value = True
                continue
        builder.event(event, value)
    _drain_wire(stream)
    if not isinstance(builder.value, dict):
        raise ValueError("expected a JSON object")
    return builder.value, source.hash.hexdigest()


def _starts_catalog_entry(prefix, name):
    return prefix == f"generations.{name}" and name is not None and prefix.startswith("generations.")


def _catalog_entries(events, top, object_builder):
    current, name, entry, depth = None, None, None, 0
    for prefix, event, value in events:
        if prefix == "current.generation" and event == "string":
            current = value
        if entry is None and prefix == "generations":
            if event == "map_key":
                name = value
                continue
            if event in {"start_map", "end_map"}:
                top.event(event, value)
                continue
        if entry is not None or _starts_catalog_entry(prefix, name):
            if entry is None:
                entry, depth = object_builder(), 0
            entry.event(event, value)
            depth += event in {"start_map", "start_array"}
            depth -= event in {"end_map", "end_array"}
            if not depth:
                item, entry = entry.value, None
                yield name, item, current
            continue
        top.event(event, value)


def _deduplicate_references(references, seen):
    kept = []
    for ref in references:
        if not isinstance(ref, dict):
            kept.append(ref)
            continue
        identity = ref.get("bucket"), ref.get("path")
        if identity not in seen:
            kept.append(ref)
            seen.add(identity)
    return kept


def catalog_json(chunks, compressed=False, grace_days=0, *, deduplicate_references=True):
    """Stream a Reader catalog keeping every generation id but only live references.

    Superseded, acknowledged generations are reduced to identity stubs. Live
    generations keep only references not already kept by another live
    generation, so the walk still visits every live reference exactly once.
    Callers validating an individual live entry may disable deduplication to
    retain its exact references. Retired-entry pruning is unchanged.
    """
    import ijson
    try:
        from .reader_lifecycle import generation_live
    except ImportError:
        from reader_lifecycle import generation_live
    source, stream, decoded = _open_json_stream(chunks, compressed)
    top = ijson.ObjectBuilder()
    generations, seen = {}, set()
    events = ijson.parse(decoded, use_float=True)
    for name, item, current in _catalog_entries(events, top, ijson.ObjectBuilder):
        if isinstance(item, dict):
            live = current is None or generation_live(item, current, grace_days=grace_days)
            if not live:
                item.pop("references", None)
                item["gc_stub"] = True
            elif deduplicate_references and isinstance(item.get("references"), list):
                item["references"] = _deduplicate_references(item["references"], seen)
        generations[name] = item
    _drain_wire(stream)
    payload = top.value
    if not isinstance(payload, dict):
        raise ValueError("expected a JSON object")
    if "generations" in payload:
        payload["generations"] = generations
    return payload, source.hash.hexdigest()


def compact_catalog_stream(chunks, compressed=False, *, current, acknowledged,
                           grace_days=0, now=None, acknowledge_withdrawals=True):
    """Retain pinned rollback generations while compacting eligible siblings."""
    if __package__:
        from .reader_catalog_compaction import compact
    else:
        from reader_catalog_compaction import compact
    return compact(chunks, compressed, current=current, acknowledged=acknowledged,
                   grace_days=grace_days, now=now, acknowledge_withdrawals=acknowledge_withdrawals)


def _catalog_cursor(events):
    current = None
    names = set()
    bound = None
    redirect_sidecar_pending = False
    for prefix, event, value in events:
        if prefix == '' and event == 'map_key' and value == 'redirect_sidecar_pending':
            redirect_sidecar_pending = True
        if prefix == "current.generation" and event == "string":
            current = value
            continue
        if prefix == "generations" and event == "map_key":
            names.add(value)
            continue
        if current and prefix == f"generations.{current}.sidecar_sha256" and event == "string":
            bound = value
    return current, names, bound, redirect_sidecar_pending


def catalog_identity(chunks, compressed=False):
    """Stream only the cursor identity needed before a full compaction pass.

    Returns the current generation, the sidecar digest it binds, and the exact
    wire digest. Nothing else is retained, so this stays bounded on a catalog
    that is several gigabytes.
    """
    import ijson
    source, stream, decoded = _open_json_stream(chunks, compressed)
    current, names, bound, redirect_sidecar_pending = _catalog_cursor(ijson.parse(decoded, use_float=True))
    _drain_wire(stream)
    if current is None or current not in names:
        raise ValueError("Reader catalog has no current generation")
    return {"current": current, "bound_sidecar_sha256": bound,
            "redirect_sidecar_pending": redirect_sidecar_pending}, source.hash.hexdigest()
