"""Compact one exact legacy catalog without accumulating decoded kept generations.

Generation objects are bounded and parsed once. Kept JSON slices and tombstones
are spooled in separate temporary files. The public API still returns bytes,
so one contiguous output allocation (bounded independently) is unavoidable.
"""
from contextlib import ExitStack
import gzip
import io
import re
from tempfile import TemporaryFile

if __package__:
    from . import reader_catalog_wire as wire, reader_lifecycle as lifecycle
    from .reader_gc_stream import HashingReader
else:
    import reader_catalog_wire as wire, reader_lifecycle as lifecycle
    from reader_gc_stream import HashingReader

MAX_SOURCE = 4 * 1024**3  # Legacy parents can exceed 2 GiB.
MAX_TARGET = 512 * 1024**2  # Public bytes-returning interface.
MAX_HEADER = 1024**2


def _tombstone(name, item, current, stamp):
    snapshot = item.get('snapshot')
    if (not re.fullmatch(r'[0-9a-f]{32}', name) or not isinstance(snapshot, dict)
            or snapshot.get('bucket') != lifecycle.READER_ASSETS_BUCKET
            or snapshot.get('path') != f'reader-index/generations/{name}/reader_assets.json.gz'):
        # Never authorize deletion of a path not owned by this generation.
        snapshot = None
    return {'replacement_generation': current, 'replacement_acks': {'hf': True, 'pages': True},
            'sidecar_sha256': item.get('sidecar_sha256'), 'snapshot': snapshot, 'retired_at': stamp}


def _copy(stream, out):
    stream.seek(0)
    while chunk := stream.read(wire.BLOCK):
        out.write(chunk)


def compact(chunks, compressed, *, current, acknowledged, grace_days, now, acknowledge_withdrawals):
    if (type(acknowledged) is not bool or type(acknowledge_withdrawals) is not bool
            or not isinstance(current, str) or not current):
        raise ValueError('invalid compaction identity or acknowledgment')
    if type(grace_days) is not int or grace_days < 0:
        raise ValueError('generation grace cannot be negative')
    stamp = now if isinstance(now, str) else (now.isoformat() if now else lifecycle.now_iso())
    source = HashingReader(chunks)
    counts = {'kept': 0, 'dropped': 0, 'retired_generations': 0, 'withdrawal_acks_updated': 0}
    with ExitStack() as stack:
        stream = stack.enter_context(io.BufferedReader(source))
        decoded = stack.enter_context(gzip.GzipFile(fileobj=stream)) if compressed else stream
        reader = wire._Reader(decoded, MAX_SOURCE, wire.MAX_ENTRY_BYTES)
        events = reader.events()
        kept = stack.enter_context(TemporaryFile())
        retired = stack.enter_context(TemporaryFile())
        head = {}
        names = set()
        kept_current = False
        # Preserve opaque top-level fields. Emit current before generations:
        # existing streaming GC/identity readers depend on that ordering.
        header_size = 0

        def append(spool, count, name, value):
            member = (b',' if count else b'') + wire._encode(name) + b':' + wire._catalog_json(value)
            if kept.tell() + retired.tell() + header_size + len(member) > MAX_TARGET:
                raise ValueError('compacted catalog exceeds output budget')
            spool.write(member)

        try:
            for section in wire._map(events, wire.MAX_ENTRY_BYTES):
                # Legacy graph/identity readers use dotted ijson prefixes. Do
                # not emit a field that can masquerade as one of their paths.
                if '.' in section:
                    raise ValueError('ambiguous dotted catalog header')
                if section not in ('generations', 'retired_generations'):
                    field = wire._value(events, next(events), MAX_HEADER)
                    if section == 'version' and (type(field) is not int or field != lifecycle.CATALOG_VERSION):
                        raise ValueError('unsupported catalog version')
                    if section == 'kind' and field != 'reader-catalog':
                        raise ValueError('unsupported catalog kind')
                    raw = wire._catalog_json(field)
                    header_size += len(wire._encode(section)) + len(raw) + 2
                    if header_size > MAX_HEADER:
                        raise ValueError('catalog header exceeds budget')
                    head[section] = raw
                    if section == 'current' and (not isinstance(field, dict) or field.get('generation') != current):
                        raise ValueError('catalog current generation changed')
                    if section == 'redirect_sidecar_pending':
                        raise ValueError('catalog sidecar reconciliation is pending')
                    continue
                for name in wire._map(events, wire.MAX_ENTRY_BYTES):
                    if not name or '.' in name or name in names:
                        raise ValueError('duplicate or ambiguous catalog generation identity')
                    names.add(name)
                    item = wire._value(events, next(events), wire.MAX_ENTRY_BYTES)
                    if not isinstance(item, dict):
                        raise ValueError('invalid catalog generation')
                    if section == 'retired_generations':
                        acks = item.get('replacement_acks')
                        if item.get('withdrawal_reset_id') and (not isinstance(acks, dict)
                                or set(acks) != {'hf', 'pages'} or any(type(v) is not bool for v in acks.values())):
                            raise ValueError('invalid withdrawal acknowledgment flags')
                        if (acknowledged and acknowledge_withdrawals and item.get('withdrawal_reset_id')
                                and not lifecycle.dual_acked(acks)):
                            item = {**item, 'replacement_generation': current,
                                    'replacement_acks': {'hf': True, 'pages': True}, 'retired_at': stamp}
                            counts['withdrawal_acks_updated'] += 1
                    else:
                        item.setdefault('generation', name)
                        if item['generation'] != name:
                            raise ValueError('catalog generation key differs')
                        live = {**item, 'replacement_acks': {'hf': True, 'pages': True}}
                        if name == current or not acknowledged or lifecycle.generation_live(live, current, now=stamp, grace_days=grace_days):
                            append(kept, counts['kept'], name, item)
                            counts['kept'] += 1
                            kept_current |= name == current
                            continue
                        item = _tombstone(name, item, current, stamp)
                        counts['dropped'] += 1
                    append(retired, counts['retired_generations'], name, item)
                    counts['retired_generations'] += 1
            if next(events, None) is not None or not {'version', 'kind', 'current'} <= head.keys() or not kept_current:
                raise ValueError('catalog header/current missing or trailing data')
        except StopIteration as error:
            raise ValueError('truncated catalog') from error

        fields = [wire._encode(k) + b':' + head[k] for k in sorted(head)]
        prefix = b'{' + b','.join(fields) + b',"generations":{'
        middle = b'},"retired_generations":{' if counts['retired_generations'] else b''
        suffix = b'}}\n'
        if len(prefix) + kept.tell() + len(middle) + retired.tell() + len(suffix) > MAX_TARGET:
            raise ValueError('compacted catalog exceeds output budget')
        # On CPython getvalue() shares the final flat buffer until mutation. No
        # second decoded tree (or full Unicode JSON string) is retained here.
        with io.BytesIO() as out:
            out.write(prefix)
            _copy(kept, out)
            if middle:
                out.write(middle)
                _copy(retired, out)
            out.write(suffix)
            result = out.getvalue()
        counts['source_bytes'] = source.bytes_read
        return result, source.hash.hexdigest(), counts
