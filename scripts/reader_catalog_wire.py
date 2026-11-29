"""Bounded streaming primitives for Reader catalog transformations, with no storage adapter."""
from decimal import Decimal
import hashlib
import json
import re

import ijson

BLOCK = 64 * 1024
MAX_ENTRY_BYTES = 48 * 1024 * 1024
ESCAPED_SURROGATE = re.compile(rb'\\u[dD][89a-fA-F][0-9a-fA-F]{2}')


def _encode(value, *, sort_keys=False):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'),
                      sort_keys=sort_keys, allow_nan=False).encode('utf-8')


class _Reader:
    def __init__(self, stream, limit, entry_limit):
        self.stream, self.limit, self.entry_limit = stream, limit, entry_limit
        self.size = self.progress = 0
        self.hash = hashlib.sha256()
        self.tail = b''

    def read(self, size):
        pending = self.entry_limit + BLOCK - (self.size - self.progress)
        n = min(size, self.limit - self.size + 1, pending + 1)
        raw = self.stream.read(n)
        if not isinstance(raw, bytes) or len(raw) > n:
            raise ValueError('catalog requires a bounded binary reader')
        self.size += len(raw)
        if self.size > self.limit:
            raise ValueError('catalog source exceeds byte limit')
        if len(raw) > pending:
            raise ValueError('catalog token exceeds entry limit')
        if raw:
            window = self.tail + raw
            if ESCAPED_SURROGATE.search(window):
                raise ValueError('catalog uses an unsupported Unicode surrogate escape')
            self.tail = window[-5:]
        self.hash.update(raw)
        return raw

    def events(self):
        try:
            for item in ijson.basic_parse(self, buf_size=BLOCK):
                self.progress = self.size
                yield item
        except ijson.JSONError as error:
            raise ValueError('malformed catalog JSON') from error


class _UniqueMap(dict):
    def __setitem__(self, key, value):
        if key in self:
            raise ValueError('duplicate catalog field')
        super().__setitem__(key, value)


def _value(events, first, limit):
    builder = ijson.ObjectBuilder(map_type=_UniqueMap)
    depth, size, count = 0, 0, 0
    event, value = first
    while True:
        size += 1 + (len(value.encode('utf-8')) if isinstance(value, str) else
                     len(str(value)) if value is not None else 0)
        count += 1
        depth += (event in ('start_map', 'start_array')) - (event in ('end_map', 'end_array'))
        if size > limit or depth > 64 or count > 2_000_000:
            raise ValueError('catalog entry exceeds size or depth limit')
        builder.event(event, value)
        if not depth:
            return builder.value
        event, value = next(events)


def _catalog_json(value):
    # Preserve opaque decimal fields; do not silently round-trip via float.
    try:
        return _encode(value)
    except TypeError:
        if isinstance(value, Decimal):
            return str(value).encode('ascii')
        if isinstance(value, dict):
            return b'{' + b','.join(_encode(k) + b':' + _catalog_json(v) for k, v in value.items()) + b'}'
        if isinstance(value, list):
            return b'[' + b','.join(map(_catalog_json, value)) + b']'
        raise


def _map(events, limit):
    if next(events)[0] != 'start_map':
        raise ValueError('expected a catalog object')
    names = set()
    name_bytes = 0
    for event, name in events:
        if event == 'end_map':
            return
        if event != 'map_key' or name in names:
            raise ValueError('invalid or duplicate catalog map field')
        size = len(name.encode('utf-8'))
        name_bytes += size
        if len(names) >= 65536 or size > min(limit, BLOCK) or name_bytes > 8 * 1024 * 1024:
            raise ValueError('catalog map exceeds field limit')
        names.add(name)
        yield name
    raise ValueError('incomplete catalog object')
