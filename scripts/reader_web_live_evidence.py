"""Create one managed Web live-evidence object, never resume an existing one.

The caller seals the full report and supplies the fresh read-only guard and
lease check. This transport is not release authority or a process watchdog.
Any failed commit is observe-only, even if the exact bytes later appear.
"""
from hashlib import sha256
import json
import re

from . import publish_reader_v3 as reader
from .reader_image_history_store import S3ClaimStore, WriteUnconfirmed

PREFIX = 'reader-index/gc/web-managed-live-evidence/v1/'
KIND = 'reader-web-managed-live-evidence'
MAX_BYTES = 64 * 1024


def path(operation):
    if type(operation) is not str or not re.fullmatch(r'[0-9a-f]{32}', operation) or operation == '0' * 32:
        raise ValueError('invalid managed Web evidence operation')
    return PREFIX + operation + '.json'


def _validate(raw, operation):
    if type(raw) is not bytes or not 0 < len(raw) <= MAX_BYTES:
        raise ValueError('invalid managed Web evidence byte type or size')
    try:
        value = json.loads(raw.decode('utf-8'))
        if (type(value) is dict and type(value.get('v')) is int and value['v'] == 1
                and value.get('kind') == KIND and value.get('operation') == operation
                and reader.encode(value) == raw):
            return
    except (ValueError, RecursionError):
        pass
    raise ValueError('invalid or noncanonical managed Web evidence envelope')


def _unconfirmed(reason):
    return WriteUnconfirmed(f'managed Web evidence {reason}; observe only, do not retry')


def _s3(action, failure, *args, before, **condition):
    before()
    try:
        return action(*args, maximum=MAX_BYTES, **condition)
    except Exception:
        pass  # Store errors can chain SDK diagnostics containing request details.
    finally:
        before()
    raise _unconfirmed(failure)


def commit(store, wire, operation, raw, *, guard, before):
    """Return the exact object reference only after clean S3 and resolver reads.

    The hooks must raise on lease expiry. Their exceptions propagate; the
    dedicated store's single PUT includes its own fresh bytes/ETag check.
    """
    key = path(operation)
    _validate(raw, operation)
    resolve = getattr(wire, 'bucket', None)
    if not isinstance(store, S3ClaimStore) or not all(map(callable, (resolve, guard, before))):
        raise ValueError('managed Web evidence requires a claim store, resolver and guards')

    found = _s3(store._get, 'absence unconfirmed', key, before=before)
    if type(found) is not tuple or len(found) != 2 or any(part is not None for part in found):
        raise _unconfirmed('already exists or absence unconfirmed')
    if guard() is not True:
        raise _unconfirmed('guard denied create')
    if _s3(store._put, 'create unconfirmed', key, raw, before=before, IfNoneMatch='*') is not True:
        raise _unconfirmed('create not acknowledged')

    before()
    try:
        seen = resolve(key, MAX_BYTES)  # Wire.bucket redacts its transport errors.
    finally:
        before()
    if type(seen) is not bytes or seen != raw:
        raise _unconfirmed('resolver bytes differ')
    return {'path': key, 'sha256': sha256(raw).hexdigest()}
