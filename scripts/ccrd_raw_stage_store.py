"""Exact CCRD raw staging transport, not a publisher or a writer fence.

The plan supplies local pin bytes, the authenticated closure from ``references``
or ``bootstrap_references``, and the subset of raw keys approved for upload.
This adapter checks the binding, not the provenance of those approvals or the
contents of a decoded release. Use a dedicated client, sequentially. The caller
owns current preconditions (including endpoint and writer/GC coordination) and
recovery across invocations; neither an exact GET nor If-None-Match is a fence.
"""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import tempfile
from urllib.parse import quote

try:
    from . import ccrd_lifecycle as lifecycle
    from . import ccrd_raw_staging_pin as pin
    from .reader_bucket_store import S3BucketStore, s3_error_code
except ImportError:
    import ccrd_lifecycle as lifecycle
    import ccrd_raw_staging_pin as pin
    from reader_bucket_store import S3BucketStore, s3_error_code

_CHUNK = 1024 * 1024
_NEWSPAPER = re.compile(r'indexes/newspapers/(?:RMRB|PLA)/[0-9a-f]{64}\.sqlite3\Z')
_RAW_NAMES = (('archives', 'zip'), ('manifests', 'jsonl'), ('metadata', 'json.gz'), ('objects', 'txt'))


class IntegrityError(ValueError):
    """Observed bytes are not the bound identity."""


class WriteOutcomeUnknown(RuntimeError):
    """A create was not fully confirmed; even an exact readback cannot admit another write."""

    def __init__(self, key, *, exact_readback=False):
        self.key, self.exact_readback = key, exact_readback
        detail = 'exact bytes observed' if exact_readback else 'exact readback unconfirmed'
        super().__init__(f'CCRD create unconfirmed for {key} ({detail}); stop, observe, do not replay')


def _error_details(error):
    try:
        return s3_error_code(error)
    except (AttributeError, TypeError):
        return None, None  # No usable service response; not absence or a rejection.


def _acknowledged(result):
    meta = result.get('ResponseMetadata') if isinstance(result, dict) else None
    return (isinstance(meta, dict) and type(meta.get('HTTPStatusCode')) is int
            and meta['HTTPStatusCode'] in (200, 201) and type(meta.get('RetryAttempts')) is int
            and meta['RetryAttempts'] == 0)


def _check_create_result(key, result):
    if type(result) is not str or result not in ('created', 'verified-existing'):
        raise WriteOutcomeUnknown(key)
    return result


def _chunks(stream, size):
    count = 0
    while True:
        chunk = stream.read(min(_CHUNK, size - count + 1))
        if type(chunk) is not bytes or count + len(chunk) > size:
            raise IntegrityError('CCRD body exceeds or differs from the exact byte count')
        if not chunk:
            break
        count += len(chunk)
        yield chunk
    if count != size:
        raise IntegrityError('CCRD body is truncated')


def _hash(chunks, copy_to=None):
    digest = hashlib.sha256()
    for chunk in chunks:
        digest.update(chunk)
        if copy_to is not None:
            copy_to.write(chunk)
    return digest.hexdigest()


@contextmanager
def _verified_body(source, size, sha):
    if type(source) is bytes:
        if len(source) != size or lifecycle.digest(source) != sha:
            raise IntegrityError('CCRD local artifact differs from its approved identity')
        yield source
        return
    # The uploaded file is a private snapshot of the bytes actually hashed,
    # not a second open of a mutable path (nor a writable original descriptor).
    def open_regular(path, flags):
        return os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK)

    with open(source, 'rb', opener=open_regular) as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size != size:
            raise IntegrityError('CCRD local artifact is not a regular file of the approved size')
        with tempfile.TemporaryFile() as snapshot:
            if _hash(_chunks(stream, size), snapshot) != sha:
                raise IntegrityError('CCRD local artifact differs from its approved identity')
            snapshot.seek(0)
            yield snapshot


class S3Store:
    """One local validated pin and its exact, qualified object inventory.

    ``refs`` must come from the plan's approval-checked pin validator, not a
    bucket read/retention scan. ``artifacts`` maps approved raw keys to Path or
    immutable bytes. Pass a dedicated ``store`` only if its client already
    uses a single attempt, otherwise the default adapter configures its own.
    The create methods return ``created`` or ``verified-existing`` (identity
    only, not authorship). After an unconfirmed PUT, even if the exact bytes
    are present, this instance is read-only. ``before_create()`` must raise
    or return False to block the current PUT. A key is never re-sent.
    """

    def __init__(self, *, pin_path: str, pin_bytes: bytes, refs, artifacts, store=None):
        if (type(pin_bytes) is not bytes or not 0 < len(pin_bytes) <= pin.MAX_PIN
                or type(pin_path) is not str
                or pin_path != f'{pin.PIN_PREFIX}{lifecycle.digest(pin_bytes)}.json'):
            raise ValueError('invalid CCRD pin key or bytes')
        value = json.loads(pin_bytes)
        if lifecycle.canonical(value) != pin_bytes:
            raise ValueError('CCRD pin bytes must be canonical')
        # Recompute the declaration from LOCAL bytes only. Retention validation
        # does not authenticate approvals; the caller supplies that exact closure.
        declared = {ref['path']: ref for ref in lifecycle.references(value, pin_path)}
        identities = {}
        for ref in refs:
            lifecycle.resource(ref)
            key, size, sha = ref['path'], ref['bytes'], ref['sha256']
            limit = pin.MAX_NEWSPAPER_DATABASE if _NEWSPAPER.fullmatch(key) else pin.MAX_INDEX_MEMBER
            if declared.get(key) != ref or key in identities or size > limit:
                raise ValueError('CCRD reference is not a unique bounded member of the pin')
            identities[key] = (size, sha)
        if identities.keys() != declared.keys():
            raise ValueError('CCRD approved closure does not cover the pin')
        self._artifacts = dict(artifacts)
        for key, source in self._artifacts.items():
            if (key not in identities or not any(
                    key == f'raw-corpus/v1/{directory}/{identities[key][1]}.{suffix}'
                    for directory, suffix in _RAW_NAMES)
                    or not (type(source) is bytes or isinstance(source, Path))):
                raise ValueError('CCRD local artifact is not an approved raw pin member')
        self._pin_path, self._pin_bytes, self._refs = pin_path, pin_bytes, identities
        self._store, self._client = store, None
        self._attempted = set()
        self._failed_key = None

    def preflight(self) -> None:
        """Resolve credentials and check SDK support, not live permissions or provider behavior."""
        if self._client is not None:
            return
        store = self._store
        if store is None:
            store = S3BucketStore()
            from botocore.config import Config
            store._config = store._config.merge(Config(retries={'mode': 'standard', 'total_max_attempts': 1},
                                                       request_checksum_calculation='when_required',
                                                       response_checksum_validation='when_required'))
        namespace, name = store._location(lifecycle.BUCKET)
        if (namespace, name) != ('vomebook', 'ccrd-index'):
            raise ValueError('unexpected CCRD bucket mapping')
        client = store._client(namespace)
        if (client.meta.config.retries or {}).get('total_max_attempts') != 1:
            raise RuntimeError('CCRD staging requires a single-attempt S3 client')
        shape = client.meta.service_model.operation_model('PutObject').input_shape
        if shape is None or 'IfNoneMatch' not in shape.members:
            raise RuntimeError('CCRD staging requires S3 conditional PutObject support')
        self._client = client

    def _request(self, operation, key, **kwargs):
        write = operation == 'PutObject'
        if operation not in ('GetObject', 'PutObject') or (
                key != self._pin_path and key not in (self._artifacts if write else self._refs)):
            raise ValueError('CCRD request is outside its bound scope')
        self.preflight()
        client = self._client
        events, event = client.meta.events, 'before-send.s3'
        url = f'https://s3.hf.co/{lifecycle.BUCKET}/{quote(key, safe="/")}'
        sent = False

        def once(request, **_):
            nonlocal sent
            # Block SDK redirects/resends and any nested region-discovery request.
            if sent:
                raise RuntimeError('repeated CCRD S3 request blocked')
            if (request.url != url or request.method != ('PUT' if write else 'GET')
                    or write and request.headers.get('If-None-Match') not in ('*', b'*')):
                raise RuntimeError('unexpected CCRD S3 request')
            sent = True

        events.register_first(event, once)
        try:
            call = client.put_object if write else client.get_object
            try:
                response = call(Bucket='ccrd-index', Key=key, **kwargs)
            except Exception as error:
                if not write and sent:
                    code, status = _error_details(error)
                    if status == 404 and code in ('404', 'NoSuchKey', 'NotFound'):
                        return None  # Only an observed exact GET can establish absence.
                raise
        finally:
            events.unregister(event, once)
        if not sent or not isinstance(response, dict):
            raise RuntimeError('CCRD S3 response was not confirmed')
        return response

    def _read(self, key, size, consume):
        response = self._request('GetObject', key)
        if response is None:
            return None
        body, length = response.get('Body'), response.get('ContentLength')
        if body is None:
            raise IntegrityError('CCRD response lacks its body')
        try:
            if type(length) is not int or length != size:
                raise IntegrityError('CCRD response length differs from the exact declared size')
            return consume(_chunks(body, size))
        finally:
            body.close()

    def inspect(self, key: str) -> dict | None:
        """Stream a bound member/manifest: exact identity, None if absent, or an error."""
        if type(key) is not str or key not in self._refs:
            raise ValueError('CCRD key is not in the approved closure')
        size, expected = self._refs[key]
        digest = self._read(key, size, _hash)
        if digest is None:
            return None
        if digest != expected:
            raise IntegrityError('CCRD member SHA-256 differs from the approved identity')
        return {'bytes': size, 'sha256': digest}

    def read_pin(self) -> bytes | None:
        """Read only the bound pin; a mismatch is never treated as absence."""
        raw = self._read(self._pin_path, len(self._pin_bytes), b''.join)
        if raw is not None and raw != self._pin_bytes:
            raise IntegrityError('CCRD staging pin readback differs from the exact bytes')
        return raw

    def _require_pin(self):
        if self.read_pin() is None:
            raise IntegrityError('exact CCRD staging pin is absent')

    def _check_open(self):
        if self._failed_key is not None:
            raise WriteOutcomeUnknown(self._failed_key)

    def create_pin(self, *, before_create) -> str:
        self._check_open()
        if self.read_pin() is not None:
            return 'verified-existing'
        return self._put_once(self._pin_path, self._pin_bytes, len(self._pin_bytes), before_create)

    def create_object(self, key: str, *, before_create) -> str:
        self._check_open()
        if type(key) is not str or key not in self._artifacts:
            raise ValueError('CCRD key is not approved for raw upload')
        if self.inspect(key) is not None:
            self._require_pin()
            return 'verified-existing'
        size, sha = self._refs[key]
        with _verified_body(self._artifacts[key], size, sha) as body:
            return self._put_once(key, body, size, before_create)

    def _put_once(self, key, body, size, before_create):
        if key in self._attempted:
            raise WriteOutcomeUnknown(key)
        self._attempted.add(key)
        is_pin = key == self._pin_path
        try:
            if before_create() is False:
                raise RuntimeError('CCRD staging preconditions refused the write')
            if not is_pin:
                self._require_pin()  # fresh exact read even if a previous PUT verified it
        except BaseException:
            self._attempted.remove(key)  # No PUT was issued.
            raise
        self._failed_key = key  # Remain read-only unless BOTH acknowledgement and readback succeed.
        acknowledged = False
        try:
            result = self._request('PutObject', key, Body=body, ContentLength=size, IfNoneMatch='*',
                                   ContentType='application/json' if is_pin else 'application/octet-stream')
        except Exception as error:
            code, http = _error_details(error)
            if http in (401, 403, 405, 501) or code in (
                    'AccessDenied', 'InvalidAccessKeyId', 'ExpiredToken', 'InvalidToken',
                    'SignatureDoesNotMatch', 'NotImplemented', 'InvalidRequest'):
                raise  # Definite refusal; no reconciliation or fallback write.
        else:
            acknowledged = _acknowledged(result)
        try:
            present = self.read_pin() if is_pin else self.inspect(key)
        except Exception:
            # Never include raw transport diagnostics in an unknown-outcome report.
            raise WriteOutcomeUnknown(key) from None
        if not acknowledged or present is None:
            raise WriteOutcomeUnknown(key, exact_readback=present is not None)
        self._failed_key = None
        return 'created'
