"""Exact CCRD raw journal and current-pointer S3 transport.

Use one dedicated client sequentially. Only one exact send with HTTP 200,
zero SDK retries and a strong ETag is a positive PUT ACK. It is not readback,
admission, or evidence of provider support or writer isolation.
This transport never reconciles a PUT. After an unconfirmed PUT this instance
allows reads only; a new instance is not permission to replay it.
"""
from __future__ import annotations

from io import BytesIO
import re

from . import ccrd_lifecycle as lifecycle
from . import ccrd_raw_staging_pin as pin
from . import ccrd_transaction as journal
from . import ccrd_transaction_roots as roots
from .ccrd_pointer_transition import MAX_POINTER
from .ccrd_raw_stage_store import _chunks
from .reader_bucket_store import S3BucketStore

_LOCATION = ('vomebook', 'ccrd-index')
_BUCKET = '/'.join(_LOCATION)
_POINTER = 'current.json'
_EVENT = 'before-send.s3'  # Service-wide: also covers SDK region-discovery requests.
_GUARDED = {'host', 'range', 'if-match', 'if-none-match', 'if-modified-since', 'if-unmodified-since',
            'content-encoding', 'transfer-encoding', 'x-amz-copy-source'}
_REFUSALS = {(400, 'InvalidRequest'), (405, 'MethodNotAllowed'),
             (409, 'ConditionalRequestConflict'), (412, 'PreconditionFailed'), (501, 'NotImplemented')}


class WriteRefused(RuntimeError):
    """An exact S3 attempt received a known refusal, not a positive ACK."""


class WriteOutcomeUnknown(RuntimeError):
    """No confirmed PUT ACK; observe read-only, never replay on this evidence."""

    def __init__(self, key: str):
        self.key = key
        super().__init__(f'CCRD publication PUT unconfirmed for {key}; inspect read-only, do not replay')


def _etag(value):
    # S3 tags are opaque; require one quoted, strong, header-safe validator.
    if type(value) is not str or not re.fullmatch(r'"[\x21\x23-\x7e]+"', value):
        raise ValueError('CCRD publication requires an exact strong S3 ETag')
    return value


def _status(response):
    meta = response.get('ResponseMetadata') if isinstance(response, dict) else None
    if (isinstance(meta, dict) and type(meta.get('RetryAttempts')) is int and meta['RetryAttempts'] == 0
            and type(meta.get('HTTPStatusCode')) is int):
        return meta['HTTPStatusCode']
    return None


def _error_details(error, operation):
    response = getattr(error, 'response', None)
    if getattr(error, 'operation_name', operation) != operation or not isinstance(response, dict):
        return None, None
    detail = response.get('Error')
    code = detail.get('Code') if isinstance(detail, dict) else None
    return _status(response), code if type(code) is str else None


def _exact_headers(headers, expected):
    observed = {}
    for name, value in headers.items():
        name = name.lower()
        if name in _GUARDED or name in expected:
            if name in observed:
                return False
            observed[name] = value.decode('ascii') if type(value) is bytes else value
    return observed.pop('host', 's3.hf.co') == 's3.hf.co' and observed == expected


def _exact_body(body, raw):
    if raw is None:
        return body in (None, b'')
    # Botocore can wrap a bytes PutObject payload in a seekable BytesIO.
    if type(body) is BytesIO:
        with body.getbuffer() as view:
            return body.tell() == 0 and view == raw
    return type(body) is bytes and body == raw


def _pointer(raw):
    value = pin._json(raw, MAX_POINTER, 'CCRD publication pointer')
    if type(value.get('format')) is not int or value['format'] != 2:
        raise ValueError('CCRD raw publication requires a four-source pointer')
    lifecycle.references(value, _POINTER)


def _member_key(key, kind):
    match = roots.PATH.fullmatch(key) if type(key) is str else None
    if match is None or match[2] != kind:
        raise ValueError('CCRD publication journal key outside its exact namespace')


def _member(key, raw):
    # Use the same content-address and structural checks as journal retention.
    # Cross-object record/intent/evidence identity is the journal's job.
    value = pin._json(raw, journal.MAX_BYTES, 'CCRD journal object', canonical=True)
    try:
        roots.references(value, key)
    except (TypeError, ValueError):
        raise ValueError('invalid CCRD publication journal object') from None


class S3Store:
    """Implements ccrd_transaction.Store and ccrd_pointer_transition.PointerStore.

    An injected ``store`` must supply its own dedicated, single-attempt SDK
    client. Only full GET and conditional PUT on the exact roots/objects are
    exposed. Local preflight checks SDK shape/configuration, not permissions.
    """

    def __init__(self, store=None):
        self._store, self._client = store, None
        self._busy = False
        self._unknown_key = None

    def preflight(self) -> None:
        if self._client is not None:
            return
        store = self._store
        if store is None:
            from botocore.config import Config
            store = S3BucketStore()
            store._config = store._config.merge(Config(retries={'mode': 'standard', 'total_max_attempts': 1},
                                                       request_checksum_calculation='when_required',
                                                       response_checksum_validation='when_required'))
        if tuple(store._location(_BUCKET)) != _LOCATION:
            raise ValueError('unexpected CCRD publication bucket mapping')
        client = store._client(_LOCATION[0])
        attempts = (client.meta.config.retries or {}).get('total_max_attempts')
        if type(attempts) is not int or attempts != 1:
            raise RuntimeError('CCRD publication requires a single-attempt S3 client')
        shape = client.meta.service_model.operation_model('PutObject').input_shape
        if shape is None or not {'IfMatch', 'IfNoneMatch'}.issubset(shape.members):
            raise RuntimeError('CCRD publication requires both S3 conditional PutObject headers')
        self._client = client

    def _request(self, key, *, raw=None, expected_etag=None):
        if type(key) is not str or (key not in (journal.HEAD, _POINTER) and not roots.PATH.fullmatch(key)):
            raise ValueError('CCRD S3 request outside the raw publication namespace')
        write = raw is not None
        if write and self._unknown_key is not None:
            raise WriteOutcomeUnknown(self._unknown_key)
        if self._busy:
            raise RuntimeError('nested CCRD S3 request blocked')
        options, headers = {}, {}
        if write:
            options.update(Body=raw, ContentLength=len(raw), ContentType='application/json')
            headers.update({'content-length': str(len(raw)), 'content-type': 'application/json'})
            if expected_etag is None and key != _POINTER:
                options['IfNoneMatch'] = headers['if-none-match'] = '*'
            elif key in (journal.HEAD, _POINTER):
                options['IfMatch'] = headers['if-match'] = _etag(expected_etag)
            else:
                raise ValueError('CCRD immutable journal objects require create-only PUT')
        method, operation = ('PUT', 'PutObject') if write else ('GET', 'GetObject')
        url = f'https://s3.hf.co/{_BUCKET}/{key}'
        seen, admitted = 0, False

        def once(request, event_name=None, **_):
            nonlocal seen, admitted
            seen += 1  # A blocked request must not be followed by a valid attempt or ACK.
            if (seen != 1 or request.url != url or request.method != method
                    or event_name not in (None, f'{_EVENT}.{operation}')
                    or not _exact_body(getattr(request, 'body', None), raw)
                    or not _exact_headers(request.headers, headers)):
                raise RuntimeError('unexpected or repeated CCRD S3 signed request blocked')
            admitted = True

        self._busy = True
        try:
            self.preflight()
            client = self._client
            call = client.put_object if write else client.get_object
            events = client.meta.events
            events.register_first(_EVENT, once)
            if write:
                self._unknown_key = key  # Keep this latched unless the response resolves the attempt.
            failure = None
            try:
                response = call(Bucket=_LOCATION[1], Key=key, **options)
            except Exception as error:
                failure = error
            finally:
                try:
                    events.unregister(_EVENT, once)
                except Exception:
                    if write:
                        raise WriteOutcomeUnknown(key) from None
                    raise RuntimeError('CCRD publication GET guard cleanup failed') from None
            if failure is not None:
                status, code = _error_details(failure, operation) if admitted and seen == 1 else (None, None)
                if not write:
                    if status == 404 and code == 'NoSuchKey':
                        return None  # A generic 404, missing bucket, or access failure is not absence.
                    raise RuntimeError('exact CCRD publication GET unconfirmed') from None
                if status in (401, 403) or (status, code) in _REFUSALS:
                    self._unknown_key = None
                    raise WriteRefused(f'CCRD publication PUT refused for {key} (HTTP {status})') from None
                raise WriteOutcomeUnknown(key) from None

            ack = admitted and seen == 1 and _status(response) == 200 and 'Error' not in response
            if write:
                if ack:
                    try:
                        _etag(response.get('ETag'))
                    except ValueError:
                        raise WriteOutcomeUnknown(key) from None
                    self._unknown_key = None
                    return None
                raise WriteOutcomeUnknown(key)
            if not ack:
                body = response.get('Body') if isinstance(response, dict) else None
                if body is not None:
                    body.close()
                raise RuntimeError('exact CCRD publication GET unconfirmed')
            return response
        finally:
            self._busy = False

    def _get(self, key, limit):
        response = self._request(key)
        if response is None:
            return None, None
        body, length = response.get('Body'), response.get('ContentLength')
        if body is None:
            raise ValueError('CCRD publication GET lacks a body')
        try:
            if (type(length) is not int or not 0 < length <= limit or 'ContentRange' in response):
                raise ValueError('CCRD publication GET is not a bounded full object')
            tag = _etag(response.get('ETag'))
            return b''.join(_chunks(body, length)), tag
        finally:
            body.close()

    def read_head(self) -> tuple[bytes | None, str | None]:
        raw, tag = self._get(journal.HEAD, journal.MAX_BYTES)
        if raw is not None:
            journal._head(raw)
        return raw, tag

    def put_head(self, raw: bytes, expected_etag: str | None) -> None:
        if type(raw) is not bytes:
            raise ValueError('CCRD journal head requires immutable bytes')
        journal._head(raw)
        self._request(journal.HEAD, raw=raw, expected_etag=expected_etag)

    def _read_member(self, key, kind):
        _member_key(key, kind)
        raw, _ = self._get(key, journal.MAX_BYTES)
        if raw is not None:
            _member(key, raw)
        return raw

    def _put_member(self, key, raw, kind):
        _member_key(key, kind)
        _member(key, raw)
        self._request(key, raw=raw)

    def read_record(self, key: str) -> bytes | None: return self._read_member(key, 'records')
    def put_record(self, key: str, raw: bytes) -> None: self._put_member(key, raw, 'records')
    def read_evidence(self, key: str) -> bytes | None: return self._read_member(key, 'evidence')
    def put_evidence(self, key: str, raw: bytes) -> None: self._put_member(key, raw, 'evidence')
    def read_intent(self, key: str) -> bytes | None: return self._read_member(key, 'intents')
    def put_intent(self, key: str, raw: bytes) -> None: self._put_member(key, raw, 'intents')

    def read_for_update(self) -> tuple[bytes, str]:
        raw, tag = self._get(_POINTER, MAX_POINTER)
        if raw is None:
            raise FileNotFoundError(_POINTER)
        _pointer(raw)
        return raw, tag

    def compare_and_swap(self, *, raw: bytes, expected_etag: str) -> None:
        _pointer(raw)
        self._request(_POINTER, raw=raw, expected_etag=expected_etag)
