"""Fixed-destination GETs for the managed Web terminal evidence barrier.

The caller binds paths and returned bytes to the reviewed identities. These
reads are not atomic or a no-wake guarantee. Socket timeouts and the caller's
cooperative lease checks need a separate whole-process watchdog.
"""

from http.client import HTTPSConnection
import json
from math import isfinite
import os
import re
import ssl
from urllib.parse import unquote_to_bytes, urlencode
from uuid import uuid4

_PAGES = 'vomebook.github.io'
_SPACE = 'voiceofml-search.hf.space'
_HUB = 'huggingface.co'
_CDN = 'us.aws.cdn.hf.co'
_PUBLIC = {
    _PAGES: frozenset('/search/data/' + name for name in (
        'pages_release_receipt.json', 'reader_v3_receipt.json', 'reader_assets.json.gz',
        'generation-manifest.json')),
    _SPACE: frozenset('/api/' + name for name in (
        'search-data-generation', 'reader-v3-status', 'reader-assets')),
}
_SPACE_API = {suffix: '/api/spaces/VoiceOfML/Search/' + suffix
              for suffix in ('revision/main', 'runtime', 'variables')}
_RESOURCE = '/api/reader-bucket-resource'
_RESOLVE = '/buckets/vomebook/reader-assets-v2/resolve/'
_WEB_ROOT = r'documents/web/(?:html|htm|mht|mhtml)/[0-9a-f]{64}/'
_DOCUMENT = re.compile(_WEB_ROOT + r'document\.html')
_BUCKET_PATH = re.compile(_WEB_ROOT + r'(?:document\.html|document-manifest\.json)'
                          r'|reader-index/gc/web-managed-live-evidence/v1/[0-9a-f]{32}\.json')
_BEARER = re.compile(r'[a-zA-Z0-9._~+/-]+=*')

_API_MAX = 2 * 1024**2
_REDIRECT_MAX = 16 * 1024
_HEADER_LINE_MAX = 16 * 1024 + 32
_HEADER_BYTES_MAX = 64 * 1024
_HEADER_COUNT_MAX = 100
# Twice the chunk count of a 64 MiB response in 4 KiB chunks.
_CHUNK_COUNT_MAX = 32 * 1024
_SOCKET_TIMEOUT = 15
_CA_FILE = '/etc/ssl/certs/ca-certificates.crt'
_STATUS = re.compile(rb'HTTP/1\.([01]) ([1-5][0-9]{2}) [\t -~\x80-\xff]*')
_FIELD = re.compile(rb"([!#$%&'*+.^_`|~0-9A-Za-z-]+):([\t -~\x80-\xff]*)")
_SINGLETON_FIELDS = frozenset((b'content-length', b'transfer-encoding', b'content-encoding',
                              b'content-range', b'content-type', b'trailer', b'location'))
_SURROGATE = re.compile(r'[\ud800-\udfff]')
_CDN_PREFIX = f'https://{_CDN}'.encode('ascii')
# Exclude bare commas (potentially joined Location fields).
_PCHAR = rb"(?:[A-Za-z0-9._~!$&'()*+;=:@-]|%[0-9a-fA-F]{2})"
_CDN_TARGET = re.compile(rb'/(?!/)(?:' + _PCHAR + rb'|/)*(?:\?(?:' + _PCHAR + rb'|[/?])+)?')


class WireError(ValueError):
    """Unconfirmed read, with a fixed diagnostic and no remote details."""


def _require(ok, reason):
    if not ok:
        raise WireError(reason)


def _transport(fn, *args, **kwargs):
    try:
        return fn(*args, **kwargs)
    except Exception:
        pass  # Socket/TLS/client errors can contain a URL or header value.
    raise WireError('HTTPS transport failed')


def _public_target(url):
    if type(url) is str:
        for host, paths in _PUBLIC.items():
            prefix = 'https://' + host
            if url.startswith(prefix) and (target := url[len(prefix):]) in paths:
                return host, target
        prefix = f'https://{_SPACE}{_RESOURCE}?path='
        if url.startswith(prefix):
            # Accept a literal key or urlencode's escaped slashes, no arbitrary query.
            path = url[len(prefix):].replace('%2F', '/').replace('%2f', '/')
            if _DOCUMENT.fullmatch(path):
                return _SPACE, _RESOURCE + '?' + urlencode({'path': path})
    raise WireError('unapproved public evidence URL')


def _cdn_target(location):
    _require(location is not None and len(location) <= _REDIRECT_MAX
             and location.startswith(_CDN_PREFIX), 'unapproved bucket redirect')
    target = location[len(_CDN_PREFIX):]
    _require(_CDN_TARGET.fullmatch(target), 'unapproved bucket redirect')
    decoded = unquote_to_bytes(target)
    path = unquote_to_bytes(target.partition(b'?')[0])
    _require(not re.search(rb'[\x00-\x1f\x7f\\]', decoded) and not path.startswith(b'//')
             and not {b'.', b'..'}.intersection(path.split(b'/')), 'ambiguous bucket redirect')
    return target.decode('ascii')  # Preserve the signed request-target verbatim.


def _json(raw):
    def unique(pairs):
        obj = dict(pairs)
        _require(len(obj) == len(pairs), 'duplicate Space JSON field')
        return obj

    def finite(token):
        value = float(token)
        _require(isfinite(value), 'nonfinite Space JSON number')
        return value

    def check_strings(value):
        if type(value) is str:
            _require(_SURROGATE.search(value) is None, 'invalid Space JSON Unicode')
        elif type(value) is list:
            for item in value:
                check_strings(item)
        elif type(value) is dict:
            for key, item in value.items():
                check_strings(key)
                check_strings(item)

    try:
        value = json.loads(raw.decode('utf-8'), object_pairs_hook=unique,
                           parse_float=finite, parse_constant=finite)
        _require(type(value) is dict, 'expected Space JSON object')
        check_strings(value)
    except WireError:
        raise
    except (ValueError, RecursionError):
        pass
    else:
        return value
    raise WireError('invalid Space JSON')


def _head(line, allow_redirect):
    match = _STATUS.fullmatch(line(_HEADER_LINE_MAX))
    _require(match, 'invalid HTTP status line')
    version, status = match.groups()
    _require(status == b'200' or (allow_redirect and status == b'302'), 'unexpected HTTP status')
    headers = {}
    remaining = _HEADER_BYTES_MAX
    count = 0
    while field := line(_HEADER_LINE_MAX):
        remaining -= len(field) + 2
        count += 1
        _require(remaining >= 0 and count <= _HEADER_COUNT_MAX, 'HTTP headers exceed bound')
        match = _FIELD.fullmatch(field)
        _require(match, 'invalid HTTP header field')
        name, value = match.groups()
        name = name.lower()
        # Validate and count every line, but keep only fields we interpret.
        if name in _SINGLETON_FIELDS:
            _require(name not in headers, 'duplicate HTTP header field')
            headers[name] = value.strip(b' \t')
    return version, status, headers


def _body(headers, version, maximum, read, line, *, allow_empty):
    content_type = headers.get(b'content-type', b'').partition(b';')[0].strip().lower()
    _require(headers.get(b'content-encoding', b'identity').lower() == b'identity'
             and b'content-range' not in headers and b'trailer' not in headers
             and content_type not in (b'multipart/byteranges', b'multipart/x-byteranges'),
             'expected full identity response without trailers')
    length = headers.get(b'content-length')
    transfer = headers.get(b'transfer-encoding')
    raw = bytearray()

    def exact(count):
        _require(count <= maximum - len(raw), 'HTTP body exceeds bound')
        while count:
            part = read(min(65536, count))
            _require(part, 'incomplete HTTP body')
            raw.extend(part)
            count -= len(part)

    if length is not None:
        _require(transfer is None and re.fullmatch(rb'[0-9]{1,20}', length), 'ambiguous HTTP body length')
        count = int(length)
        _require(count or allow_empty, 'empty HTTP body')
        exact(count)
    else:
        _require(version == b'1' and transfer is not None and transfer.lower() == b'chunked',
                 'unsupported HTTP body framing')
        remaining = _CHUNK_COUNT_MAX
        while True:
            size = line(18)
            _require(re.fullmatch(rb'[0-9a-fA-F]{1,16}', size), 'invalid HTTP chunk size')
            count = int(size, 16)
            if count == 0:
                _require(line(2) == b'', 'invalid HTTP chunk ending')
                break
            _require(remaining > 0, 'too many HTTP chunks')
            remaining -= 1
            exact(count)
            _require(line(2) == b'', 'invalid HTTP chunk ending')
        _require(raw or allow_empty, 'empty HTTP body')
    # Require EOF within the socket timeout; a timeout is not clean framing.
    # HTTPResponse.read() can hide extra bytes, so probe the raw stream.
    _require(read(1) == b'', 'extra bytes after HTTP body')
    return bytes(raw)


class Wire:
    """One direct TLS connection per GET; no proxies, cookies or HTTP retries."""

    def __init__(self, before):
        self._before = before
        # System CA bundle on the operator Linux host. Unlike the stdlib
        # default context factory, this never takes SSLKEYLOGFILE from env.
        self._tls = _transport(ssl.SSLContext, ssl.PROTOCOL_TLS_CLIENT)
        _transport(self._tls.load_verify_locations, cafile=_CA_FILE)

    def _checked(self, fn, *args, **kwargs):
        self._before()
        try:
            return _transport(fn, *args, **kwargs)
        finally:
            self._before()

    def _close(self, close, *, complete):
        checked = False
        try:
            self._before()
            checked = True
        finally:
            # Always release the resource, even if a lease check fails.
            try:
                _transport(close)
            except WireError:
                if complete and checked:
                    raise  # Otherwise preserve the failure already in flight.
            finally:
                self._before()

    def _get(self, host, target, maximum, *, allow_redirect=False):
        _require(host in (_PAGES, _SPACE, _HUB, _CDN) and target.startswith('/')
                 and not target.startswith('//'), 'unapproved HTTPS destination')
        headers = {'Accept-Encoding': 'identity', 'Cache-Control': 'no-cache', 'Pragma': 'no-cache',
                   'Connection': 'close', 'User-Agent': 'reader-web-managed-wire/1'}
        if host == _HUB and target in _SPACE_API.values():
            headers['Accept'] = 'application/json'
            token = os.environ.get('HF_TOKEN')
            if token is not None:
                _require(len(token) <= 4096 and _BEARER.fullmatch(token), 'invalid HF_TOKEN')
                headers['Authorization'] = 'Bearer ' + token
        conn = _transport(HTTPSConnection, host, timeout=_SOCKET_TIMEOUT, context=self._tls)
        conn.set_debuglevel(0)
        conn.auto_open = False
        request_complete = False
        try:
            self._checked(conn.connect)
            self._checked(conn.request, 'GET', target, headers=headers)
            # Inspect raw framing before http.client can normalize or discard it.
            stream = _transport(conn.sock.makefile, 'rb')
            body_complete = False
            try:
                def line(limit):
                    raw = self._checked(stream.readline, limit + 1)
                    _require(len(raw) <= limit and raw.endswith(b'\r\n'), 'invalid or incomplete HTTP line')
                    return raw[:-2]

                version, status, fields = _head(line, allow_redirect)
                redirect = _cdn_target(fields.get(b'location')) if status == b'302' else None
                cap = _REDIRECT_MAX if redirect is not None else maximum
                raw = _body(fields, version, cap, lambda n: self._checked(stream.read1, n), line,
                            allow_empty=redirect is not None)
                body_complete = True
            finally:
                self._close(stream.close, complete=body_complete)
            request_complete = True
        finally:
            self._close(conn.close, complete=request_complete)
        return raw, redirect

    def public(self, url: str, maximum: int) -> bytes:
        """Fetch an exact public evidence URL, adding a nonce after validation."""
        _require(type(maximum) is int and maximum > 0, 'invalid HTTP body bound')
        host, target = _public_target(url)
        query = '&' if '?' in target else '?'
        raw, _ = self._get(host, target + query + 'reader_check=' + uuid4().hex, maximum)
        return raw

    def space(self, suffix: str) -> dict:
        """Read exact HF Space metadata; HF_TOKEN is optional only here."""
        _require(type(suffix) is str and suffix in _SPACE_API, 'unapproved HF Space API suffix')
        raw, _ = self._get(_HUB, _SPACE_API[suffix], _API_MAX)
        self._before()
        try:
            return _json(raw)
        finally:
            self._before()

    def bucket(self, path: str, maximum: int) -> bytes:
        """Read a reviewed bucket key anonymously; follow at most one strict 302."""
        _require(type(maximum) is int and maximum > 0, 'invalid HTTP body bound')
        _require(type(path) is str and _BUCKET_PATH.fullmatch(path), 'unapproved bucket evidence path')
        raw, redirect = self._get(_HUB, _RESOLVE + path, maximum, allow_redirect=True)
        if redirect is not None:
            raw, _ = self._get(_CDN, redirect, maximum)
        return raw
