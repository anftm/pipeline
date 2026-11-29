"""Read-only Hub wire lookup for the reviewed 08b7c3e6 rollback snapshot only."""
from contextlib import contextmanager
import hashlib
from http.client import HTTPSConnection
import json
import os
from time import monotonic
from urllib.parse import urlsplit


BUCKET = 'vomebook/reader-assets-v2'
TARGET_SHA = '860312fd31f493245f2a66ab31f03057d1b96434f049564555426653abebe40c'
TARGET = f'reader-index/snapshots/{TARGET_SHA}/reader_assets.json.gz'
TARGET_SIZE = 2079035
CONTROL = 'reader-index/generations/08b7c3e6a6cfef98b4b345da2a21535c/reader_assets.json.gz'
CONTROL_SIZE = 2079024
CONTROL_SHA = '6b2c1bf4f7b14d018634102baac8814c5bb225bc7c3a41ec3da62514d5af3dbb'
CONTROL_XET = '4d1174d06de456f5afdf44615ce931ae100de702435fd3eeec8ea846a2f5bdd9'
HUB = 'huggingface.co'
CDN = 'us.aws.cdn.hf.co'
RESOLVE = f'/buckets/{BUCKET}/resolve/'
PATHS_INFO = f'/api/buckets/{BUCKET}/paths-info'


class HubReadError(ValueError):
    """Indeterminate read, never evidence of absence."""


def _require(ok, message):
    if not ok:
        raise HubReadError(message)


def _remaining(deadline):
    left = deadline - monotonic()
    _require(left > 0, 'Hub lookup timed out')
    return min(15, left)


@contextmanager
def _request(host, resource, token, deadline, query=None):
    # No session, cookies, environment proxy, automatic redirect or HTTP retry.
    headers = {'Accept-Encoding': 'identity', 'Cache-Control': 'no-cache'}
    if token is not None:
        _require(host == HUB, 'unexpected credential destination')
        headers['Authorization'] = 'Bearer ' + token
    body = None
    if query is not None:
        _require(host == HUB and resource == PATHS_INFO, 'unexpected metadata query')
        headers['Content-Type'] = 'application/json'
        body = json.dumps(query).encode('ascii')
    conn = HTTPSConnection(host, timeout=_remaining(deadline))
    conn.set_debuglevel(0)
    try:
        conn.request('GET' if body is None else 'POST', resource, body=body, headers=headers)
        with conn.getresponse() as response:
            yield response
    finally:
        conn.close()


def _body(response, limit, deadline):
    _require(response.status == 200 and response.getheader('Content-Range') is None
             and response.getheader('Content-Encoding', 'identity') == 'identity', 'not a full wire response')
    size = response.getheader('Content-Length')
    if size is not None:
        _require(size.isascii() and size.isdecimal() and int(size) <= limit
                 and response.getheader('Transfer-Encoding') is None, 'invalid wire length')
    raw = bytearray()
    while True:
        _remaining(deadline)
        chunk = response.read1(min(65536, limit + 1 - len(raw)))
        if not chunk:
            break
        raw.extend(chunk)
        _require(len(raw) <= limit, 'wire exceeds bound')
    _require(size is None or len(raw) == int(size), 'incomplete wire')
    return bytes(raw)


def _cdn_resource(response):
    locations = response.headers.get_all('Location', [])
    _require(len(locations) == 1 and len(locations[0]) <= 16384
             and all('!' <= c <= '~' and c != '\\' for c in locations[0]), 'invalid Hub redirect')
    url = urlsplit(locations[0])
    _require(url.scheme == 'https' and url.netloc == CDN and not url.fragment
             and url.path.startswith('/') and not url.path.startswith('//'), 'unapproved Hub redirect')
    return url.path + ('?' + url.query if url.query else '')


def _resolve(path, size, sha, token, deadline):
    with _request(HUB, RESOLVE + path, token, deadline) as response:
        if (path == TARGET and response.status == 404
                and response.getheader('X-Error-Code') == 'EntryNotFound'):
            return None  # candidate miss on the *first-party* resolver only
        if response.status == 302:
            resource = _cdn_resource(response)
        else:
            resource = None
            raw = _body(response, size, deadline)
    if resource is not None:
        with _request(CDN, resource, None, deadline) as response:
            raw = _body(response, size, deadline)
    _require(len(raw) == size and hashlib.sha256(raw).hexdigest() == sha, 'object differs from pin')
    return raw


def _unique_object(pairs):
    obj = dict(pairs)
    _require(len(obj) == len(pairs), 'ambiguous metadata fields')
    return obj


def _confirm_missing(token, deadline):
    _resolve(CONTROL, CONTROL_SIZE, CONTROL_SHA, token, deadline)
    # HfApi.get_bucket_paths_info: a read-only exact-path POST; nonexistent
    # file paths are omitted. Query both in ONE response, not a prefix listing.
    with _request(HUB, PATHS_INFO, token, deadline, {'paths': [TARGET, CONTROL]}) as response:
        _require(response.getheader('Content-Type', '').split(';')[0] == 'application/json'
                 and response.getheader('Link') is None, 'unexpected metadata envelope')
        rows = json.loads(_body(response, 16384, deadline), object_pairs_hook=_unique_object)
    _require(isinstance(rows, list) and len(rows) == 1 and isinstance(rows[0], dict),
             'exact metadata did not isolate control')
    row = rows[0]
    _require(row.get('type') == 'file' and row.get('path') == CONTROL
             and type(row.get('size')) is int and row['size'] == CONTROL_SIZE
             and row.get('xetHash') == CONTROL_XET, 'exact metadata control differs')


class HubSnapshot:
    def read_bytes(self, bucket, path):
        _require((bucket, path) == (BUCKET, TARGET), 'unexpected Hub lookup')
        token = os.environ.get('HF_TOKEN', '')
        _require(token and token.isascii() and token.isprintable() and ' ' not in token, 'HF_TOKEN required')
        deadline = monotonic() + 60
        try:
            raw = _resolve(TARGET, TARGET_SIZE, TARGET_SHA, token, deadline)
            if raw is not None:
                return raw
            _confirm_missing(token, deadline)
        except HubReadError:
            raise
        except Exception:
            # Transport/decoder exceptions may include a signed request URL.
            # In particular, never propagate a local OS FileNotFoundError.
            raise HubReadError('Hub transport or protocol failure') from None
        raise FileNotFoundError(TARGET)
