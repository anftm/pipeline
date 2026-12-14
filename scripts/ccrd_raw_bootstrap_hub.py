"""Authenticated, bounded Space observations for the first raw cutover.

This adapter does not prove absence of other writers, mount access, or write
permission. Use an authorized actor and an independent exact Git witness.
No redirect, download credential cache, user URL or implicit network retry.
"""
from __future__ import annotations

from contextlib import closing
import hashlib
import http.client
import re
from urllib.parse import quote, urlencode

try:
    from .ccrd_index_contract import HUB, SPACE, RAW_ACTIVATION, decode_legacy_json
except ImportError:
    from ccrd_index_contract import HUB, SPACE, RAW_ACTIVATION, decode_legacy_json

_HOST = 'huggingface.co'
_API = f'/api/spaces/{SPACE}'
_INDEX = 'data/index-release.json'
_OCR = 'data/ocr-release.json'
_OCR_ENV = {'CCRD_OCR_RELEASE_PATH', 'CCRD_OCR_RELEASE_SHA256'}
_PINS = {_INDEX, RAW_ACTIVATION, _OCR}
_SHA = re.compile(r'[0-9a-f]{40}\Z')
_MAX_PIN = 16 * 1024
_MAX_API = 256 * 1024


def _sha(value):
    if type(value) is not str or not _SHA.fullmatch(value):
        raise ValueError('invalid exact CCRD Space revision or Git object')
    return value


class HubRead:
    def __init__(self, *, token: str, expected_actor: str, git):
        if (HUB != f'https://{_HOST}' or type(token) is not str
                or not re.fullmatch(r'[A-Za-z0-9_\-]{1,512}', token)
                or type(expected_actor) is not str or not re.fullmatch(r'[A-Za-z0-9_\-]{1,128}', expected_actor)):
            raise ValueError('authorized CCRD Hub identity is required')
        self._token = token
        self._actor = expected_actor
        self._git = git

    def _get(self, path, *, limit=_MAX_API, form=None, revision=None):
        # All routes are constructed here from fixed paths and bounded atoms.
        headers = {'Authorization': 'Bearer ' + self._token, 'Cache-Control': 'no-cache',
                   'Accept-Encoding': 'identity', 'Accept': 'application/json'}
        if form is not None:
            headers['Content-Type'] = 'application/x-www-form-urlencoded'
            form = urlencode(form, doseq=True).encode('ascii')
        try:
            with closing(http.client.HTTPSConnection(_HOST, timeout=20)) as client:
                client.request('GET' if form is None else 'POST', path, body=form, headers=headers)
                with client.getresponse() as response:
                    if (response.status != 200 or response.getheader('Location') is not None
                            or response.getheader('Content-Range') is not None
                            or response.getheader('Link') is not None
                            or response.getheader('Content-Encoding', 'identity') != 'identity'
                            or revision is not None and response.getheader('X-Repo-Commit') != revision):
                        raise ValueError('unexpected response')
                    raw = response.read(limit + 1)
                    length = response.getheader('Content-Length')
                    if (not 0 < len(raw) <= limit
                            or length is not None and (not re.fullmatch(r'[0-9]{1,8}', length) or int(length) != len(raw))):
                        raise ValueError('unbounded or truncated response')
                    return raw
        except (OSError, http.client.HTTPException, ValueError):
            # Do not attach the original HTTP request, credentials or response.
            raise ValueError('CCRD authenticated Hub read not confirmed') from None

    def _json(self, path, **kwargs):
        raw = self._get(path, **kwargs)
        try:
            return decode_legacy_json(raw)
        except (ValueError, RecursionError):
            raise ValueError('invalid CCRD Hub JSON observation') from None

    def _auth(self):
        account = self._json('/api/whoami-v2')
        if type(account) is not dict or account.get('name') != self._actor:
            raise ValueError('CCRD Space reader has the wrong authenticated identity')

    def _revision(self, ref):
        info = self._json(f'{_API}/revision/{ref}?expand=sha')
        if type(info) is not dict or info.get('id') != SPACE:
            raise ValueError('unexpected Hub Space identity')
        revision = _sha(info.get('sha'))
        if ref != 'main' and revision != ref:
            raise ValueError('Hub did not resolve the exact CCRD revision')
        return revision

    def head(self):
        self._auth()  # A successful read of a public Space is not authentication.
        return self._revision('main')

    def runtime(self):
        value = self._json(_API + '/runtime')
        stage = value.get('stage') if type(value) is dict else None
        if type(stage) is not str or not re.fullmatch(r'[A-Z_]{1,48}', stage) or value.get('devMode') is not False:
            raise ValueError('unexpected CCRD runtime state or development mode')
        revision = value.get('sha')
        return stage, None if revision is None else _sha(revision)

    def _paths(self, revision):
        revision = self._revision(_sha(revision))
        entries = self._json(f'{_API}/paths-info/{revision}', form={'paths': sorted(_PINS), 'expand': 'false'})
        if type(entries) is not list or not 1 <= len(entries) <= len(_PINS):
            raise ValueError('CCRD pinned path observation lacks its index witness')
        result = {}
        for entry in entries:
            path = entry.get('path') if type(entry) is dict else None
            if type(path) is not str or path not in _PINS or path in result:
                raise ValueError('unexpected CCRD pinned path observation')
            if (entry.get('type') != 'file' or 'lfs' in entry or type(entry.get('size')) is not int
                    or not 0 < entry['size'] <= _MAX_PIN):
                raise ValueError('CCRD expected a bounded ordinary pin')
            result[path] = (entry['size'], _sha(entry.get('oid')))
        if _INDEX not in result:
            raise ValueError('CCRD pinned path observation lacks its index witness')
        return result

    def raw_absent(self, revision):
        return RAW_ACTIVATION not in self._paths(revision)

    def ocr_disabled(self, revision):
        if _OCR in self._paths(revision):
            return False
        # Secret values are write-only. Refuse even an empty variable key:
        # configured selectors are outside the scope of this cutover.
        for suffix in ('variables', 'secrets'):
            config = self._json(f'{_API}/{suffix}')
            if type(config) is not dict:
                raise ValueError('CCRD OCR configuration could not be authenticated')
            if _OCR_ENV.intersection(config):
                return False
        return True

    def read_exact(self, revision, path, limit):
        if type(path) is not str or path not in _PINS or type(limit) is not int or not 0 < limit <= _MAX_PIN:
            raise ValueError('CCRD read is outside its exact pin scope')
        observed = self._paths(revision).get(path)
        if observed is None or observed[0] > limit:
            raise ValueError('CCRD exact pin is absent or exceeds its approved size')
        size, oid = observed
        # The normal /resolve route returns a redirect for ordinary Git blobs.
        # Use only its known same-origin immutable cache route, never Location.
        raw = self._get(f'/api/resolve-cache/spaces/{SPACE}/{revision}/{quote(path, safe="")}',
                        limit=size, revision=revision)
        if len(raw) != size or hashlib.sha1(f'blob {size}\0'.encode() + raw).hexdigest() != oid:
            raise ValueError('CCRD exact pin differs from its Git blob identity')
        return raw

    def tree_identity(self, revision):
        # Only a positively resolved immutable commit can be matched to the
        # already verified local object. No branch alias or server file counts.
        revision = self._revision(_sha(revision))
        return self._git.tree_identity(revision)

    def changed_paths(self, revision):
        revision = self._revision(_sha(revision))
        return self._git.changed_paths(revision)
