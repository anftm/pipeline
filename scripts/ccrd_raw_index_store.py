"""Index-side transport for one approved CCRD raw successor staging plan.

No mutable-root writes. The successor stage verifies approvals, guards each
create and checks each response through fresh whole-body reads. Member and
preserved-object readbacks use its pin-bound raw stage store. Yearly archive
copies at new generation keys are a separate operation, never authorized by
CW/metadata/manifest creation. Sources are exact read-only parent members.
"""
from __future__ import annotations

import json
from pathlib import Path
from urllib.parse import quote

if __package__:
    from . import ccrd_lifecycle as lifecycle
    from . import ccrd_raw_stage_store as transport
    from . import ccrd_stage_manifest as manifests
    from . import ccrd_stage_objects as objects
    from .ccrd_newspaper_transport import METADATA_FILES
    from .reader_bucket_store import S3BucketStore
else:
    import ccrd_lifecycle as lifecycle
    import ccrd_raw_stage_store as transport
    import ccrd_stage_manifest as manifests
    import ccrd_stage_objects as objects
    from ccrd_newspaper_transport import METADATA_FILES
    from reader_bucket_store import S3BucketStore


def archive_copy_sha256(plan):
    """Identity of the canonical list of exact archive entries, in plan order.

    For review/verification only: computing this digest is not approval.
    """
    return lifecycle.digest(lifecycle.canonical([entry for entry in plan['objects'] if entry['kind'] == 'archive']))


class S3Store:
    """Bind a local plan, not a generation prefix or an observed inventory.

    The caller supplies an approval-checked plan and a dedicated, sequential
    single-attempt backend (or lets preflight configure one). The guard may
    read through that backend. Create methods report transport acknowledgement
    only; the stage must read back the exact member even on success. The
    per-key attempt set cannot replace the stage's pending-outcome gate. An
    unconfirmed acknowledgement makes this instance read-only. Archive PUTs
    also require the independently supplied exact copy-list digest at the
    separate create_archive_copy_once entry point.
    This is not a durable claim, writer/GC fence, permission check or proof
    that a provider enforces conditional PUTs.
    """

    def __init__(self, *, plan: dict, store=None):
        manifest = objects._validate(plan)
        self.generation = plan['generation']
        prefix = f'generations/{self.generation}/'
        self._manifest_key = prefix + 'manifest.json'
        self._manifest = lifecycle.canonical(manifest)
        self._manifest_sha = plan['manifest_sha256']
        lifecycle.references(manifest, self._manifest_key)
        if not 0 < len(self._manifest) <= manifests.MAX_MANIFEST:
            raise ValueError('invalid CCRD index manifest size')
        self._parent_sha = lifecycle.sha(plan['identity'].get('parent_pointer_sha256'))
        parent = plan['identity'].get('parent_generation')
        if not isinstance(parent, str) or not objects.GEN.fullmatch(parent) or parent == self.generation:
            raise ValueError('invalid CCRD index staging parent generation')

        cw = prefix + 'CW.sqlite3'
        writable = {prefix + name: 'metadata' for name in METADATA_FILES}
        if (manifest['databases']['CW']['path'] != cw
                or {ref['path'] for ref in manifest['metadata']} != writable.keys()):
            raise ValueError('invalid CCRD index staging targets')
        writable[cw] = 'CW database'
        self._parent_generation = parent
        archives = {ref['path'] for ref in manifest['archives']}
        # lifecycle.references above validates the exact RMRB/PLA yearly
        # filenames, bounds on years and document coverage. Copies preserve
        # every field and relative path, changing only the generation.
        parent_archives = [{**ref, 'path': f'generations/{parent}/' + ref['path'][len(prefix):]}
                           for ref in manifest['archives']]
        self._parent_archives = lifecycle.canonical(parent_archives)
        if lifecycle.canonical(plan['identity'].get('archives')) != self._parent_archives:
            raise ValueError('CCRD archive copies differ from the exact parent archive inventory')
        sources = {ref['path']: old['path'] for ref, old in zip(manifest['archives'], parent_archives)}
        self._members, self._archive_copies = {}, {}
        for entry in plan['objects']:
            key, kind = entry['target'], entry['kind']
            if key in archives:
                if kind != 'archive' or entry['source'] != 'parent' or entry['source_path'] != sources[key]:
                    raise ValueError('invalid CCRD archive-copy source or target')
                self._archive_copies[key] = (sources[key], entry['bytes'], entry['sha256'])
            else:
                if writable.get(key) != kind:
                    raise ValueError('invalid CCRD index staging member kind or key')
                self._members[key] = (entry['bytes'], entry['sha256'])
        if self._members.keys() != writable.keys() or self._archive_copies.keys() != archives:
            raise ValueError('CCRD index staging members differ from the plan')
        self._archive_copy_sha256 = archive_copy_sha256(plan)
        self._archive_sources = set(sources.values())
        self._store, self._client = store, None
        self._attempted = set()
        self._failed_key = None

    def preflight(self):
        """Check local SDK support, not live permissions or provider behavior."""
        if self._client is not None:
            return
        store = self._store
        if store is None:
            from botocore.config import Config
            store = S3BucketStore()
            store._config = store._config.merge(Config(retries={'mode': 'standard', 'total_max_attempts': 1},
                                                       request_checksum_calculation='when_required',
                                                       response_checksum_validation='when_required'))
        namespace, name = store._location(lifecycle.BUCKET)
        if (namespace, name) != ('vomebook', 'ccrd-index'):
            raise ValueError('unexpected CCRD bucket mapping')
        client = store._client(namespace)
        if (client.meta.config.retries or {}).get('total_max_attempts') != 1:
            raise RuntimeError('CCRD index staging requires a single-attempt S3 client')
        shape = client.meta.service_model.operation_model('PutObject').input_shape
        if shape is None or 'IfNoneMatch' not in shape.members:
            raise RuntimeError('CCRD index staging requires conditional PutObject support')
        self._client = client

    def _request(self, key, *, write=False, archive_copy=False, **kwargs):
        if write:
            allowed = self._archive_copies.keys() if archive_copy else self._members.keys() | {self._manifest_key}
        else:
            allowed = {'current.json', self._manifest_key} | self._archive_sources
        if key not in allowed:
            raise ValueError('CCRD index request is outside the bound plan')
        self.preflight()
        client = self._client
        # The raw transport's request scope is tied to a raw pin and its
        # artifacts. Use the same signed-request restriction for index keys.
        events, event = client.meta.events, 'before-send.s3'
        url = f'https://s3.hf.co/{lifecycle.BUCKET}/{quote(key, safe="/")}'
        sent = False

        def once(request, **_):
            nonlocal sent
            if (sent or request.url != url or request.method != ('PUT' if write else 'GET')
                    or write and request.headers.get('If-None-Match') not in ('*', b'*')):
                raise RuntimeError('unexpected or repeated CCRD index S3 request')
            sent = True

        events.register_first(event, once)
        try:
            call = client.put_object if write else client.get_object
            try:
                response = call(Bucket='ccrd-index', Key=key, **kwargs)
            except Exception as error:
                if not write and sent:
                    code, status = transport._error_details(error)
                    if status == 404 and code in ('404', 'NoSuchKey', 'NotFound'):
                        return None  # Only the observed exact GET, never a bucket/preflight failure.
                raise
        finally:
            events.unregister(event, once)
        if not sent or not isinstance(response, dict):
            raise RuntimeError('CCRD index S3 response was not confirmed')
        return response

    def _read(self, key, limit, *, exact=False, consume=b''.join):
        response = self._request(key)
        if response is None:
            return None
        body, length = response.get('Body'), response.get('ContentLength')
        if body is None:
            raise transport.IntegrityError('CCRD index response lacks its body')
        try:
            if type(length) is not int or not 0 < length <= limit or exact and length != limit:
                raise transport.IntegrityError('CCRD index response length is outside its bound')
            return consume(transport._chunks(body, length))
        finally:
            body.close()

    def parent_pointer(self) -> bytes:
        raw = self._read('current.json', manifests.MAX_MANIFEST)
        if raw is None or lifecycle.digest(raw) != self._parent_sha:
            raise transport.IntegrityError('CCRD live parent pointer missing or differs from plan')
        return raw

    def read_manifest(self) -> bytes | None:
        raw = self._read(self._manifest_key, len(self._manifest))
        if raw is not None and raw != self._manifest:
            raise transport.IntegrityError('CCRD candidate manifest differs from exact plan bytes')
        return raw

    def _put_once(self, key, source, size, sha, content_type, before_create, *, archive_copy=False):
        if self._failed_key is not None:
            raise transport.WriteOutcomeUnknown(self._failed_key)
        if key in self._attempted:
            raise transport.WriteOutcomeUnknown(key)
        if not callable(before_create):
            raise ValueError('CCRD index creation requires a fresh guard')
        # Reuse the raw transport's private snapshot: hashing then reopening a
        # mutable SQLite/path would not seal the body. No new spool logic.
        with transport._verified_body(source, size, sha) as body:
            self.preflight()
            # No further local payload work before the SDK call. The guard's
            # own reads must finish before installing our signed-send hook.
            self._attempted.add(key)
            try:
                if before_create() is False:
                    raise RuntimeError('CCRD index staging preconditions refused the write')
            except BaseException:
                self._attempted.remove(key)  # No PUT was issued.
                raise
            self._failed_key = key
            try:
                result = self._request(key, write=True, archive_copy=archive_copy, Body=body, ContentLength=size,
                                       ContentType=content_type, IfNoneMatch='*')
                if not transport._acknowledged(result):
                    raise RuntimeError('ambiguous CCRD index PUT response')
            except Exception:
                # Only the raw stage wrapper may read this key once. No
                # exact readback can turn this failed attempt into admission
                # for another PUT in the same invocation.
                raise transport.WriteOutcomeUnknown(key) from None
            self._failed_key = None

    @staticmethod
    def _member_body(path, expected, size, sha):
        if (type(expected) is not dict or type(expected.get('bytes')) is not int
                or type(expected.get('sha256')) is not str or expected != {'bytes': size, 'sha256': sha}
                or not isinstance(path, Path)):
            raise ValueError('CCRD index member identity differs from plan')

    def create_member_once(self, key: str, path: Path, expected: dict, *, before_create):
        if type(key) is not str or key not in self._members:
            raise ValueError('CCRD index member is not an approved CW/metadata target')
        size, sha = self._members[key]
        self._member_body(path, expected, size, sha)
        self._put_once(key, path, size, sha, 'application/octet-stream', before_create)

    def create_archive_copy_once(self, key: str, path: Path, expected: dict, *,
                                 approved_archive_copy_sha256, before_create):
        """Upload only a sealed local copy of the exact read-only parent archive."""
        if (type(approved_archive_copy_sha256) is not str
                or approved_archive_copy_sha256 != self._archive_copy_sha256):
            raise ValueError('CCRD archive-copy approval differs from exact plan entries')
        if type(key) is not str or key not in self._archive_copies:
            raise ValueError('CCRD key is not an approved yearly archive-copy target')
        source, size, sha = self._archive_copies[key]
        self._member_body(path, expected, size, sha)
        if not callable(before_create):
            raise ValueError('CCRD archive-copy creation requires a fresh guard')

        def guard():
            parent = json.loads(self.parent_pointer())
            lifecycle.references(parent, 'current.json')
            if (parent['generation'] != self._parent_generation
                    or lifecycle.canonical(parent.get('archives')) != self._parent_archives):
                raise transport.IntegrityError('CCRD archive-copy source inventory differs from the live parent')
            if self._read(source, size, exact=True, consume=transport._hash) != sha:
                raise transport.IntegrityError('CCRD archive-copy source missing or differs: ' + source)
            return before_create()  # Fresh approval, parent, pin and writer/GC gate before PUT.

        self._put_once(key, path, size, sha, 'application/octet-stream', guard, archive_copy=True)

    def create_manifest_once(self, raw: bytes, *, before_create):
        if type(raw) is not bytes or raw != self._manifest:
            raise ValueError('CCRD index manifest bytes differ from plan')
        self._put_once(self._manifest_key, raw, len(raw), self._manifest_sha, 'application/json', before_create)
