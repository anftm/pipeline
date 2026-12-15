"""Repeat real read-only source, two-site Reader and index checks before staging.

This adapter wraps the existing exact plan inspector. It never accepts caller
booleans as evidence, does not write, and cannot isolate external writers.
The protected staging coordinator has no production CLI/workflow wiring.
"""
from __future__ import annotations

import hashlib

try:
    from . import reader_epub_plan as planning, reader_epub_shadow as shadow, search_snapshot
    from . import reader_format_backlog as backlog
except ImportError:
    import reader_epub_plan as planning
    import reader_epub_shadow as shadow
    import search_snapshot
    import reader_format_backlog as backlog


def revalidate_staging_plan(plan, *, hub, api, fs, client):
    """Re-read the exact stored selection; an artifact is never fresh proof."""
    shadow._verify_plan(plan)
    if plan.get('selection_mode') == 'explicit-source-keys-v1':
        inspect = planning.inspect_explicit
        selection = {'source_keys':tuple(row['key'] for row in plan['sources'])}
    else:
        inspect = planning.inspect_one if plan['max_attempts'] == 1 else planning.inspect
        selection = {'offset':plan['selection_offset']} if 'selection_offset' in plan else {}
    current=inspect(hub=hub,api=api,fs=fs,client=client,shard=plan['shard'],operation=plan['operation'],**selection)
    if current!=plan:raise ValueError('EPUB source, consumers or checkpoint changed before staging')
    return None


EPUB_INDEX_ROOT = 'chapters/ebook/epub'


def _check_dataset_heads(api, revisions, message):
    for repo, expected in sorted(revisions.items()):
        info = backlog.retry_read(lambda: api.repo_info(repo, repo_type='dataset', timeout=30))
        if getattr(info, 'sha', None) != expected:
            raise ValueError(message)


def _check_member_intent(plan, preview):
    try:
        from . import reader_epub_stage_journal as journal
    except ImportError:
        import reader_epub_stage_journal as journal
    journal._intent(search_snapshot.canonical({
        'version': 1, 'kind': 'reader-epub-staging-intent',
        'operation': plan['operation'], 'created_at': '2000-01-01T00:00:00Z',
        'plan': plan, 'preview': preview,
    }))


class LiveStagingRevalidator:
    """Recompute the complete EPUB admission gate before each member write.

    Reuses one Search/Reader capture, but *does not* reduce the old planner's
    all-source identity, failure, or all-eight-shard checks to selected sources.
    An earlier targeted-only experiment was unsafe for unrelated pending work.
    Like the original read-only checks, this does not fence external writers,
    delayed requests, cross-object races or ABA.
    """
    def __init__(self, *, hub, api, fs, client):
        self.hub, self.api, self.fs, self.client = hub, api, fs, client

    def _capture_reader(self):
        reader_pointer, catalog = backlog.publication.current(self.hub)
        if reader_pointer is None or not catalog.get('base_sidecar'):
            raise ValueError('Reader pinned projection unavailable before EPUB member staging')
        base = backlog.publication.pinned_base(self.hub, catalog, {})
        routes = backlog.publication.project_sidecar(base, catalog)['f']
        backlog._check_reader_consumers(self.hub, self.client, reader_pointer,
                                        'Reader consumer changed before EPUB member staging')
        return reader_pointer, routes

    def _verify_member_plan(self, plan, corpus, revisions, records, routes, canonical, shards,
                            search_generation, reader_pointer):
        # Classify every EPUB source to catch unrelated failures, pending
        # checkpoints, and unknown or mismatched identities.
        checked = backlog.classify_epub(records, routes, canonical,
                                         [(number, index) for number, index in shards.items() if index], self.api)
        formats = backlog.summarize(records, routes, checked, threshold=100, checked_extensions={'epub'})
        summary = {'version': 1, 'kind': 'reader-format-backlog', 'search_generation': search_generation,
                   'reader_generation': reader_pointer['generation'], 'threshold': 100, 'formats': formats,
                   'remote_writes': 0, 'publication_ready': False, 'external_writers_verified': False}
        details = backlog._epub_backlog_details(checked, search_generation, reader_pointer['generation'])
        details = planning.bind_unmapped_sources(details, records, self.api)
        fresh = planning.create(summary, details, corpus, revisions, canonical, shards, shard=plan['shard'],
                                operation=plan['operation'], source_keys=tuple(item['key'] for item in plan['sources']))
        if fresh != plan:
            raise ValueError('EPUB source, consumers or checkpoint changed before member staging')

    def _check_member_roots(self, raw_pointer, manifest_raw, search_generation, reader_pointer, canonical, shards):
        if (self.hub.read_bytes(backlog.SEARCH_BUCKET, backlog.CURRENT) != raw_pointer
                or self.hub.read_bytes(backlog.SEARCH_BUCKET, f'generations/{search_generation}/manifest.json') != manifest_raw
                or backlog.publication.current(self.hub)[0] != reader_pointer
                or backlog.matrix.read_json(self.fs, backlog.READER_BUCKET, EPUB_INDEX_ROOT + '/index.json') != canonical):
            raise ValueError('search or Reader roots changed during EPUB member check')
        for number, before in shards.items():
            if backlog.matrix.read_json(self.fs, backlog.READER_BUCKET, f'{EPUB_INDEX_ROOT}/index-{number:02d}.json') != before:
                raise ValueError('EPUB shard changed during member check')

    def __call__(self, plan, preview):
        LivePlanRevalidator._check_preview(plan, preview)
        if plan.get('selection_mode') != 'explicit-source-keys-v1':
            raise ValueError('EPUB member revalidation requires explicit source identity')
        _check_member_intent(plan, preview)
        raw_pointer, manifest_raw, corpus, revisions, _ = backlog.capture_search(self.hub)
        search_generation = backlog.search_publication_pointer.decode_pointer(raw_pointer)['desired']
        records = backlog.source_records(corpus, revisions)
        _check_dataset_heads(self.api, revisions, 'dataset head changed before EPUB member staging')
        reader_pointer, routes = self._capture_reader()
        canonical = backlog.matrix.read_json(self.fs, backlog.READER_BUCKET, EPUB_INDEX_ROOT + '/index.json')
        shards = {number: backlog.matrix.read_json(self.fs, backlog.READER_BUCKET, f'{EPUB_INDEX_ROOT}/index-{number:02d}.json')
                  for number in range(8)}
        self._verify_member_plan(plan, corpus, revisions, records, routes, canonical, shards,
                                 search_generation, reader_pointer)
        self._check_member_roots(raw_pointer, manifest_raw, search_generation, reader_pointer, canonical, shards)
        _check_dataset_heads(self.api, revisions, 'dataset head changed during EPUB member staging')
        backlog._check_reader_consumers(self.hub, self.client, reader_pointer,
                                        'Reader consumer changed during EPUB member staging')
        if (backlog.publication.current(self.hub)[0] != reader_pointer
                or self.hub.read_bytes(backlog.SEARCH_BUCKET, backlog.CURRENT) != raw_pointer):
            raise ValueError('search or Reader pointer changed at final member acceptance')
        return None


def _check_preview_identity(plan, preview):
    if (not isinstance(preview, dict) or preview.get('kind') != 'reader-epub-immutable-staging-preview'
            or preview.get('operation') != plan['operation'] or preview.get('plan_sha256') != plan['plan_sha256']
            or preview.get('search_generation') != plan['search_generation']
            or preview.get('reader_generation') != plan['reader_generation']
            or preview.get('remote_writes') != 0 or preview.get('index_written') is not False
            or preview.get('publication_ready') is not False
            or preview.get('external_writers_verified') is not False):
        raise ValueError('EPUB preview is not the exact unpromoted plan')


def _check_written_indexes(plan, canonical, shard, candidate, canonical_candidate):
    if (shard != candidate or candidate.get('checkpoint_operation') != plan['operation']
            or (canonical_candidate is None
                and hashlib.sha256(search_snapshot.canonical(canonical)).hexdigest() != plan['canonical_index_sha256'])
            or (canonical_candidate is not None
                and (canonical != canonical_candidate or canonical.get('checkpoint_operation') != plan['operation']))):
        raise ValueError('EPUB canonical or candidate shard differs after write')


def _check_route_after_canonical(source, row, previous, routes):
    if previous != row:
        raise ValueError('EPUB canonical selected row differs from observed shard')
    if source['previous_manifest'] is not None:
        old_route = {'bucket': backlog.READER_BUCKET, 'manifest': source['previous_manifest']}
        if not backlog._matches_route(old_route, routes.get(source['key'])):
            raise ValueError('EPUB old Reader route changed after canonical write')
    elif source['key'] in routes:
        raise ValueError('new EPUB acquired a Reader route during staging')


def _check_route_after_shard(source, previous, routes):
    if (previous is None) != (source['previous_manifest'] is None):
        raise ValueError('EPUB canonical source changed after shard write')
    if previous is not None:
        if (previous.get('manifest') != source['previous_manifest']
                or previous.get('source_revision') != source['previous_revision']
                or previous.get('source_sha256') != source['previous_source_sha256']
                or not backlog._matches_route(previous, routes.get(source['key']))):
            raise ValueError('EPUB old route or source changed after shard write')
    elif source['key'] in routes:
        raise ValueError('new EPUB acquired a Reader route during staging')


def _candidate_source_requests(sources, old, changed, actions, routes, *, canonical_written):
    requests = set()
    for source in sources:
        row = changed.get(source['key'])
        action = actions.get(source['key'])
        previous = old.get(source['key'])
        if (not action or not row or row.get('manifest') != action['root'] + '/chapter-manifest.json'
                or row.get('source_sha256') != action['source_sha256']
                or row.get('source_revision') != source['source_revision']):
            raise ValueError('EPUB candidate row differs from staged content')
        if canonical_written:
            _check_route_after_canonical(source, row, previous, routes)
        else:
            _check_route_after_shard(source, previous, routes)
        requests.add((source['repo'], source['source_revision'], source['path']))
        if source.get('proof') == 'exact-revision-git-blobs':
            requests.add((source['repo'], source['previous_revision'], source['path']))
    return requests


def _verify_git_source(source, metadata, lfs, blob):
    previous = metadata.get((source['repo'], source['previous_revision'], source['path']))
    if (lfs is not None or backlog._lfs_identity(previous) is not None
            or blob != source['current_git_blob'] or backlog._blob_identity(previous) != source['previous_git_blob']):
        raise ValueError('EPUB old or current Git blob changed')


def _verify_unmapped_source(source, action, lfs):
    if (source.get('proof') != 'unmapped-lfs-sha256' or lfs is None
            or lfs != source.get('current_source_sha256') or lfs != action['source_sha256']):
        raise ValueError('unmapped EPUB source lacks verifiable LFS content')


def _verify_source_metadata(source, action, metadata):
    current = metadata.get((source['repo'], source['source_revision'], source['path']))
    if current is None:
        raise ValueError('EPUB current source metadata is unavailable')
    lfs = backlog._lfs_identity(current)
    blob = backlog._blob_identity(current)
    if source.get('reason') == 'content_changed' and source.get('proof') == 'current-lfs-sha256':
        if lfs != source['current_source_sha256'] or lfs != action['source_sha256']:
            raise ValueError('EPUB current LFS content changed')
    elif source.get('reason') == 'content_changed' and source.get('proof') == 'exact-revision-git-blobs':
        _verify_git_source(source, metadata, lfs, blob)
    elif source.get('reason') == 'not_mapped':
        _verify_unmapped_source(source, action, lfs)
    else:
        raise ValueError('EPUB source proof is invalid')


class LivePlanRevalidator:
    def __init__(self, *, hub, api, fs, client):
        self.hub, self.api, self.fs, self.client = hub, api, fs, client

    @staticmethod
    def _check_preview(plan, preview):
        shadow._verify_plan(plan)
        _check_preview_identity(plan, preview)
        digest = hashlib.sha256(search_snapshot.canonical({k: v for k, v in preview.items() if k != 'staging_sha256'})).hexdigest()
        if preview.get('staging_sha256') != digest:
            raise ValueError('EPUB preview digest differs')

    def __call__(self, plan, preview):
        self._check_preview(plan, preview)
        return revalidate_staging_plan(plan,hub=self.hub,api=self.api,fs=self.fs,client=self.client)

    def after_write(self, plan, preview, candidate):
        """Read pinned sources and both consumers after the shard CAS."""
        return self._after_index_write(plan,preview,candidate,canonical_candidate=None)

    def after_canonical(self, plan, preview, canonical_candidate, shard_candidate):
        """Check the actual canonical candidate while both sites retain old routes."""
        return self._after_index_write(plan,preview,shard_candidate,canonical_candidate=canonical_candidate)

    def _verify_index_sources(self, plan, preview, canonical, candidate, routes, *, canonical_written):
        old = {row['key']: row for row in canonical.get('files', [])}
        changed = {row['key']: row for row in candidate.get('files', [])}
        actions = {row['key']: row for row in preview['actions']}
        requests = _candidate_source_requests(plan['sources'], old, changed, actions, routes,
                                              canonical_written=canonical_written)
        metadata = backlog._metadata(self.api, requests)
        for source in plan['sources']:
            _verify_source_metadata(source, actions[source['key']], metadata)

    def _after_index_write(self, plan, preview, candidate, *, canonical_candidate):
        self._check_preview(plan, preview)
        raw_pointer, manifest_raw, _corpus, revisions, _ = backlog.capture_search(self.hub)
        pointer = backlog.search_publication_pointer.decode_pointer(raw_pointer)
        if (pointer['desired'] != plan['search_generation']
                or hashlib.sha256(search_snapshot.canonical(revisions)).hexdigest() != plan['source_revisions_sha256']):
            raise ValueError('search sources changed during EPUB index observation')
        reader_pointer, catalog = backlog.publication.current(self.hub)
        if reader_pointer is None or reader_pointer['generation'] != plan['reader_generation'] or not catalog.get('base_sidecar'):
            raise ValueError('Reader generation changed during EPUB index observation')
        base = backlog.publication.pinned_base(self.hub, catalog, {})
        routes = backlog.publication.project_sidecar(base, catalog)['f']
        canonical_path = EPUB_INDEX_ROOT + '/index.json'
        shard_path = f"{EPUB_INDEX_ROOT}/index-{plan['shard']:02d}.json"
        canonical = backlog.matrix.read_json(self.fs, backlog.READER_BUCKET, canonical_path)
        shard = backlog.matrix.read_json(self.fs, backlog.READER_BUCKET, shard_path)
        _check_written_indexes(plan, canonical, shard, candidate, canonical_candidate)
        self._verify_index_sources(plan, preview, canonical, candidate, routes,
                                   canonical_written=canonical_candidate is not None)
        _check_dataset_heads(self.api, revisions, 'dataset head changed after EPUB index write')
        backlog._check_reader_consumers(self.hub, self.client, reader_pointer,
                                        'Reader consumer changed after EPUB index write')
        if (self.hub.read_bytes(backlog.SEARCH_BUCKET, backlog.CURRENT) != raw_pointer
                or self.hub.read_bytes(backlog.SEARCH_BUCKET, f"generations/{pointer['desired']}/manifest.json") != manifest_raw
                or backlog.publication.current(self.hub)[0] != reader_pointer
                or backlog.matrix.read_json(self.fs, backlog.READER_BUCKET, canonical_path) != canonical
                or backlog.matrix.read_json(self.fs, backlog.READER_BUCKET, shard_path) != candidate):
            raise ValueError('search or Reader roots changed during EPUB observation')
        return None
