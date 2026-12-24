"""Read-only Reader format backlog with exact source-content comparisons.

A route or an old repository revision is not content identity.  The report
separates unmapped, content-changed, unchanged and unknown sources.  It neither
publishes data nor authorizes dispatch: current workflows need independent
write/recovery controls and known writers must be coordinated first.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re

import httpx
from huggingface_hub import HfApi, HfFileSystem

try:
    from . import plan_reader_stream_matrix as matrix, finalize_image_index
    from . import publish_reader_v3 as publication
    from . import reader_image_avif as avif
    from . import reader_assets, reader_lifecycle, reader_route_plan, reader_stream_index, shared
    from . import search_daily, search_generation, search_publication_pointer, search_snapshot
    from .reader_bucket_store import HubBucketStore, retry_read
    from .reader_chapter_profiles import CHM_PROFILE, chm_profile_upgrade, ebook_profile_upgrade
    from .reader_web_exact_plan import KIND as WEB_INDEX_KIND, _web_row
    from .reader_web_profile import WEB_PROFILE
except ImportError:
    import plan_reader_stream_matrix as matrix
    import finalize_image_index
    import publish_reader_v3 as publication
    import reader_image_avif as avif
    import reader_assets
    import reader_lifecycle
    import reader_route_plan
    import reader_stream_index
    import shared
    import search_daily
    import search_generation
    import search_publication_pointer
    import search_snapshot
    from reader_bucket_store import HubBucketStore, retry_read
    from reader_chapter_profiles import CHM_PROFILE, chm_profile_upgrade, ebook_profile_upgrade
    from reader_web_exact_plan import KIND as WEB_INDEX_KIND, _web_row
    from reader_web_profile import WEB_PROFILE


SEARCH_BUCKET = search_publication_pointer.BUCKET
READER_BUCKET = reader_assets.READER_ASSETS_BUCKET
CURRENT = 'published/current.json'
LEGACY_PDF_MANIFEST = 'reader-index/derived_pdf_manifest.json'
MAX_COMPRESSED = 32 * 1024 * 1024
MAX_EXPANDED = 256 * 1024 * 1024
REV = re.compile(r'[0-9a-f]{40}\Z')
SHA = re.compile(r'[0-9a-f]{64}\Z')
BATCH = 100

# Only categories with an existing bounded non-OCR converter are listed.
# PDFs/DjVu remain dataset-primary and are not mistaken for unprocessed pages.
FAMILIES = {
    'image': (('jpg', 'jpeg', 'png', 'bmp', 'webp', 'gif', 'tif', 'tiff'), 'reader-image-stream.yml', 'image'),
    'ebook': (('epub', 'mobi', 'azw3', 'fb2'), 'reader-ebook-stream.yml', 'ebook'),
    'chm': (('chm',), 'reader-chm-repair.yml', 'chm'),
    'office-chapters': (('doc', 'docx', 'odt', 'rtf'), 'reader-office-chapters.yml', 'ebook'),
    'spreadsheet': (('xls', 'xlsx', 'csv', 'ods'), 'reader-spreadsheet-stream.yml', 'html'),
    'web': (('html', 'htm', 'mht', 'mhtml'), 'reader-web-stream.yml', 'html'),
    # Native text enters the same guarded format automation; never OCR output.
    'text': (('txt', 'md', 'markdown', 'vcf', 'ini'), 'reader-text-stream.yml', 'text'),
    'static-pdf': (('ppt', 'pptx', 'pps', 'wps', 'ps', 'caj', 'kdh', 'nh'),
                   'reader-static-pdf-stream.yml', 'pdf'),
    'media': (('mp3', 'wav', 'm4a', 'flac', 'mpga', 'ape', 'wma', 'amr', 'aac',
               'mp4', 'mov', 'asx', 'asf', 'flv', 'f4v', 'rm', 'rmvb', 'mkv', 'avi',
               'mpg', 'mpeg', 'mts', 'ts', 'wmv', 'swf'), 'reader-media-stream.yml', 'media'),
}
EXTENSIONS = {extension: (family, workflow, mode)
              for family, (extensions, workflow, mode) in FAMILIES.items() for extension in extensions}


def _json(raw: bytes, limit: int) -> dict:
    if not isinstance(raw, bytes) or not 0 < len(raw) <= limit:
        raise ValueError('invalid or oversized backlog JSON')
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError('backlog JSON must be an object')
    return value


def _inflate(raw: bytes, limit: int) -> bytes:
    if not isinstance(raw, bytes) or not 0 < len(raw) <= MAX_COMPRESSED:
        raise ValueError('invalid compressed backlog input')
    with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
        result = stream.read(limit + 1)
    if len(result) > limit:
        raise ValueError('backlog input expands beyond its limit')
    return result


def _search_manifest(raw, generation):
    manifest = _json(raw, search_daily.MAX_JSON)
    excluded = {'generation', 'remote_writes', 'publication_ready', 'object_layout', 'objects', 'additional_checks'}
    if (manifest.get('version') != 1 or manifest.get('kind') != 'search-snapshot-local'
            or manifest.get('generation') != generation
            or manifest.get('object_layout') != 'objects/sha256/<first-two>/<sha256>'
            or hashlib.sha256(search_snapshot.canonical({k: v for k, v in manifest.items() if k not in excluded})).hexdigest() != generation):
        raise ValueError('published search manifest identity differs')
    return manifest


def _search_corpus(store, manifest):
    member = manifest.get('objects', {}).get('pages', {}).get('search_data.json.gz')
    if not isinstance(member, dict) or set(member) != {'sha256', 'bytes', 'object'}:
        raise ValueError('search corpus object metadata missing')
    digest, size = member['sha256'], member['bytes']
    if (not isinstance(digest, str) or not SHA.fullmatch(digest) or type(size) is not int
            or not 0 < size <= MAX_COMPRESSED or member['object'] != f'objects/sha256/{digest[:2]}/{digest}'
            or manifest.get('files', {}).get('pages', {}).get('search_data.json.gz') != {'sha256': digest, 'bytes': size}):
        raise ValueError('search corpus identity invalid')
    raw = store.read_bytes(SEARCH_BUCKET, member['object'])
    if len(raw) != size or hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError('search corpus bytes differ')
    corpus = _json(_inflate(raw, MAX_EXPANDED), MAX_EXPANDED)
    revisions = manifest.get('source_revisions')
    rows = search_generation._validate_corpus(corpus, revisions)
    if len(rows) != manifest.get('record_count'):
        raise ValueError('search record count differs')
    return corpus, revisions


def _generation_revisions(manifest):
    revisions = manifest.get('source_revisions')
    if (not isinstance(revisions, dict) or not revisions
            or any(not isinstance(repo, str) or not re.fullmatch(r'[A-Za-z0-9-]+/[A-Za-z0-9._-]+', repo)
                   or not isinstance(revision, str) or not REV.fullmatch(revision)
                   for repo, revision in revisions.items())):
        raise ValueError('published search source revisions are invalid')
    return revisions


def capture_generation(store, generation):
    """Read one immutable published generation without depending on the pointer."""
    if not isinstance(generation, str) or not SHA.fullmatch(generation):
        raise ValueError('invalid published search generation')
    manifest_raw = store.read_bytes(SEARCH_BUCKET, f'generations/{generation}/manifest.json')
    manifest = _search_manifest(manifest_raw, generation)
    _generation_revisions(manifest)
    corpus, revisions = _search_corpus(store, manifest)
    return manifest_raw, corpus, revisions


def current_source_revisions(store=None):
    """Return the source revisions pinned by the currently published generation."""
    store = HubBucketStore() if store is None else store
    pointer_raw = store.read_bytes(SEARCH_BUCKET, CURRENT)
    generation = search_publication_pointer.decode_pointer(pointer_raw)['desired']
    manifest_raw = store.read_bytes(SEARCH_BUCKET, f'generations/{generation}/manifest.json')
    revisions = _generation_revisions(_search_manifest(manifest_raw, generation))
    if store.read_bytes(SEARCH_BUCKET, CURRENT) != pointer_raw:
        raise ValueError('search pointer changed during source revision read')
    return revisions


def capture_search(store, *, observe=search_daily.observe_consumers, get=search_daily.bounded_get):
    pointer_raw = store.read_bytes(SEARCH_BUCKET, CURRENT)
    pointer = search_publication_pointer.decode_pointer(pointer_raw)
    generation = pointer['desired']
    manifest_raw = store.read_bytes(SEARCH_BUCKET, f'generations/{generation}/manifest.json')
    manifest = _search_manifest(manifest_raw, generation)
    _generation_revisions(manifest)
    corpus, revisions = _search_corpus(store, manifest)
    observed = observe(generation, manifest, get=get)
    if store.read_bytes(SEARCH_BUCKET, CURRENT) != pointer_raw:
        raise ValueError('search pointer changed during capture')
    return pointer_raw, manifest_raw, corpus, revisions, observed


def source_records(corpus: dict, revisions: dict) -> dict:
    rows = search_generation._validate_corpus(corpus, revisions)
    decoded = reader_assets.decode_search_payload(corpus)
    if len(rows) != len(decoded):
        raise ValueError('search decoder dropped source records')
    result = {}
    for record in decoded:
        repo = record.get('Repo')
        path = reader_assets.relative_path(record)
        key = reader_route_plan.source_key(repo, path)
        if key in result:
            raise ValueError('duplicate search source key')
        extension = str(record.get('Extension') or '').lower().lstrip('.')
        result[key] = {'key': key, 'repo': repo, 'path': path, 'extension': extension,
                       'revision': revisions[repo], 'bytes': int(record.get('Size') or 0)}
    return result


def _item_field(value, field):
    return value.get(field) if isinstance(value, dict) else getattr(value, field, None)


def _lfs_identity(item):
    lfs = _item_field(item, 'lfs')
    if lfs is None:
        return None
    digest = _item_field(lfs, 'sha256')
    if not isinstance(digest, str) or not SHA.fullmatch(digest):
        raise ValueError('malformed source LFS identity')
    return digest


def _blob_identity(item):
    value = _item_field(item, 'blob_id')
    return value if isinstance(value, str) and REV.fullmatch(value) else None


def _metadata(api, requests):
    groups = defaultdict(list)
    for repo, revision, path in requests:
        if not isinstance(revision, str) or not REV.fullmatch(revision):
            raise ValueError('source metadata requires an immutable revision')
        groups[(repo, revision)].append(path)
    result = {}
    for (repo, revision), paths in sorted(groups.items()):
        unique = sorted(set(paths))
        for offset in range(0, len(unique), BATCH):
            batch = unique[offset:offset + BATCH]
            values = retry_read(lambda: api.get_paths_info(repo, batch, repo_type='dataset', revision=revision, expand=True))
            if not isinstance(values, list):
                raise ValueError('source metadata response is invalid')
            seen = set()
            for value in values:
                path = _item_field(value, 'path')
                if not isinstance(path, str) or path not in batch or path in seen:
                    raise ValueError('source metadata contains duplicate or foreign paths')
                seen.add(path)
                result[(repo, revision, path)] = value
    return result


def _matches_route(entry, route):
    if not isinstance(entry, dict) or not isinstance(route, dict):
        return False
    if entry.get('legacy_derived') is True:
        return (entry.get('bucket') == shared.PDF_PAGES_BUCKET
                and isinstance(entry.get('object'), str)
                and route == {'s': 2, 'm': 'p', 'b': shared.PDF_PAGES_BUCKET,
                              'p': entry['object']})
    if entry.get('bucket') != READER_BUCKET:
        return False
    refs = {(ref['bucket'], ref['path']) for ref in reader_lifecycle.sidecar_references({'f': {'entry': route}})}
    for field in ('manifest', 'object', 'path'):
        path = entry.get(field)
        if isinstance(path, str) and (READER_BUCKET, path) in refs:
            return True
    return False


def _web_profile_failure(failure):
    """A profile-only failure carries an exact source digest, unlike an ordinary failure."""
    profile, digest = failure.get('profile'), failure.get('source_sha256')
    return (isinstance(profile, str) and re.fullmatch(r'web-utf8-typography-v[1-9][0-9]{0,5}', profile)
            and isinstance(digest, str) and SHA.fullmatch(digest))


def _validate_index_keys(index, label):
    reader_stream_index.validate_index(index, label)
    for field in ('files', 'failures'):
        keys = [entry['key'] for entry in index.get(field, [])]
        if len(keys) != len(set(keys)):
            duplicate_label = 'canonical Reader' if label == 'canonical Reader index' else label
            raise ValueError('duplicate ' + duplicate_label + ' ' + field)


def _validate_checkpoints(canonical, shards, kind, shard_count):
    if not isinstance(canonical, dict) or canonical.get('version') != 1 or canonical.get('kind') != kind:
        raise ValueError('canonical Reader index is invalid')
    _validate_index_keys(canonical, 'canonical Reader index')
    seen_shards = set()
    for number, shard in shards:
        if type(number) is not int or not 0 <= number < shard_count or number in seen_shards:
            raise ValueError('invalid or duplicate Reader shard')
        seen_shards.add(number)
        if shard.get('version') != 1 or shard.get('kind') != kind:
            raise ValueError('invalid Reader shard schema')
        _validate_index_keys(shard, 'Reader shard')


def _checkpoint_failures(canonical, shards, shard_count):
    # Keep each failure observation separately. A merge can intentionally
    # suppress a newer failure alongside an old success in legacy checkpoints.
    failure_rows = defaultdict(list)
    for entry in canonical.get('failures', []):
        failure_rows[entry['key']].append(entry)
    for number, shard in shards:
        for entry in shard.get('failures', []):
            if reader_stream_index.shard_for(entry['key'], shard_count) == number:
                failure_rows[entry['key']].append(entry)
    return failure_rows


def _failure_current(item, entry, failure_rows, *, kind, include_ebook_profile_upgrades):
    ebook_target = (ebook_profile_upgrade(item['extension'], entry.get('profile'))
                    if include_ebook_profile_upgrades and kind == 'ebook-chapter-stream-index' and entry else None)
    for failure in failure_rows.get(item['key'], []):
        if failure.get('source_revision') != item['revision']:
            continue
        if kind == WEB_INDEX_KIND and item['extension'] in FAMILIES['web'][0] and _web_profile_failure(failure):
            continue
        if (ebook_target and failure.get('profile') == ebook_target
                and failure.get('source_sha256') == entry.get('source_sha256')
                and isinstance(failure.get('source_sha256'), str)
                and SHA.fullmatch(failure['source_sha256'])):
            continue
        return True
    return False


def _classify_route(item, route, entry, failure_rows, route_modes, *, kind, include_ebook_profile_upgrades,
                    native_direct_keys=None):
    key = item['key']
    failure_current = _failure_current(item, entry, failure_rows, kind=kind,
                                       include_ebook_profile_upgrades=include_ebook_profile_upgrades)
    row = {'key': key, 'source_revision': item['revision'], 'recorded_failure': failure_current}
    # A canonical success for this exact source without a projected route
    # is an inconsistency to investigate, not proof of a first conversion.
    if route is None and entry is None:
        direct_proof = None
        if (kind == 'image-stream-index'
                and avif.is_native_direct_image(item['extension'], item.get('bytes'))):
            # Native browser images need no converted object; keep them in the
            # complete inventory without backlog.
            direct_proof = 'native-browser-image-direct'
        elif kind in {'media-stream-index', 'text-stream-index'} and native_direct_keys is not None:
            proof = native_direct_keys.get(key)
            if proof is not None and proof.get('extension') == item['extension']:
                direct_proof = proof.get('proof')
                if not isinstance(direct_proof, str) or not direct_proof:
                    direct_proof = ('native-browser-media-codec-v1'
                                    if kind == 'media-stream-index' else 'strict-utf8-direct-v1')
                ineligible = (kind == 'media-stream-index' and not
                              reader_assets.native_media_direct_allowed(
                                  item['extension'], item.get('bytes')))
                target_profile = None
                if ineligible:
                    contract = reader_assets.bucket_conversion_contract(
                        item.get('repo', ''), item.get('path', ''),
                        item['extension'], item.get('bytes', 0))
                    target_profile = contract[0] if contract else None
                if proof['source_revision'] != item['revision']:
                    row['state'] = 'compare_source'
                    row['previous_revision'] = proof['source_revision']
                    row['previous_source_sha256'] = proof['source_sha256']
                    row['native_direct_proof'] = direct_proof
                    row['native_direct_ineligible'] = ineligible
                    row['previous_profile'] = proof.get('profile')
                    if target_profile is not None:
                        row['target_profile'] = target_profile
                    return row
                if ineligible:
                    row['state'] = 'profile_outdated'
                    row['previous_profile'] = proof.get('profile')
                    row['previous_source_sha256'] = proof['source_sha256']
                    row['target_profile'] = target_profile
                    row['recorded_failure'] = False
                    return row
        if direct_proof is not None:
            row['state'] = 'native_direct'
            row['proof'] = direct_proof
            row['recorded_failure'] = False
        else:
            row['state'] = 'not_mapped'
    elif (route is None or not isinstance(route, dict) or route.get('s') != 2
          or route.get('m') not in route_modes or not _matches_route(entry, route)):
        row['state'] = 'route_or_index_mismatch'
    elif not isinstance(entry.get('source_revision'), str) or not REV.fullmatch(entry['source_revision']):
        row['state'] = 'source_identity_unknown'
    elif entry['source_revision'] == item['revision']:
        row['state'] = 'same_revision'
        row['proof'] = 'same-pinned-revision-and-path'
    else:
        row['state'] = 'compare_source'
        row['previous_revision'] = entry['source_revision']
        row['previous_source_sha256'] = entry.get('source_sha256')
    return row


def _initial_rows(source, routes, entries, merged_entries, failure_rows, route_modes, *, kind,
                  include_ebook_profile_upgrades, native_direct_keys=None):
    rows, current_requests = {}, set()
    for item in source:
        key, route = item['key'], routes.get(item['key'])
        entry = entries.get(key)
        staged = merged_entries.get(key)
        row = _classify_route(item, route, entry, failure_rows, route_modes, kind=kind,
                              include_ebook_profile_upgrades=include_ebook_profile_upgrades,
                              native_direct_keys=native_direct_keys)
        if row['state'] == 'compare_source':
            current_requests.add((item['repo'], item['revision'], item['path']))
        if staged and staged != entry:
            row['pending_shard_checkpoint'] = True
        rows[key] = row
    return rows, current_requests


def _compare_current_source(item, row, current, old_requests):
    value = current.get((item['repo'], item['revision'], item['path']))
    if value is None:
        row['state'] = 'source_identity_unknown'
        return
    lfs = _lfs_identity(value)
    old_sha = row.get('previous_source_sha256')
    if lfs and isinstance(old_sha, str) and SHA.fullmatch(old_sha):
        row['state'] = 'content_unchanged' if lfs == old_sha else 'content_changed'
        row['proof'] = 'current-lfs-sha256'
        if row['state'] == 'content_changed':
            row['current_source_sha256'] = lfs
        elif row.get('native_direct_proof'):
            proof = row.pop('native_direct_proof')
            row['recorded_failure'] = False
            if row.pop('native_direct_ineligible', False):
                row['state'] = 'profile_outdated'
            else:
                row['state'] = 'native_direct'
                row['proof'] = proof
    elif not lfs and _blob_identity(value):
        old_requests.add((item['repo'], row['previous_revision'], item['path']))
    else:
        row['state'] = 'source_identity_unknown'


def _compare_source_blobs(row, before, after):
    before_blob, after_blob = _blob_identity(before), _blob_identity(after)
    old_lfs = _lfs_identity(before)
    old_sha = row.get('previous_source_sha256')
    if old_lfs and isinstance(old_sha, str) and SHA.fullmatch(old_sha) and old_lfs != old_sha:
        row['state'] = 'source_identity_unknown'
    elif before_blob and after_blob:
        # Equal Git blobs prove equal stored bytes, including LFS pointers.
        # Different blobs prove content drift for two ordinary files only.
        if before_blob == after_blob:
            row['state'] = 'content_unchanged'
        elif not old_lfs and not _lfs_identity(after):
            row['state'] = 'content_changed'
        else:
            row['state'] = 'source_identity_unknown'
        if row['state'] != 'source_identity_unknown':
            row['proof'] = 'exact-revision-git-blobs'
            if row['state'] == 'content_changed':
                row.update(previous_git_blob=before_blob, current_git_blob=after_blob)
            elif row.get('native_direct_proof'):
                proof = row.pop('native_direct_proof')
                row['recorded_failure'] = False
                if row.pop('native_direct_ineligible', False):
                    row['state'] = 'profile_outdated'
                else:
                    row['state'] = 'native_direct'
                    row['proof'] = proof
    else:
        row['state'] = 'source_identity_unknown'


def _compare_source_revisions(api, source, rows, current_requests):
    current = _metadata(api, current_requests)
    old_requests = set()
    for item in source:
        row = rows[item['key']]
        if row['state'] == 'compare_source':
            _compare_current_source(item, row, current, old_requests)
    old = _metadata(api, old_requests)
    for item in source:
        row = rows[item['key']]
        if row['state'] == 'compare_source':
            before = old.get((item['repo'], row['previous_revision'], item['path']))
            after = current.get((item['repo'], item['revision'], item['path']))
            _compare_source_blobs(row, before, after)
    return old


def _classify_chm_profile(row, entry, route, failure_rows, include_profile_upgrades):
    manifest = entry.get('manifest')
    chapter = (route.get('cb', route.get('b')), route.get('c', route.get('p')))
    if not manifest or chapter != (READER_BUCKET, manifest):
        row['state'] = 'route_or_index_mismatch'
    elif (not include_profile_upgrades or entry.get('fallback') or entry.get('object') or route.get('f')
          or not isinstance(entry.get('source_sha256'), str)
          or not SHA.fullmatch(entry['source_sha256'])):
        row['profile_upgrade_deferred'] = True
    else:
        row['state'] = 'profile_outdated'
        row['previous_source_sha256'] = entry['source_sha256']
        row['previous_manifest'] = manifest
        row['previous_profile'] = entry['profile']
        # A revision bump does not retry a failed conversion on the same bytes.
        row['recorded_failure'] |= any(f.get('profile') == CHM_PROFILE for f in failure_rows.get(row['key'], []))


def _ebook_profile_mismatch(item, entry, route, ext, digest, manifest):
    prefix = f'chapters/ebook/{ext}/{digest}/'
    return (not isinstance(digest, str) or not SHA.fullmatch(digest)
            or not isinstance(manifest, str) or not manifest.startswith(prefix)
            or not re.fullmatch(r'[0-9a-f]{16}/chapter-manifest\.json', manifest[len(prefix):])
            or route.get('c', route.get('p')) != manifest
            or route.get('cb', route.get('b')) != READER_BUCKET
            or (entry.get('repo'), entry.get('path')) != (item['repo'], item['path']))


def _classify_ebook_profiles(source, routes, rows, entries, failure_rows, old):
    for item in source:
        key, ext = item['key'], item['extension']
        row, entry = rows[key], entries.get(key)
        if row['state'] not in {'same_revision', 'content_unchanged', 'content_changed'} or entry is None:
            continue
        target = ebook_profile_upgrade(ext, entry.get('profile'))
        if target is None:
            continue
        if row['state'] == 'content_changed':
            # A replaced source still has an upgradeable prior profile. Build
            # the target profile from the pinned new bytes in the reviewed
            # profile lane instead of writing a legacy profile first. The old
            # failure checkpoint belongs to the old bytes and must not defer it.
            digest = row.get('current_source_sha256')
            if not isinstance(digest, str) or not SHA.fullmatch(digest):
                continue
            if any(f.get('profile') == target and f.get('source_sha256') == digest
                   for f in failure_rows.get(key, [])):
                row.update(profile_upgrade_deferred=True,
                           profile_upgrade_deferred_reason='current_ebook_profile_failed')
                continue
            row.update(state='profile_outdated', previous_profile=entry.get('profile'),
                       previous_manifest=entry.get('manifest'),
                       previous_source_sha256=entry.get('source_sha256'), target_profile=target)
            continue
        route = routes[key]
        digest = entry.get('source_sha256')
        manifest = entry.get('manifest')
        if _ebook_profile_mismatch(item, entry, route, ext, digest, manifest):
            row['state'] = 'route_or_index_mismatch'
            continue
        if (row['proof'] == 'exact-revision-git-blobs'
                and _lfs_identity(old[(item['repo'], entry['source_revision'], item['path'])])):
            row['state'] = 'source_identity_unknown'
            continue
        if any(f.get('profile') == target and f.get('source_sha256') == digest for f in failure_rows.get(key, [])):
            row.update(profile_upgrade_deferred=True,
                       profile_upgrade_deferred_reason='current_ebook_profile_failed')
            continue
        row.update(state='profile_outdated', previous_profile=entry.get('profile'),
                   previous_manifest=manifest, previous_source_sha256=digest, target_profile=target)


def _web_profile_mismatch(item, entry, route):
    return ((entry['repo'], entry['path'], entry['extension']) !=
            (item['repo'], item['path'], item['extension'])
            or route != {'s': 2, 'm': 'h', 'b': READER_BUCKET, 'p': entry['object']})


def _classify_web_profiles(source, routes, rows, entries, failure_rows, old):
    for item in source:
        key = item['key']
        row = rows[key]
        if item['extension'] not in FAMILIES['web'][0] or row['state'] not in {'same_revision', 'content_unchanged'}:
            continue
        entry = entries[key]
        prior = entry.get('profile')
        # Untagged output predates web typography. Don't treat an unknown
        # tag (including a future version) as a reviewed predecessor.
        if prior == WEB_PROFILE or prior not in (None, 'web-utf8-typography-v1', 'web-utf8-typography-v2', 'web-utf8-typography-v3'):
            continue
        try:
            _web_row(entry, old=True)
        except ValueError:
            row['state'] = 'route_or_index_mismatch'
            continue
        if _web_profile_mismatch(item, entry, routes[key]):
            row['state'] = 'route_or_index_mismatch'
            continue
        # A Git blob match against an old LFS pointer does not prove the
        # current ordinary file contains the old source payload.
        if (row['proof'] == 'exact-revision-git-blobs'
                and _lfs_identity(old[(item['repo'], entry['source_revision'], item['path'])])):
            row['state'] = 'source_identity_unknown'
            row.pop('proof')
            continue
        # Hold only the failed profile/key/source, even across revision
        # churn. The mapped source is still verified and other keys can run.
        if any(f.get('profile') == WEB_PROFILE and f.get('source_sha256') == entry['source_sha256']
               for f in failure_rows.get(key, [])):
            row.update(profile_upgrade_deferred=True, profile_upgrade_deferred_reason='current_web_profile_failed')
            continue
        row.update(state='profile_outdated', previous_profile=prior,
                   previous_source_sha256=entry['source_sha256'], previous_object=entry['object'],
                   previous_manifest=entry['manifest'], previous_sha256=entry['sha256'],
                   previous_bytes=entry['bytes'])


def classify_indexed(records, routes, canonical, shards, api, *, extensions, kind, route_modes, shard_count=8,
                     merge=reader_stream_index.merge_shards, include_profile_upgrades=True,
                     include_web_profile_upgrades=False, include_ebook_profile_upgrades=False,
                     native_direct_keys=None):
    """Compare exact source bytes without treating repository commits as content."""
    web_profile_enabled = include_web_profile_upgrades and kind == WEB_INDEX_KIND
    source = [value for value in records.values() if value['extension'] in extensions]
    _validate_checkpoints(canonical, shards, kind, shard_count)
    # Report an unmerged index checkpoint separately from the published sidecar.
    merged = merge(canonical, shards, kind, set(extensions), shard_count)
    entries = {entry['key']: entry for entry in canonical['files']}
    merged_entries = {entry['key']: entry for entry in merged.get('files', [])}
    failure_rows = _checkpoint_failures(canonical, shards, shard_count)
    rows, current_requests = _initial_rows(source, routes, entries, merged_entries, failure_rows, route_modes,
                                           kind=kind,
                                           include_ebook_profile_upgrades=include_ebook_profile_upgrades,
                                           native_direct_keys=native_direct_keys)
    old = _compare_source_revisions(api, source, rows, current_requests)
    for item in source:
        row = rows[item['key']]
        if (kind == 'image-stream-index' and item['extension'] in avif.NATIVE_BROWSER_FORMATS
                and row['state'] == 'content_changed'):
            row['state'] = 'native_direct'
            row['proof'] = 'native-browser-image-direct'
            row['recorded_failure'] = False
            row['stale_conversion_route'] = True
        if (item['extension'] != 'chm' or row['state'] not in {'same_revision', 'content_unchanged'}
                or not chm_profile_upgrade(entries[item['key']].get('profile'))):
            continue
        entry, route = entries[item['key']], routes[item['key']]
        _classify_chm_profile(row, entry, route, failure_rows, include_profile_upgrades)
    if include_ebook_profile_upgrades and kind == 'ebook-chapter-stream-index':
        _classify_ebook_profiles(source, routes, rows, entries, failure_rows, old)
    if web_profile_enabled:
        _classify_web_profiles(source, routes, rows, entries, failure_rows, old)
    return rows


def classify_epub(records, routes, canonical, shards, api, *, include_ebook_profile_upgrades=False):
    return classify_indexed(records, routes, canonical, shards, api, extensions={'epub'},
                            kind='ebook-chapter-stream-index', route_modes={'e'},
                            include_ebook_profile_upgrades=include_ebook_profile_upgrades)


def _count_source_states(items, routes, checked_rows, extension, checked_extensions):
    counts = Counter()
    for item in items:
        route = routes.get(item['key'])
        if extension in checked_extensions:
            row = checked_rows[item['key']]
            counts[row['state']] += 1
            if row.get('recorded_failure'):
                counts['recorded_failure_current'] += 1
            if row.get('pending_shard_checkpoint'):
                counts['pending_shard_checkpoint'] += 1
            if row.get('profile_upgrade_deferred'):
                counts['profile_upgrade_deferred'] += 1
        elif route is None:
            counts['not_mapped'] += 1
        elif not isinstance(route, dict) or route.get('s') != 2:
            counts['route_unverified'] += 1
        else:
            counts['mapped_content_not_checked'] += 1
    return counts


def summarize(records: dict, routes: dict, checked_rows: dict, *, threshold: int = 10,
              checked_extensions=frozenset({'epub'})) -> list[dict]:
    if type(threshold) is not int or threshold < 0:
        raise ValueError('threshold must be nonnegative')
    grouped = defaultdict(list)
    for item in records.values():
        if item['extension'] in EXTENSIONS:
            grouped[item['extension']].append(item)
    output = []
    for extension in sorted(EXTENSIONS):
        family, workflow, _mode = EXTENSIONS[extension]
        counts = _count_source_states(grouped[extension], routes, checked_rows, extension, checked_extensions)
        actionable = counts['not_mapped'] + counts['content_changed'] + counts['profile_outdated']
        unverified = counts['source_identity_unknown'] + counts['route_or_index_mismatch'] + counts['route_unverified']
        verified = (extension in checked_extensions and unverified == 0
                    and counts['pending_shard_checkpoint'] == 0 and counts['recorded_failure_current'] == 0)
        dependencies_checked = extension not in {'html', 'htm', 'mht', 'mhtml', 'md', 'markdown'}
        output.append({'extension': extension, 'family': family, 'workflow': workflow,
                       'sources': len(grouped[extension]), 'not_mapped': counts['not_mapped'],
                       'source_content_changed': counts['content_changed'],
                       'source_content_unchanged': (counts['content_unchanged'] + counts['same_revision']
                                                    + counts['profile_outdated']),
                       'native_direct': counts['native_direct'],
                       'profile_outdated': counts['profile_outdated'],
                       'profile_upgrade_deferred': counts['profile_upgrade_deferred'],
                       'source_identity_unknown': unverified,
                       'mapped_content_not_checked': counts['mapped_content_not_checked'],
                       'recorded_failure_current': counts['recorded_failure_current'],
                       'pending_shard_checkpoint': counts['pending_shard_checkpoint'],
                       # Keep the legacy field name; reaching the threshold now qualifies.
                       'definite_backlog': actionable, 'threshold_exceeded': actionable >= threshold,
                       'all_source_identities_checked': verified,
                       'conversion_dependencies_checked': dependencies_checked, 'trigger_ready': False})
    return output


def _read_shards(fs, root, template='index-{number:02d}.json'):
    shards = []
    for number in range(8):
        value = matrix.read_json(fs, READER_BUCKET, root + '/' + template.format(number=number))
        if value:
            shards.append((number, value))
    return shards


def _inspect_ebooks(fs, api, records, routes, checked, checked_extensions, include_profile_upgrades,
                    include_ebook_profile_upgrades):
    indexes, shards = {}, {}
    for extension in ('mobi', 'azw3', 'fb2', 'chm'):
        root = f'chapters/ebook/{extension}'
        index = matrix.read_json(fs, READER_BUCKET, root + '/index.json')
        if not index:
            continue
        parts = _read_shards(fs, root)
        checked.update(classify_indexed(records, routes, index, parts, api, extensions={extension},
                                        kind='ebook-chapter-stream-index', route_modes={'e'},
                                        include_profile_upgrades=include_profile_upgrades,
                                        include_ebook_profile_upgrades=include_ebook_profile_upgrades))
        checked_extensions.add(extension)
        indexes[extension] = index
        shards[extension] = dict(parts)
    return indexes, shards


def _inspect_images(fs, api, records, routes, checked, checked_extensions):
    root = 'pages/image'
    canonical = matrix.read_json(fs, READER_BUCKET, root + '/index-v2.json')
    shards = _read_shards(fs, root, 'index-v2-{number:02d}.json')
    if not canonical or not canonical.get('files'):
        raise ValueError('canonical Reader image index is missing or empty')
    extensions = set(FAMILIES['image'][0])

    def merge_images(before, parts, _kind, _extensions, count):
        return finalize_image_index.merge(before, parts, count)

    checked.update(classify_indexed(records, routes, canonical, shards, api, extensions=extensions,
                                    kind='image-stream-index', route_modes={'i', 'f'}, merge=merge_images))
    checked_extensions.update(extensions)
    return canonical, shards


def _inspect_media(fs, api, records, routes, checked, checked_extensions):
    indexes, shards = {}, {}
    for media_kind in ('audio', 'video', 'swf'):
        root = f'media/{media_kind}'
        index = matrix.read_json(fs, READER_BUCKET, root + '/index.json')
        # A missing required index leaves these formats unverified.
        if not index:
            continue
        extensions = {ext for ext in FAMILIES['media'][0]
                      if (reader_assets.bucket_conversion_contract('', '', ext) or (None, None))[1] == media_kind}
        direct_entries = index.get('native_direct', [])
        if not isinstance(direct_entries, list) or any(
                not reader_assets.valid_native_media_direct_checkpoint(entry) for entry in direct_entries):
            raise ValueError('invalid native direct media checkpoint')
        direct_keys = {entry['key']: entry for entry in direct_entries}
        if len(direct_keys) != len(direct_entries):
            raise ValueError('duplicate native direct media checkpoint')
        parts = _read_shards(fs, root)
        checked.update(classify_indexed(records, routes, index, parts, api, extensions=extensions,
                                        kind='media-stream-index', route_modes={'a', 'v', 'f'},
                                        native_direct_keys=direct_keys))
        checked_extensions.update(extensions)
        indexes[media_kind] = index
        shards[media_kind] = dict(parts)
    return indexes, shards


def _legacy_static_pdf_entries(derived, extension):
    """Expose valid old derived-PDF index rows until they are migrated.

    Legacy caj/kdh routes live in the PDF bucket under the derived manifest
    rather than the canonical static-PDF index. They are still current,
    verified conversions; classification must not report them as unchecked or
    mismatched while new canonical conversions are still arriving.
    """
    if not derived:
        return {}
    if (not isinstance(derived, dict) or derived.get('version') != 1
            or derived.get('kind') != 'pdf-derived-source-index'
            or not isinstance(derived.get('files'), list)):
        raise ValueError('invalid legacy derived PDF manifest')
    entries = {}
    for value in derived['files']:
        if not isinstance(value, dict):
            raise ValueError('invalid legacy derived PDF entry')
        key = value.get('key')
        if (not isinstance(key, str) or key.count('\0') != 1
                or not all(key.split('\0', 1))):
            raise ValueError('invalid legacy derived PDF key')
        repo, path = key.split('\0', 1)
        if value.get('repo') != repo or value.get('source_path') != path:
            raise ValueError('legacy derived PDF source identity differs')
        if str(value.get('source_extension') or '').lower().lstrip('.') != extension:
            continue
        revision = value.get('source_revision')
        digest = value.get('source_sha256')
        object_path = value.get('new_path')
        if (not isinstance(revision, str) or not REV.fullmatch(revision)
                or not isinstance(digest, str) or not SHA.fullmatch(digest)
                or not isinstance(object_path, str) or not object_path
                or object_path.startswith('/') or '\\' in object_path
                or any(part in {'', '.', '..'} for part in object_path.split('/'))
                or value.get('bucket') != shared.PDF_PAGES_BUCKET):
            raise ValueError('invalid legacy derived PDF entry metadata')
        if key in entries:
            raise ValueError('duplicate legacy derived PDF key')
        entries[key] = {
            'key': key, 'repo': repo, 'path': path,
            'source_extension': extension, 'source_revision': revision,
            'source_sha256': digest, 'bucket': shared.PDF_PAGES_BUCKET,
            'object': object_path, 'legacy_derived': True,
        }
    return entries


def _inspect_documents(fs, api, records, routes, checked, checked_extensions, *, legacy=None):
    indexes = {}
    if legacy is None:
        legacy = matrix.read_json(fs, shared.PDF_PAGES_BUCKET, LEGACY_PDF_MANIFEST)
    legacy_entries = {extension: _legacy_static_pdf_entries(legacy, extension)
                      for extension in FAMILIES['static-pdf'][0]}
    for family, prefix, kind, mode in (
            ('spreadsheet', 'documents/spreadsheet', 'spreadsheet-html-stream-index', 'h'),
            ('static-pdf', 'documents/pdf', 'static-pdf-stream-index', 'p')):
        for extension in FAMILIES[family][0]:
            path = f'{prefix}/{extension}/index.json'
            index = matrix.read_json(fs, READER_BUCKET, path)
            sources = [item for item in records.values() if item['extension'] == extension]
            effective = index
            if family == 'static-pdf':
                fallback = legacy_entries.get(extension, {})
                if fallback:
                    files = list(index.get('files', [])) if index else []
                    present = {entry.get('key') for entry in files if isinstance(entry, dict)}
                    files.extend(entry for key, entry in sorted(fallback.items())
                                 if key not in present)
                    effective = {**(index or {'version': 1, 'kind': kind,
                                              'files': [], 'failures': []}),
                                 'files': files}
            # New static-PDF formats bootstrap their first index only when no
            # mapped route exists yet; any mapped route with a missing index
            # stays fail-closed unless a validated legacy derived row covers it.
            unmapped_absent = (family == 'static-pdf' and not index and bool(sources)
                               and not any(routes.get(item['key']) is not None for item in sources))
            if effective or unmapped_absent:
                effective = effective or {'version': 1, 'kind': kind, 'files': [], 'failures': []}
                checked.update(classify_indexed(records, routes, effective, [], api,
                                                extensions={extension}, kind=kind, route_modes={mode}))
                checked_extensions.add(extension)
                if index:
                    indexes[path] = index
    return indexes


def _inspect_web(fs, api, records, routes, checked, checked_extensions, include_web_profile_upgrades,
                 fence_missing=False):
    indexes = {}
    for extension in FAMILIES['web'][0]:
        path = f'documents/web/{extension}/index.json'
        index = matrix.read_json(fs, READER_BUCKET, path)
        # In a Web-only pass, also fence the appearance of a missing index.
        if fence_missing or index:
            indexes[path] = index
        sources = [item for item in records.values() if item['extension'] == extension]
        # A never-created canonical index is equivalent to an empty index only
        # when no current source has a mapped route that would need checking.
        # This lets first-time conversion bootstrap the index; any mapped route
        # with a missing index remains unverified and fails closed.
        unmapped_absent = (not index and bool(sources)
                           and not any(routes.get(item['key']) is not None
                                       for item in sources))
        if index or unmapped_absent:
            effective = index or {'version': 1, 'kind': WEB_INDEX_KIND, 'files': [], 'failures': []}
            checked.update(classify_indexed(records, routes, effective, [], api, extensions={extension},
                                            kind=WEB_INDEX_KIND, route_modes={'h'},
                                            include_web_profile_upgrades=include_web_profile_upgrades))
            checked_extensions.add(extension)
    return indexes


def _inspect_all_indexes(fs, api, records, routes, canonical, checked, checked_extensions,
                         include_profile_upgrades, include_ebook_profile_upgrades,
                         include_web_profile_upgrades):
    ebooks, ebook_shards = _inspect_ebooks(fs, api, records, routes, checked, checked_extensions,
                                          include_profile_upgrades, include_ebook_profile_upgrades)
    office_extensions = set(FAMILIES['office-chapters'][0])
    checked.update(classify_indexed(records, routes, canonical, [], api, extensions=office_extensions,
                                    kind='ebook-chapter-stream-index', route_modes={'e'}))
    checked_extensions.update(office_extensions)
    image, image_shards = _inspect_images(fs, api, records, routes, checked, checked_extensions)
    media, media_shards = _inspect_media(fs, api, records, routes, checked, checked_extensions)
    legacy_pdf = matrix.read_json(fs, shared.PDF_PAGES_BUCKET, LEGACY_PDF_MANIFEST)
    documents = _inspect_documents(fs, api, records, routes, checked, checked_extensions,
                                   legacy=legacy_pdf)
    text = matrix.read_json(fs, READER_BUCKET, 'documents/text/index.json')
    if text:
        extensions = set(FAMILIES['text'][0])
        direct_entries = text.get('native_direct', [])
        if not isinstance(direct_entries, list) or any(
                not reader_assets.valid_native_direct_checkpoint(entry) for entry in direct_entries):
            raise ValueError('invalid native direct text checkpoint')
        direct_keys = {entry['key']: entry for entry in direct_entries}
        if len(direct_keys) != len(direct_entries):
            raise ValueError('duplicate native direct text checkpoint')
        checked.update(classify_indexed(records, routes, text, [], api, extensions=extensions,
                                        kind='text-stream-index', route_modes={'t', 'k'},
                                        native_direct_keys=direct_keys))
        checked_extensions.update(extensions)
    web = _inspect_web(fs, api, records, routes, checked, checked_extensions,
                       include_web_profile_upgrades)
    office = {}
    for extension in FAMILIES['office-chapters'][0]:
        path = f'documents/office/{extension}/index.json'
        index = matrix.read_json(fs, READER_BUCKET, path)
        if index:
            office[path] = index
    return {'ebooks': ebooks, 'ebook_shards': ebook_shards, 'image': image, 'image_shards': image_shards,
            'media': media, 'media_shards': media_shards, 'documents': documents, 'office': office,
            'text': text, 'web': web, 'legacy_pdf': legacy_pdf}


def _check_shards(fs, root, shards, message, template='index-{number:02d}.json'):
    for number in range(8):
        latest = matrix.read_json(fs, READER_BUCKET, root + '/' + template.format(number=number))
        if latest != shards.get(number, {}):
            raise ValueError(message)


def _check_all_indexes(fs, captured):
    for extension, expected in captured.get('ebooks', {}).items():
        root = f'chapters/ebook/{extension}'
        if matrix.read_json(fs, READER_BUCKET, root + '/index.json') != expected:
            raise ValueError('Reader ebook index changed during backlog inspection')
        _check_shards(fs, root, captured['ebook_shards'][extension],
                      'Reader ebook shard changed during backlog inspection')
    for path, expected in captured.get('documents', {}).items():
        if matrix.read_json(fs, READER_BUCKET, path) != expected:
            raise ValueError('Reader document index changed during backlog inspection')
    for path, expected in captured.get('office', {}).items():
        if matrix.read_json(fs, READER_BUCKET, path) != expected:
            raise ValueError('Reader office index changed during backlog inspection')
    if 'text' in captured and matrix.read_json(fs, READER_BUCKET, 'documents/text/index.json') != captured['text']:
        raise ValueError('Reader text index changed during backlog inspection')
    if 'image' in captured and matrix.read_json(fs, READER_BUCKET, 'pages/image/index-v2.json') != captured['image']:
        raise ValueError('Reader image canonical index changed during backlog inspection')
    if 'image_shards' in captured:
        _check_shards(fs, 'pages/image', dict(captured['image_shards']),
                      'Reader image shard changed during backlog inspection', 'index-v2-{number:02d}.json')
    for kind, expected in captured.get('media', {}).items():
        root = f'media/{kind}'
        if matrix.read_json(fs, READER_BUCKET, root + '/index.json') != expected:
            raise ValueError('Reader media canonical index changed during backlog inspection')
        _check_shards(fs, root, captured['media_shards'][kind],
                      'Reader media shard changed during backlog inspection')
    for path, expected in captured.get('web', {}).items():
        if matrix.read_json(fs, READER_BUCKET, path) != expected:
            raise ValueError('Web source index changed during backlog inspection')
    if ('legacy_pdf' in captured
            and matrix.read_json(fs, shared.PDF_PAGES_BUCKET, LEGACY_PDF_MANIFEST) != captured['legacy_pdf']):
        raise ValueError('legacy PDF derived manifest changed during backlog inspection')


def _check_source_heads(api, revisions, message):
    # A dataset branch may advance independently. Verify that the generation's
    # exact immutable revision remains readable and resolves to its pinned SHA.
    for repo, expected in sorted(revisions.items()):
        info = retry_read(lambda: api.repo_info(repo, repo_type='dataset', revision=expected, timeout=30))
        if getattr(info, 'sha', None) != expected:
            raise ValueError(message + repo)


def _observe_reader_consumer(hub, client, surface, reader_pointer, message):
    receipt = publication.observe_consumer(hub, surface, client)
    if receipt.get('generation') != reader_pointer['generation'] or receipt.get('projection_verified') is not True:
        raise ValueError(message)
    return receipt


def _reader_consumer_receipts(hub, client, reader_pointer):
    receipts = {}
    for surface in ('pages', 'hf'):
        receipt = _observe_reader_consumer(hub, client, surface, reader_pointer,
                                           'Reader consumer differs from the pinned projection')
        receipts[surface] = {'generation': receipt['generation'], 'projection_verified': True}
    return receipts


def _check_reader_consumers(hub, client, reader_pointer, message):
    for surface in ('pages', 'hf'):
        _observe_reader_consumer(hub, client, surface, reader_pointer, message)


def _check_inspection_roots(hub, pointer_raw, manifest_raw, reader_pointer, fs, canonical, shards,
                            check_epub=True, pinned_generation=None):
    if pinned_generation is None:
        if hub.read_bytes(SEARCH_BUCKET, CURRENT) != pointer_raw:
            raise ValueError('search pointer changed during backlog inspection')
        generation = search_publication_pointer.decode_pointer(pointer_raw)['desired']
    else:
        generation = pinned_generation
    if hub.read_bytes(SEARCH_BUCKET, f'generations/{generation}/manifest.json') != manifest_raw:
        raise ValueError('search manifest changed during backlog inspection')
    if publication.current(hub)[0] != reader_pointer:
        raise ValueError('Reader pointer changed during backlog inspection')
    if check_epub:
        root = 'chapters/ebook/epub'
        if matrix.read_json(fs, READER_BUCKET, root + '/index.json') != canonical:
            raise ValueError('EPUB canonical index changed during backlog inspection')
        _check_shards(fs, root, dict(shards), 'EPUB shard index changed during backlog inspection')


def _collect_index_identities(canonical, shards, captured):
    """Collect existing Reader keys and successful source digests for moves."""
    digests = {}
    keys = set()

    def walk(value):
        if isinstance(value, list):
            for item in value:
                walk(item)
        elif isinstance(value, dict):
            key = value.get('key')
            if (isinstance(key, str) and key and key.count('\0') == 1
                    and all(key.split('\0', 1))):
                keys.add(key)
                digest = value.get('source_sha256')
                if isinstance(digest, str) and SHA.fullmatch(digest):
                    stamp = value.get('checkpointed_at', '')
                    stamp = stamp if isinstance(stamp, str) else ''
                    current = digests.get(key)
                    if current is None or (stamp and stamp >= current[1]):
                        digests[key] = (digest, stamp)
            for child in value.values():
                if isinstance(child, (dict, list)):
                    walk(child)

    walk(canonical)
    walk(shards)
    walk(captured)
    return {key: value[0] for key, value in digests.items()}, keys


def _epub_backlog_details(epub, search_generation, reader_generation):
    return {'version': 1, 'kind': 'reader-epub-content-backlog',
            'search_generation': search_generation, 'reader_generation': reader_generation,
            'rows': [row for row in sorted(epub.values(), key=lambda row: row['key'])
                     if row['state'] in {'content_changed', 'not_mapped', 'source_identity_unknown', 'route_or_index_mismatch'}
                     or row.get('pending_shard_checkpoint') or row.get('recorded_failure')],
            'remote_writes': 0, 'publication_ready': False}


def inspect(*, hub, api, fs, client, threshold=10, observe_search=search_daily.observe_consumers,
            get=search_daily.bounded_get, scope='all', details_out=None, include_profile_upgrades=True,
            include_web_profile_upgrades=False, include_ebook_profile_upgrades=False, generation=None):
    """Return the legacy pair; optionally expose the accepted full capture.

    details_out is populated only after all final pin checks succeed. Its rows
    contain every checked key, including unchanged sources; absent keys remain
    unverified (for example when a format's canonical index is missing).
    """
    if scope not in {'all', 'epub', 'ebook', 'web'}:
        raise ValueError('invalid Reader backlog inspection scope')
    if generation is None:
        pointer_raw, manifest_raw, corpus, revisions, _observed = capture_search(
            hub, observe=observe_search, get=get)
        search_generation_id = search_publication_pointer.decode_pointer(pointer_raw)['desired']
    else:
        # A pinned generation is immutable and independent of the mutable
        # current pointer, so an in-flight publication cannot invalidate it.
        search_generation_id = generation
        manifest_raw, corpus, revisions = capture_generation(hub, generation)
        pointer_raw = None
    records = source_records(corpus, revisions)
    _check_source_heads(api, revisions, 'pinned source revision is unavailable or differs: ')
    reader_pointer, catalog = publication.current(hub)
    if reader_pointer is None or not catalog.get('base_sidecar'):
        raise ValueError('Reader has no pinned v3 sidecar')
    # A missing projection for an explicitly withdrawn source is not an
    # unmapped input. Keep the full inventory for the producer's source pin.
    all_records = records
    suppressed = set(catalog.get('suppressed_sources', []))
    records = {key: row for key, row in all_records.items() if key not in suppressed}
    base = publication.pinned_base(hub, catalog, {})
    projection = publication.project_sidecar(base, catalog)
    routes = projection['f']
    receipts = _reader_consumer_receipts(hub, client, reader_pointer)
    root = 'chapters/ebook/epub'
    canonical, shards, epub = None, [], {}
    checked_extensions = set()
    if scope != 'web':
        canonical = matrix.read_json(fs, READER_BUCKET, root + '/index.json')
        shards = _read_shards(fs, root)
        epub = classify_epub(records, routes, canonical, shards, api,
                             include_ebook_profile_upgrades=include_ebook_profile_upgrades)
        checked_extensions.add('epub')
    checked = dict(epub)
    captured = None
    if scope == 'all':
        captured = _inspect_all_indexes(fs, api, records, routes, canonical, checked, checked_extensions,
                                        include_profile_upgrades, include_ebook_profile_upgrades,
                                        include_web_profile_upgrades)
    elif scope == 'ebook':
        ebooks, ebook_shards = _inspect_ebooks(fs, api, records, routes, checked, checked_extensions,
                                               include_profile_upgrades, include_ebook_profile_upgrades)
        captured = {'ebooks': ebooks, 'ebook_shards': ebook_shards}
    elif scope == 'web':
        captured = {'web': _inspect_web(fs, api, records, routes, checked, checked_extensions,
                                        include_web_profile_upgrades, fence_missing=True)}
    summaries = summarize(records, routes, checked, threshold=threshold, checked_extensions=checked_extensions)
    # Fail closed if the exact shared inputs changed. This is a point-in-time
    # observation only: it cannot fence independent writers or ABA changes.
    _check_inspection_roots(hub, pointer_raw, manifest_raw, reader_pointer, fs, canonical, shards,
                            check_epub=scope != 'web', pinned_generation=generation)
    if captured is not None:
        _check_all_indexes(fs, captured)
    _check_source_heads(api, revisions, 'pinned source revision changed during backlog inspection: ')
    _check_reader_consumers(hub, client, reader_pointer, 'Reader consumer changed during backlog inspection')
    if publication.current(hub)[0] != reader_pointer:
        raise ValueError('Reader pointer changed at final acceptance')
    if generation is None and hub.read_bytes(SEARCH_BUCKET, CURRENT) != pointer_raw:
        raise ValueError('Reader or search pointer changed at final acceptance')
    if generation is not None and hub.read_bytes(
            SEARCH_BUCKET, f'generations/{generation}/manifest.json') != manifest_raw:
        raise ValueError('search manifest changed at final acceptance')
    summary = {'version': 1, 'kind': 'reader-format-backlog',
               'search_generation': search_generation_id,
               'reader_generation': reader_pointer['generation'], 'threshold': threshold,
               'reader_consumers': receipts, 'formats': summaries, 'remote_writes': 0,
               'dispatches': 0, 'publication_ready': False, 'external_writers_verified': False,
               'suppressed_sources_excluded': len(all_records) - len(records),
               'scope': ('published search and pinned Reader projection; exact source content checked for indexed Web only; dependencies may change independently'
                         if scope == 'web' else
                         'published search and pinned Reader projection; exact source content checked for EPUB only'
                         if scope == 'epub' else
                         'published search and pinned Reader projection; exact source content checked for ebook and CHM only'
                         if scope == 'ebook' else
                         'published search and pinned Reader projection; exact source content checked for indexed ebooks, office, images, media, text, web, spreadsheets and static PDFs; '
                         'HTML/Markdown dependencies may change independently and are not checked')}
    details = _epub_backlog_details(epub, summary['search_generation'], summary['reader_generation'])
    if details_out is not None:
        index_digests, indexed_keys = _collect_index_identities(canonical, shards, captured)
        retired = sorted(key for key in indexed_keys if key not in all_records)
        details_out.update(corpus=corpus, source_revisions=revisions, records=all_records, rows=checked,
                           index_digests=index_digests, retired_keys=retired)
    return summary, details


MOVING_OBSERVATIONS = frozenset({
    'search pointer changed during capture',
    'search pointer changed during backlog inspection',
    'search manifest changed during backlog inspection',
    'Reader pointer changed during backlog inspection',
    'EPUB canonical index changed during backlog inspection',
    'EPUB shard index changed during backlog inspection',
    'Reader ebook index changed during backlog inspection',
    'Reader ebook shard changed during backlog inspection',
    'Reader document index changed during backlog inspection',
    'Reader text index changed during backlog inspection',
    'Reader image canonical index changed during backlog inspection',
    'Reader image shard changed during backlog inspection',
    'Reader media canonical index changed during backlog inspection',
    'Reader media shard changed during backlog inspection',
    'Web source index changed during backlog inspection',
    'Reader consumer changed during backlog inspection',
    'Reader or search pointer changed at final acceptance',
})


def observe_stable(observe, *, attempts=3):
    """Restart the whole read-only observation on explicit moving-input evidence."""
    for attempt in range(attempts):
        try:
            return observe()
        except ValueError as error:
            if str(error) not in MOVING_OBSERVATIONS or attempt == attempts - 1:
                raise
            print('Reader observation changed; restarting complete inspection ' + str(attempt + 2), flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--epub-details', required=True, type=Path)
    parser.add_argument('--threshold', type=int, default=10)
    parser.add_argument('--scope', choices=('all', 'ebook', 'web'), default='all')
    args = parser.parse_args(argv)
    if args.output.resolve() == args.epub_details.resolve() or any(
            path.exists() or path.is_symlink() for path in (args.output, args.epub_details)):
        raise ValueError('backlog outputs must be two new distinct paths')
    token = os.environ.get('HF_TOKEN')
    try:
        def observe():
            # Fresh clients prevent caches from an earlier inconsistent pass
            # contributing to the next pass's accepted evidence.
            with httpx.Client(timeout=90, follow_redirects=True) as client:
                return inspect(hub=HubBucketStore(), api=HfApi(token=token),
                               fs=HfFileSystem(token=token, skip_instance_cache=True),
                               client=client, threshold=args.threshold, scope=args.scope,
                               include_profile_upgrades=os.getenv('READER_CHM_PROFILE_REBUILD_ENABLED') == 'true',
                               include_web_profile_upgrades=os.getenv('READER_WEB_PROFILE_REBUILD_ENABLED') == 'true',
                               include_ebook_profile_upgrades=(
                                   os.getenv('READER_EBOOK_PROFILE_REBUILD_ENABLED') == 'true' or
                                   os.getenv('READER_EBOOK_PROFILE_INVENTORY_ENABLED') == 'true'))
        summary, details = observe_stable(observe)
    except Exception as error:
        diagnostic = args.output.with_name(args.output.stem + '-failure.json')
        diagnostic.parent.mkdir(parents=True, exist_ok=True)
        with diagnostic.open('x', encoding='utf8') as stream:
            json.dump({'kind':'reader-backlog-inspection-failure','remote_writes':0,
                       'complete':False,'error_type':type(error).__name__,
                       'reason':str(error) if str(error) in MOVING_OBSERVATIONS else 'inspection rejected; see job log'}, stream)
        raise
    for path, result in ((args.output, summary), (args.epub_details, details)):
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('x', encoding='utf8') as stream:
            json.dump(result, stream, ensure_ascii=False, sort_keys=True, indent=2)
            stream.write('\n')
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
