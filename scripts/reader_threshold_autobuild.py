"""Automatically build bounded Reader conversion shadows at a backlog threshold.

This stage performs no bucket or site mutation. A trigger binds the actual
published source and both Reader consumers, recomputes the backlog, chooses a
small number of genuinely changed or unmapped sources, then downloads and
validates complete converted bytes. It refuses ambiguous source identities.
The separate publication protocol and external-writer coordination remain
necessary; a successful local build is not an ingestion receipt.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import sys

import httpx
from huggingface_hub import HfApi, HfFileSystem

try:
    from . import reader_assets, reader_epub_plan, reader_epub_shadow
    from . import reader_format_backlog as backlog, reader_stream_index, search_snapshot
    from .reader_bucket_store import HubBucketStore
except ImportError:
    import reader_assets
    import reader_epub_plan
    import reader_epub_shadow
    import reader_format_backlog as backlog
    import reader_stream_index
    import search_snapshot
    from reader_bucket_store import HubBucketStore


MAX_BATCH = 3
MAX_SOURCE_BYTES = 16 * 1024 * 1024
PRODUCTION_THRESHOLD = 10
SUPPORTED = {'epub', 'jpg', 'mp3'}


def _validate_read_only_summary(summary):
    if (not isinstance(summary, dict) or summary.get('version') != 1
            or summary.get('kind') != 'reader-format-backlog'
            or type(summary.get('threshold')) is not int or summary['threshold'] != PRODUCTION_THRESHOLD
            or summary.get('remote_writes') != 0 or summary.get('dispatches') != 0
            or summary.get('publication_ready') is not False or summary.get('external_writers_verified') is not False
            or not isinstance(summary.get('formats'), list)):
        raise ValueError('invalid read-only Reader backlog summary')


def _validate_reader_identities(summary):
    receipts = summary.get('reader_consumers')
    generation = summary.get('reader_generation')
    import re
    if (not isinstance(generation, str) or not re.fullmatch(r'[0-9a-f]{64}', generation)
            or not isinstance(summary.get('search_generation'), str)
            or not re.fullmatch(r'[0-9a-f]{64}', summary['search_generation'])):
        raise ValueError('Reader/search generations are not exact identities')
    if (not isinstance(receipts, dict) or set(receipts) != {'pages', 'hf'}
            or any(not isinstance(receipts[s], dict) or receipts[s].get('projection_verified') is not True
                   or receipts[s].get('generation') != generation for s in ('pages', 'hf'))):
        raise ValueError('both Reader consumers must match the observed generation')


def _index_format_rows(formats):
    rows = {}
    for row in formats:
        if not isinstance(row, dict) or not isinstance(row.get('extension'), str) or row['extension'] in rows:
            raise ValueError('invalid or duplicate format summary')
        rows[row['extension']] = row
    if not SUPPORTED <= rows.keys():
        raise ValueError('required Reader format summaries are missing')
    return rows


def _validate_format_row(row, extension):
    values = (row.get('not_mapped'), row.get('source_content_changed'),
              row.get('profile_outdated'), row.get('definite_backlog'))
    if (any(type(v) is not int or v < 0 for v in values)
            or sum(values[:3]) != values[3]
            or row.get('threshold_exceeded') is not (values[3] >= PRODUCTION_THRESHOLD)):
        raise ValueError('Reader backlog threshold identity differs')
    if (row.get('extension') != extension
            or row.get('family') != {'epub': 'ebook', 'jpg': 'image', 'mp3': 'media'}[extension]):
        raise ValueError('Reader format classification differs')
    # Media profile backlog is native-extension output that needs a forced
    # browser-friendly transcode (for example, large native MP3). Keep it as a
    # valid production backlog signal; local shadow selection skips any row
    # with profile_outdated because it cannot publish profile upgrades.


def decision(summary):
    _validate_read_only_summary(summary)
    _validate_reader_identities(summary)
    rows = _index_format_rows(summary['formats'])
    result = []
    for extension in sorted(SUPPORTED):
        row = rows[extension]
        _validate_format_row(row, extension)
        if not row['threshold_exceeded'] or row['profile_outdated']:
            continue
        if (row.get('all_source_identities_checked') is True
                and row.get('conversion_dependencies_checked') is True
                and row.get('source_identity_unknown') == 0
                and row.get('pending_shard_checkpoint') == 0
                and row.get('recorded_failure_current') == 0):
            result.append(extension)
    return result


def _validated_production_rows(summary, daily):
    decision(summary)
    rows = daily.validate_summary({**summary, 'threshold': daily.THRESHOLD})
    if any(type(row.get('threshold_exceeded')) is not bool
           or row['threshold_exceeded'] != (row['definite_backlog'] >= PRODUCTION_THRESHOLD)
           for ext, row in rows.items() if ext not in {'pdf', 'djvu'}):
        raise ValueError('Reader production threshold identity differs')
    return rows


def _production_workflow(row, daily_row, daily):
    if daily_row['family'] == 'web' and daily_row['profile_outdated']:
        return daily.PUBLISH
    return row['workflow']


def production_formats(summary):
    """Report formats owned by the production controller, without dispatching."""
    try:
        from . import reader_format_daily as daily
    except ImportError:
        import reader_format_daily as daily
    # The daily controller uses threshold 1; this reporting view only describes
    # formats that reached the original threshold. Never mutate the input report.
    try:
        rows = _validated_production_rows(summary, daily)
        plan = daily.plan({**summary, 'threshold': daily.THRESHOLD})
    except (TypeError, ValueError):
        # An incomplete inventory cannot prove production eligibility.
        return {}
    return {ext: {'workflow': _production_workflow(row, rows[ext], daily),
                  'completion_scope': row['completion_scope'], 'warnings': row['warnings']}
            for ext, row in plan['formats'].items()
            if (ext not in SUPPORTED or rows[ext]['profile_outdated'] > 0)
            and row['state'] == 'triggered' and rows[ext]['threshold_exceeded']}


def _eligible_formats(summary):
    return set(decision(summary)) | set(production_formats(summary))


def blocked(summary):
    """Keep unsafe/unsupported formats visible; distinguish production ownership."""
    eligible = _eligible_formats(summary)
    return sorted(row['extension'] for row in summary['formats']
                  if row.get('threshold_exceeded') is True and row['extension'] not in eligible)


def _profile_upgrade_deferred(row):
    if (not isinstance(row, dict) or row.get('family') != 'ebook'
            or row.get('threshold_exceeded') is not True
            or type(row.get('profile_outdated')) is not int or row['profile_outdated'] <= 0):
        return False
    return (row.get('all_source_identities_checked') is True
            and row.get('conversion_dependencies_checked') is True
            and row.get('source_identity_unknown') == 0
            and row.get('pending_shard_checkpoint') == 0
            and row.get('recorded_failure_current') == 0)


def policy_deferred_formats(summary):
    """Blocked ebook formats deferred to reviewed serial profile publication."""
    eligible = _eligible_formats(summary)
    return sorted(row['extension'] for row in summary['formats']
                  if row.get('threshold_exceeded') is True and row['extension'] not in eligible
                  and _profile_upgrade_deferred(row))


def _read_json_file(path):
    if path.is_symlink() or not path.is_file() or not 0 < path.stat().st_size <= 16 * 1024 * 1024:
        raise ValueError('backlog report must be a bounded ordinary file')
    value = json.loads(path.read_bytes())
    if not isinstance(value, dict):
        raise ValueError('backlog report must be a JSON object')
    return value


def write_decision(summary, output):
    if output.exists() or output.is_symlink():
        raise ValueError('threshold decision output must not exist')
    formats = decision(summary)
    result = {'version': 1, 'kind': 'reader-threshold-local-build-decision',
              'search_generation': summary['search_generation'], 'reader_generation': summary['reader_generation'],
              'summary_sha256': hashlib.sha256(search_snapshot.canonical(summary)).hexdigest(),
              'threshold': PRODUCTION_THRESHOLD, 'formats': formats, 'blocked_formats': blocked(summary),
              'policy_deferred_formats': policy_deferred_formats(summary),
              'production_formats': production_formats(summary),
              'completion_scope': 'local shadows only; production formats require independent controller acceptance',
              'max_sources_per_format': MAX_BATCH, 'remote_writes': 0, 'publication_ready': False}
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open('x', encoding='utf8') as stream:
        json.dump(result, stream, ensure_ascii=False, sort_keys=True, indent=2);stream.write('\n')
    return result


def _file_info(value):
    if value is None:
        return None
    path = backlog._item_field(value, 'path')
    size = backlog._item_field(value, 'size')
    if not isinstance(path, str) or type(size) is not int or not 0 < size <= MAX_SOURCE_BYTES:
        return None
    lfs = backlog._lfs_identity(value)
    blob = backlog._blob_identity(value)
    if not lfs and not blob:
        return None
    return {'path': path, 'bytes': size, 'proof': 'lfs-sha256' if lfs else 'git-blob',
            'identity': lfs or blob}


def _validate_unmapped_selection(extension, start, window, limit, include_content_aliases):
    if extension not in {'jpg', 'mp3'}:
        raise ValueError('unsupported missing-only conversion format')
    if type(include_content_aliases) is not bool:
        raise ValueError('content alias selection must be explicit')
    if (type(start) is not int or not 0 <= start <= 1_000_000
            or type(window) is not int or not 1 <= window <= 100
            or type(limit) is not int or not 1 <= limit <= 100):
        raise ValueError('invalid missing-only candidate window')


def _format_index_keys(index, duplicate_message):
    occupied = set()
    for field in ('files', 'failures'):
        keys = [entry['key'] for entry in index.get(field, [])]
        if len(keys) != len(set(keys)):
            raise ValueError(duplicate_message)
        occupied.update(keys)
    return occupied


def _canonical_format_keys(canonical, expected_kind):
    if not isinstance(canonical, dict) or canonical.get('version') != 1 or canonical.get('kind') != expected_kind:
        raise ValueError('canonical format index is unavailable')
    reader_stream_index.validate_index(canonical, 'format canonical')
    return _format_index_keys(canonical, 'duplicate canonical format source')


def _shard_format_keys(shards, expected_kind):
    if not isinstance(shards, dict) or set(shards) != set(range(8)):
        raise ValueError('all eight format shards must be observed')
    occupied = set()
    for number, value in shards.items():
        if not value:
            continue
        if value.get('version') != 1 or value.get('kind') != expected_kind:
            raise ValueError('invalid format shard')
        reader_stream_index.validate_index(value, 'format shard')
        # Historical media shards may contain foreign old copies. A key found
        # anywhere is conservatively excluded, even if it belongs elsewhere.
        occupied.update(_format_index_keys(value, 'duplicate format shard source'))
    return occupied


def _unmapped_candidates(extension, records, routes, occupied):
    candidates = [item for item in records.values() if item['extension'] == extension
                  and item['key'] not in routes and item['key'] not in occupied]
    candidates.sort(key=lambda item: (item['bytes'] <= 0, item['bytes'], item['repo'], item['path']))
    return candidates


def _select_verified_sources(examined, metadata, limit, include_content_aliases):
    selected = []
    object_keys = set()
    for item in examined:
        info = _file_info(metadata.get((item['repo'], item['revision'], item['path'])))
        if info is None or info['path'] != item['path']:
            continue
        identity = (info['proof'], info['identity'])
        # A content digest may be shared, but it does not establish that all
        # distinct source paths already have Reader routes. The legacy monitor
        # keeps its small content-deduplicated shadow; explicit bounded batch
        # callers can instead retain a separate receipt for every source key.
        if identity in object_keys and not include_content_aliases:
            continue
        object_keys.add(identity)
        selected.append({**item, 'source_bytes': info['bytes'], 'source_proof': info['proof'],
                         'source_identity': info['identity'], 'shard': reader_stream_index.shard_for(item['key'], 8)})
        if len(selected) == limit:
            break
    return selected


def select_unmapped(extension, records, routes, canonical, shards, api, *, start=0, window=100, limit=MAX_BATCH,
                    include_content_aliases=False):
    """Pick exact missing JPG/MP3 sources; ignore old revision churn."""
    _validate_unmapped_selection(extension, start, window, limit, include_content_aliases)
    expected_kind = 'image-stream-index' if extension == 'jpg' else 'media-stream-index'
    occupied = _canonical_format_keys(canonical, expected_kind)
    occupied.update(_shard_format_keys(shards, expected_kind))
    candidates = _unmapped_candidates(extension, records, routes, occupied)
    # Bound metadata work and downloads while leaving unverified candidates in
    # the backlog. Missing/oversized/non-content identities are not selected.
    examined = candidates[start:start + window]
    requested = {(item['repo'], item['revision'], item['path']) for item in examined}
    metadata = backlog._metadata(api, requested)
    selected = _select_verified_sources(examined, metadata, limit, include_content_aliases)
    if not selected:
        raise ValueError('no bounded unmapped source has a verified exact identity')
    return selected


def _source_digest(path, expected):
    if path.is_symlink() or not path.is_file() or path.stat().st_size != expected['source_bytes']:
        raise ValueError('local source does not match pinned size')
    sha = hashlib.sha256();git = hashlib.sha1(f"blob {path.stat().st_size}\0".encode())
    with path.open('rb') as stream:
        while chunk := stream.read(1024 * 1024):
            sha.update(chunk);git.update(chunk)
    if expected.get('source_proof') not in {'lfs-sha256', 'git-blob'}:
        raise ValueError('unknown source identity proof')
    value = sha.hexdigest() if expected['source_proof'] == 'lfs-sha256' else git.hexdigest()
    if value != expected['source_identity']:
        raise ValueError('downloaded source differs from its pinned content identity')
    return sha.hexdigest()


def _converted_file(path):
    if path.is_symlink() or not path.is_file() or not 0 < path.stat().st_size <= MAX_SOURCE_BYTES:
        raise ValueError('converted output missing or exceeds bounds')
    data = path.read_bytes()
    return {'bytes': len(data), 'sha256': hashlib.sha256(data).hexdigest()}


def _parser_environment():
    env = {key: os.environ[key] for key in ('PATH', 'HOME', 'LANG', 'LC_ALL', 'TMPDIR') if key in os.environ}
    env['PYTHONHASHSEED'] = '0'
    return env


def convert_local(source, target, extension):
    """Use a token-free bounded subprocess for untrusted JPG or MP3 bytes."""
    import subprocess
    if extension not in {'jpg', 'mp3'}:
        raise ValueError('unsupported local shadow converter')
    subprocess.run([sys.executable, '-B', str(Path(__file__).resolve()), '--_convert', extension,
                    str(source), str(target)], env=_parser_environment(), check=True, timeout=240)


def _convert_child(extension, source, target):
    import resource
    import shutil
    resource.setrlimit(resource.RLIMIT_FSIZE, (MAX_SOURCE_BYTES, MAX_SOURCE_BYTES))
    resource.setrlimit(resource.RLIMIT_CPU, (180, 181))
    resource.setrlimit(resource.RLIMIT_AS, (3 * 1024**3, 3 * 1024**3))
    if extension == 'jpg':
        from PIL import Image, ImageFile
        Image.MAX_IMAGE_PIXELS = 100_000_000
        ImageFile.LOAD_TRUNCATED_IMAGES = False
        with Image.open(source) as image:
            if image.format not in {'JPEG', 'MPO'} or not 0 < image.width <= 16000 or not 0 < image.height <= 16000:
                raise ValueError('source is not a bounded JPEG')
            converted = image.convert('RGB')
            try:
                if max(converted.size) > 8192:
                    scale = 8192 / max(converted.size)
                    resized = converted.resize((max(1, round(converted.width * scale)),
                                                max(1, round(converted.height * scale))), Image.Resampling.LANCZOS)
                    converted.close();converted = resized
                converted.save(target, 'WEBP', quality=85, method=6)
            finally:
                converted.close()
        with Image.open(target) as verified:
            verified.verify()
    elif extension == 'mp3':
        try:
            from . import convert_reader_assets as converter
        except ImportError:
            import convert_reader_assets as converter
        if not converter.browser_native_media(source, 'mp3', 'audio'):
            raise ValueError('MP3 source is not browser-native; transcoding requires the media workflow')
        converter.validate_native_media_output(source, 'audio')
        shutil.copyfile(source, target)
        converter.validate_native_media_output(target, 'audio')
    else:
        raise ValueError('unsupported local shadow converter')


def _index_paths(extension):
    if extension == 'jpg':
        return 'pages/image/index-v2.json', 'pages/image/index-v2-{number:02d}.json'
    if extension == 'mp3':
        return 'media/audio/index.json', 'media/audio/index-{number:02d}.json'
    raise ValueError('unsupported missing-only format')


def _verify_consumer_projection(hub, client, pointer, message):
    for surface in ('pages', 'hf'):
        receipt = backlog.publication.observe_consumer(hub, surface, client)
        if receipt.get('generation') != pointer['generation'] or receipt.get('projection_verified') is not True:
            raise ValueError(message)


def _selection_arguments(start, window, limit, include_content_aliases):
    selection_args = {} if (start, window, limit) == (0, 100, MAX_BATCH) else {'start':start, 'window':window, 'limit':limit}
    if type(include_content_aliases) is not bool:
        raise ValueError('content alias selection must be explicit')
    if include_content_aliases:
        selection_args = {'start':start, 'window':window, 'limit':limit, 'include_content_aliases':True}
    return selection_args


def _verify_source_heads(api, revisions):
    for repo, expected in sorted(revisions.items()):
        info = backlog.retry_read(lambda: api.repo_info(repo, repo_type='dataset', timeout=30))
        if getattr(info, 'sha', None) != expected:
            raise ValueError('source head changed during shadow selection')


def _verify_root_identity(hub, fs, pointer, search_raw, canonical_path, canonical):
    if (backlog.publication.current(hub)[0] != pointer
            or hub.read_bytes(backlog.SEARCH_BUCKET, backlog.CURRENT) != search_raw
            or backlog.matrix.read_json(fs, backlog.READER_BUCKET, canonical_path) != canonical):
        raise ValueError('Reader/search root changed during shadow selection')


def _verify_shard_identity(fs, shard_template, shards):
    if any(backlog.matrix.read_json(fs, backlog.READER_BUCKET, shard_template.format(number=i)) != snapshot
           for i, snapshot in shards.items()):
        raise ValueError('Reader format shard changed during shadow selection')


def _shadow_plan_result(extension, pointer, search_raw, canonical, shards, selected, selection_args,
                        start, window, limit, include_content_aliases):
    result = {'version': 1, 'kind': 'reader-unmapped-shadow-plan', 'extension': extension,
              'search_generation': backlog.search_publication_pointer.decode_pointer(search_raw)['desired'],
              'reader_generation': pointer['generation'],
              'canonical_index_sha256': hashlib.sha256(search_snapshot.canonical(canonical)).hexdigest(),
              'shard_indexes_sha256': {str(i): hashlib.sha256(search_snapshot.canonical(x)).hexdigest() for i,x in shards.items()},
              'sources': selected, 'remote_writes': 0, 'publication_ready': False}
    if selection_args:
        result['selection_window'] = {'start':start, 'window':window, 'limit':limit}
    if include_content_aliases:
        result['selection_mode'] = 'source-keys-include-content-aliases-v1'
    return result


def inspect_unmapped(extension, *, hub, api, fs, client, start=0, window=100, limit=MAX_BATCH,
                     include_content_aliases=False):
    pointer, catalog = backlog.publication.current(hub)
    if not pointer or not catalog.get('base_sidecar'):
        raise ValueError('Reader v3 pointer or pinned base is missing')
    base = backlog.publication.pinned_base(hub, catalog, {})
    routes = backlog.publication.project_sidecar(base, catalog)['f']
    _verify_consumer_projection(hub, client, pointer,
                                'Reader site is not on the exact pinned projection')
    search_raw, _manifest, corpus, revisions, _ = backlog.capture_search(hub)
    records = backlog.source_records(corpus, revisions)
    canonical_path, shard_template = _index_paths(extension)
    canonical = backlog.matrix.read_json(fs, backlog.READER_BUCKET, canonical_path)
    shards = {i: backlog.matrix.read_json(fs, backlog.READER_BUCKET, shard_template.format(number=i)) for i in range(8)}
    selection_args = _selection_arguments(start, window, limit, include_content_aliases)
    selected = select_unmapped(extension, records, routes, canonical, shards, api, **selection_args)
    _verify_source_heads(api, revisions)
    _verify_consumer_projection(hub, client, pointer, 'Reader site changed during shadow selection')
    _verify_root_identity(hub, fs, pointer, search_raw, canonical_path, canonical)
    _verify_shard_identity(fs, shard_template, shards)
    return _shadow_plan_result(extension, pointer, search_raw, canonical, shards, selected,
                               selection_args, start, window, limit, include_content_aliases)


def build_unmapped(plan, output, *, token, fetch=reader_epub_shadow.download, convert=convert_local):
    if output.exists() or output.is_symlink():
        raise ValueError('local conversion output already exists')
    if plan.get('extension') not in {'jpg', 'mp3'} or not 1 <= len(plan.get('sources', [])) <= MAX_BATCH:
        raise ValueError('invalid bounded local conversion plan')
    output.mkdir(parents=True, mode=0o700)
    results = []
    for number, row in enumerate(plan['sources']):
        work = output / str(number);work.mkdir()
        source = work / ('source.' + plan['extension'])
        fetch(reader_assets.source_url(row['repo'], row['revision'], row['path']), source, token)
        digest = _source_digest(source, row)
        target = work / ('document.webp' if plan['extension'] == 'jpg' else 'audio.mp3')
        convert(source, target, plan['extension'])
        result = _converted_file(target)
        if plan['extension'] == 'mp3' and result['sha256'] != digest:
            raise ValueError('native MP3 shadow differs from its source bytes')
        results.append({'key': row['key'], 'revision': row['revision'], 'source_sha256': digest,
                        'source_bytes': row['source_bytes'], 'output': result, 'mode': plan['extension']})
    return {'version': 1, 'kind': 'reader-unmapped-local-shadow', 'extension': plan['extension'],
            'search_generation': plan['search_generation'], 'reader_generation': plan['reader_generation'],
            'plan_sha256': hashlib.sha256(search_snapshot.canonical(plan)).hexdigest(),
            'sources': results, 'remote_writes': 0, 'index_written': False,
            'publication_ready': False, 'external_writers_verified': False}


def build_epub(output, *, token, hub, api, fs, client):
    # Select the first shard with a qualifying exact source. Every inspect is
    # fresh; unchanged EPUB sources are never converted merely for a revision.
    operation = secrets.token_hex(16)
    for shard in range(8):
        try:
            plan = reader_epub_plan.inspect(hub=hub, api=api, fs=fs, client=client,
                                            shard=shard, operation=operation)
            break
        except ValueError as error:
            if str(error) != 'requested EPUB shard has no eligible exact sources':
                raise
    else:
        raise ValueError('EPUB threshold exceeded but no exact candidate exists')
    # Bound downloaded source sizes before launching the legacy EPUB parser.
    requested = {(row['repo'], row['source_revision'], row['path']) for row in plan['sources']}
    infos = backlog._metadata(api, requested)
    for row in plan['sources']:
        info = _file_info(infos.get((row['repo'], row['source_revision'], row['path'])))
        if info is None:
            raise ValueError('selected EPUB source is too large or lacks a pinned content identity')
    report = reader_epub_shadow.build(plan, output, token=token)
    preview = reader_epub_shadow.staging_plan(plan, report, output)
    current = reader_epub_plan.inspect(hub=hub, api=api, fs=fs, client=client,
                                       shard=shard, operation=operation)
    if current != plan:
        raise ValueError('EPUB exact plan changed during local conversion')
    return {'version': 1, 'kind': 'reader-threshold-epub-local-shadow', 'extension': 'epub',
            'search_generation': plan['search_generation'], 'reader_generation': plan['reader_generation'],
            'plan_sha256': plan['plan_sha256'], 'staging_sha256': preview['staging_sha256'],
            'sources': report['sources'], 'remote_writes': 0, 'index_written': False,
            'publication_ready': False, 'external_writers_verified': False}



def _validate_policy_deferred(decision_value, deferred):
    if not isinstance(deferred, list):
        raise ValueError('invalid threshold completion decision')
    for ext in deferred:
        if not isinstance(ext, str) or ext not in decision_value['blocked_formats']:
            raise ValueError('invalid threshold completion decision')
    if len(set(deferred)) != len(deferred):
        raise ValueError('invalid threshold completion decision')


def _validate_completion_decision(decision_value):
    if (not isinstance(decision_value, dict) or decision_value.get('kind') != 'reader-threshold-local-build-decision'
            or not isinstance(decision_value.get('formats'), list)
            or not isinstance(decision_value.get('blocked_formats'), list)):
        raise ValueError('invalid threshold completion decision')
    deferred = decision_value.get('policy_deferred_formats', [])
    _validate_policy_deferred(decision_value, deferred)
    return deferred


def _missing_conversion_reports(formats, output):
    missing = []
    for extension in formats:
        report = output / extension / 'report.json'
        try:
            value = _read_json_file(report)
            if (value.get('extension') != extension or value.get('remote_writes') != 0
                    or value.get('publication_ready') is not False or not value.get('sources')):
                raise ValueError('incomplete local conversion')
        except (OSError, ValueError, json.JSONDecodeError):
            missing.append(extension)
    return missing


def verify_completion(decision_value, output, *, allow_policy_deferred=False):
    deferred = _validate_completion_decision(decision_value)
    allowed = set(deferred) if allow_policy_deferred else set()
    blocked_formats = [ext for ext in decision_value['blocked_formats'] if ext not in allowed]
    missing = _missing_conversion_reports(decision_value['formats'], output)
    if missing or blocked_formats:
        raise ValueError('threshold candidates need attention: missing=' + ','.join(missing)
                         + ' blocked=' + ','.join(blocked_formats))


def _build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    decide = sub.add_parser('decide');decide.add_argument('--summary', type=Path, required=True);decide.add_argument('--output', type=Path, required=True)
    verify = sub.add_parser('verify');verify.add_argument('--decision', type=Path, required=True);verify.add_argument('--output', type=Path, required=True);verify.add_argument('--allow-policy-deferred-profile-upgrades', action='store_true')
    build = sub.add_parser('build');build.add_argument('--extension', choices=sorted(SUPPORTED), required=True)
    build.add_argument('--summary', type=Path, required=True);build.add_argument('--output', type=Path, required=True)
    return parser


def _run_verify(args):
    verify_completion(_read_json_file(args.decision), args.output,
                      allow_policy_deferred=args.allow_policy_deferred_profile_upgrades)
    print(json.dumps({'kind': 'reader-threshold-local-builds-verified', 'remote_writes': 0, 'publication_ready': False}))
    return 0


def _run_local_shadow(args, current, token, hub, api, fs, client):
    if args.extension == 'epub':
        result = build_epub(args.output, token=token, hub=hub, api=api, fs=fs, client=client)
        if (result['search_generation'] != current['search_generation']
                or result['reader_generation'] != current['reader_generation']):
            raise ValueError('Reader generation changed during EPUB build')
        return result
    plan = inspect_unmapped(args.extension, hub=hub, api=api, fs=fs, client=client)
    if (plan['search_generation'] != current['search_generation']
            or plan['reader_generation'] != current['reader_generation']):
        raise ValueError('Reader source generations changed before build')
    result = build_unmapped(plan, args.output, token=token)
    later = inspect_unmapped(args.extension, hub=hub, api=api, fs=fs, client=client)
    if later != plan:
        raise ValueError('Reader source or index changed during local build')
    return result


def _run_build(args, initial):
    if args.output.exists() or args.output.is_symlink():
        raise ValueError('local conversion output already exists')
    if args.extension not in decision(initial):
        raise ValueError('requested format is not an eligible threshold candidate')
    token = os.environ.get('HF_TOKEN');hub = HubBucketStore();api = HfApi(token=token);fs = HfFileSystem(token=token)
    with httpx.Client(timeout=90, follow_redirects=True) as client:
        # Never trust a workflow artifact as fresh evidence or authorization.
        current, _details = backlog.inspect(hub=hub, api=api, fs=fs, client=client,
                                            include_ebook_profile_upgrades=True)
        if (args.extension not in decision(current) or current['search_generation'] != initial['search_generation']
                or current['reader_generation'] != initial['reader_generation']):
            raise ValueError('Reader backlog changed before local conversion')
        result = _run_local_shadow(args, current, token, hub, api, fs, client)
    report = args.output / 'report.json'
    with report.open('x', encoding='utf8') as stream:
        json.dump(result, stream, ensure_ascii=False, sort_keys=True, indent=2);stream.write('\n')
    return result


def main(argv=None):
    args = _build_parser().parse_args(argv)
    if args.command == 'verify':
        return _run_verify(args)
    initial = _read_json_file(args.summary)
    if args.command == 'decide':
        result = write_decision(initial, args.output)
    else:
        result = _run_build(args, initial)
    print(json.dumps({'kind': result['kind'], 'formats': result.get('formats'),
                      'extension': result.get('extension'), 'remote_writes': 0,
                      'publication_ready': False}, ensure_ascii=False, sort_keys=True), flush=True)
    return 0


if __name__ == '__main__':
    if len(sys.argv) == 5 and sys.argv[1] == '--_convert':
        _convert_child(sys.argv[2], Path(sys.argv[3]), Path(sys.argv[4]))
    else:
        raise SystemExit(main())
