"""Prepare a new converter corpus containing only verified actionable keys.

Run after fetch/source guard and before planning, then move the new file onto
output/search_data.json. Keep state/commits.json intact for the queued worker's
source guard. This subset is converter input, never a publication corpus: the
published manifest and record count are checked against the full capture only.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

try:
    from . import reader_format_backlog as backlog, reader_ordinary_boost as boost
except ImportError:
    import reader_format_backlog as backlog
    import reader_ordinary_boost as boost


def _identities(records):
    # Fetch uses SKIP_SIZES; publication also normalizes retired OCR flags.
    # Neither affects the exact repo/path/extension/revision inventory.
    return {key: {field: value for field, value in record.items() if field != 'bytes'}
            for key, record in records.items()}


def _boosted_prefix(records, extension, limit, budget):
    shards = [[] for _ in range(boost.SHARDS)]
    skipped = 0
    for record in records:
        # Never spend an unverified or oversized slot in a boosted batch.
        # Those sources are left to ordinary runs; there is no byte-cap fallback.
        if not 0 < record['bytes'] <= budget:
            skipped += 1
            continue
        shards[backlog.reader_stream_index.shard_for(record['key'], boost.SHARDS)].append(record)
    # The image worker sorts by bytes then repo/path. Media sorts by
    # extension then repo/path; all these media rows are MP3.
    order = ((lambda row: (row['bytes'], row['repo'], row['path'])) if extension == 'jpg'
             else (lambda row: (row['repo'], row['path'])))
    selected = []
    for rows in shards:
        remaining = budget
        for record in sorted(rows, key=order)[:limit]:
            if record['bytes'] > remaining:
                break
            selected.append(record)
            remaining -= record['bytes']
    if not selected:
        raise ValueError('no actionable sources with a positive pinned size within the boost budget')
    return selected, skipped


def _validate_profile_proof(profile_proof, web, extension, inputs, output, profile_upgrade=False):
    profile_proof = Path(profile_proof)
    ebook = profile_upgrade and extension in {'epub', 'mobi', 'azw3', 'fb2'}
    if (not (web or extension == 'chm' or ebook) or profile_proof.exists() or profile_proof.is_symlink()
            or profile_proof.resolve() in inputs | {output.resolve()}):
        raise ValueError('profile proof requires a new distinct profile output path')
    return profile_proof


def _validate_inputs(extension, generation, search_data, revisions, output,
                     profile_proof, boost_limit, profile_upgrade=False):
    if extension not in backlog.EXTENSIONS:
        raise ValueError('requires one supported Reader extension')
    web = extension in backlog.FAMILIES['web'][0]
    budget = boost.byte_budget(extension, boost_limit) if boost_limit is not None else None
    if budget is not None and profile_proof is not None:
        raise ValueError('ordinary boost cannot request profile work')
    if profile_upgrade and extension not in {'epub', 'mobi', 'azw3', 'fb2'}:
        raise ValueError('ebook profile upgrade requires epub, mobi, azw3 or fb2')
    if profile_upgrade and profile_proof is None:
        raise ValueError('ebook profile upgrade requires --profile-proof')
    if not isinstance(generation, str) or not backlog.SHA.fullmatch(generation):
        raise ValueError('invalid published search generation')
    search_data, revisions, output = Path(search_data), Path(revisions), Path(output)
    inputs = {search_data.resolve(), revisions.resolve()}
    if output.exists() or output.is_symlink() or output.resolve() in inputs:
        raise ValueError('filtered output must be a new distinct path')
    if profile_proof is not None:
        profile_proof = _validate_profile_proof(profile_proof, web, extension, inputs, output, profile_upgrade)
    return search_data, revisions, output, web, budget, profile_proof


def _inspection_scope(extension, web):
    if web:
        return 'web'
    if extension == 'epub':
        return 'epub'
    if extension in {'mobi', 'azw3', 'fb2', 'chm'}:
        return 'ebook'
    return 'all'


def _actionable_states(extension, web, budget, include_web_profile_upgrades, profile_upgrade=False):
    if profile_upgrade:
        return {'profile_outdated'}
    states = {'not_mapped', 'content_changed'}
    family = backlog.EXTENSIONS[extension][0]
    if budget is None and (extension == 'chm' or family == 'media'
                           or web and include_web_profile_upgrades):
        states.add('profile_outdated')
    return states


def _validate_classified_record(row, key, record, web, profile_proof):
    if row.get('key') != key or row.get('source_revision') != record['revision']:
        raise ValueError('classified source differs from pinned record')
    # A reviewed old profile is a separate reason to rebuild, not a
    # source-content change. Web rebuilds require the exact prior route pin.
    if web and row['state'] == 'profile_outdated' and profile_proof is None:
        raise ValueError('web profile rebuilds require --profile-proof')


def _select_actionable_records(records, details, extension, actionable_states,
                               web, profile_proof):
    selected = []
    for key, record in records.items():
        if record['extension'] != extension:
            continue
        row = details['rows'].get(key)
        if (not row or row.get('state') not in actionable_states
                or row.get('recorded_failure') or row.get('pending_shard_checkpoint')):
            continue
        _validate_classified_record(row, key, record, web, profile_proof)
        selected.append(record)
    return selected


def _validate_source_identity(value, request):
    lfs = backlog._lfs_identity(value)
    if value is None or not (lfs or backlog._blob_identity(value)):
        raise ValueError('selected source lacks exact pinned file identity: ' + request[2])
    return lfs


def _validate_pinned_identities(api, selected, details, web, budget, profile_upgrade=False):
    requests = {(row['repo'], row['revision'], row['path']): row for row in selected}
    metadata = backlog._metadata(api, requests)
    for request, record in requests.items():
        value = metadata.get(request)
        lfs = _validate_source_identity(value, request)
        row = details['rows'][record['key']]
        expected = row.get('current_source_sha256') or row.get('previous_source_sha256')
        if ((web or profile_upgrade) and row['state'] == 'profile_outdated'
                and lfs and lfs != expected):
            raise ValueError('profile rebuild differs from pinned source SHA-256: ' + request[2])
        if budget is not None:
            size = backlog._item_field(value, 'size')
            if type(size) is not int or size != record['bytes']:
                raise ValueError('selected source size differs from pinned file metadata: ' + request[2])
    return metadata


def _source_extension_for_key(key):
    if not isinstance(key, str) or key.count('\0') != 1:
        return ''
    name = key.split('\0', 1)[1].rsplit('/', 1)[-1]
    return name.rsplit('.', 1)[-1].lower() if '.' in name else ''


def _family_retired_keys(details, extension):
    family = backlog.FAMILIES[backlog.EXTENSIONS[extension][0]][0]
    wanted = set(family)
    return {key for key in details.get('retired_keys', [])
            if _source_extension_for_key(key) in wanted}


def _relocation_hints(selected, details, metadata, retired_keys):
    """Bind verified LFS identities of moved sources to their old Reader keys."""
    digests = details.get('index_digests', {})
    rows = details.get('rows', {})
    hints = {}
    for record in selected:
        key = record['key']
        if rows.get(key, {}).get('state') != 'not_mapped':
            continue
        value = metadata.get((record['repo'], record['revision'], record['path']))
        if value is None:
            continue
        digest = backlog._lfs_identity(value)
        if not digest:
            continue
        candidates = []
        for old_key, old_digest in digests.items():
            if old_key == key or old_digest != digest:
                continue
            if not isinstance(old_key, str) or old_key.count('\0') != 1:
                continue
            repo, _path = old_key.split('\0', 1)
            if repo != record['repo'] or _source_extension_for_key(old_key) != record['extension']:
                continue
            candidates.append(old_key)
        if candidates:
            candidates.sort(key=lambda old: (old not in retired_keys, old))
            hints[key] = {'source': candidates[0], 'source_sha256': digest}
    return hints


def _validate_inspected_corpus(summary, details, generation, source_revisions, records):
    if summary['search_generation'] != generation:
        raise ValueError('published search generation differs from producer pin')
    if source_revisions != details['source_revisions']:
        raise ValueError('fetched revisions differ from published source revisions')
    if _identities(records) != _identities(details['records']):
        raise ValueError('fetched corpus differs from complete published source inventory')


def _filtered_row(row, key, selected_by_key, budget):
    if budget is None:
        return row
    return [*row[:4], selected_by_key[key]['bytes'], *row[5:]]


def _filtered_payload(payload, records, selected_by_key, budget):
    rows = []
    for key, row in zip(records, payload['rc']):
        if key in selected_by_key:
            rows.append(_filtered_row(row, key, selected_by_key, budget))
    return {**payload, 'rc': rows}


def _profile_proof_rows(details, selected_by_key, web):
    profile_rows = {key: details['rows'][key] for key in selected_by_key
                    if details['rows'][key]['state'] == 'profile_outdated'}
    if web:
        return {key: {field: row['previous_' + field]
                      for field in ('source_sha256', 'object', 'manifest', 'sha256', 'bytes')}
                for key, row in profile_rows.items()}
    return {key: row.get('current_source_sha256') or row['previous_source_sha256']
            for key, row in profile_rows.items()}


def _write_profile_proof(profile_proof, details, selected_by_key, web,
                         generation, summary, extension):
    proof = {'search_generation': generation, 'reader_generation': summary['reader_generation']}
    profile_keys = _profile_proof_rows(details, selected_by_key, web)
    if web:
        proof.update(version=1, extension=extension, profile_keys=profile_keys)
    else:
        proof['profile_keys'] = profile_keys
        proof['previous_profile_keys'] = {
            key: details['rows'][key]['previous_source_sha256'] for key in profile_keys}
    profile_proof.parent.mkdir(parents=True, exist_ok=True)
    with profile_proof.open('x', encoding='utf8') as stream:
        json.dump(proof, stream, ensure_ascii=False, sort_keys=True)
        stream.write('\n')


def _select_failed_records(records, details, extension):
    selected = []
    for key, record in records.items():
        if record['extension'] != extension:
            continue
        row = details['rows'].get(key)
        if not row or row.get('key') != key or row.get('source_revision') != record['revision']:
            continue
        if not (row.get('recorded_failure') or row.get('unsupported_source')
                or row.get('checkpoint_failure')):
            continue
        selected.append(record)
    return selected


def prepare(*, extension, generation, search_data, revisions, output, hub, api, fs, client,
            profile_proof=None, include_profile_upgrades=True, boost_limit=None,
            include_web_profile_upgrades=False, include_ebook_profile_upgrades=False,
            profile_upgrade=False, failed_only=False):
    """Inspect once, validate the full fetch, and write a new compact subset."""
    search_data, revisions, output, web, budget, profile_proof = _validate_inputs(
        extension, generation, search_data, revisions, output, profile_proof, boost_limit, profile_upgrade)
    payload = backlog.search_generation._read_json_file(search_data)
    source_revisions = backlog.search_generation._read_json_file(revisions)
    records = backlog.source_records(payload, source_revisions)
    details = {}
    scope = _inspection_scope(extension, web)
    summary, _epub = backlog.inspect(hub=hub, api=api, fs=fs, client=client,
                                     scope=scope, details_out=details, generation=generation,
                                     include_profile_upgrades=include_profile_upgrades,
                                     include_web_profile_upgrades=web and include_web_profile_upgrades,
                                     include_ebook_profile_upgrades=include_ebook_profile_upgrades)
    _validate_inspected_corpus(summary, details, generation, source_revisions, records)

    if failed_only:
        selected = _select_failed_records(records, details, extension)
    else:
        actionable_states = _actionable_states(extension, web, budget, include_web_profile_upgrades, profile_upgrade)
        selected = _select_actionable_records(records, details, extension, actionable_states,
                                              web, profile_proof)

    if budget is not None:
        # Fetch may omit sizes (MP3) or disagree with the published corpus.
        # Use exactly the sizes the producer will see in its plan artifact.
        selected, skipped = _boosted_prefix([details['records'][row['key']] for row in selected],
                                            extension, boost_limit, budget)
    metadata = _validate_pinned_identities(api, selected, details, web, budget, profile_upgrade)

    selected_by_key = {record['key']: record for record in selected}
    # Preserve dictionaries and row order; never re-encode/split away repositories
    # needed by the full revision guard. source_records preserves decoder order.
    filtered = _filtered_payload(payload, records, selected_by_key, budget)
    retired_keys = _family_retired_keys(details, extension)
    relocations = _relocation_hints(selected, details, metadata, retired_keys)
    if retired_keys:
        filtered['reader_retired_keys'] = sorted(retired_keys)
    if relocations:
        filtered['reader_relocations'] = relocations
    if profile_proof is not None:
        _write_profile_proof(profile_proof, details, selected_by_key, web,
                             generation, summary, extension)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open('x', encoding='utf8') as stream:
        json.dump(filtered, stream, ensure_ascii=False, separators=(',', ':'))
        stream.write('\n')
    return {'version': 1, 'kind': 'reader-format-sources', 'extension': extension,
            'search_generation': generation, 'reader_generation': summary['reader_generation'],
            'output': str(output), 'source_records': len(records), 'selected_records': len(selected),
            'source_revisions': source_revisions, 'remote_writes': 0,
            **({'boost_limit': boost_limit, 'source_byte_budget_per_shard': budget,
                'skipped_unknown_or_oversized': skipped} if budget is not None else {})}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--extension', required=True, choices=sorted(backlog.EXTENSIONS))
    parser.add_argument('--generation', required=True)
    parser.add_argument('--search-data', required=True, type=Path)
    parser.add_argument('--revisions', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--profile-proof', type=Path)
    parser.add_argument('--boost-limit', type=int)
    parser.add_argument('--profile-upgrade', action='store_true')
    parser.add_argument('--failed-only', action='store_true',
                        help='select only sources with a recorded or unsupported failure')
    args = parser.parse_args(argv)
    token = os.environ.get('HF_TOKEN')
    with backlog.httpx.Client(timeout=90, follow_redirects=True) as client:
        result = prepare(**vars(args), hub=backlog.HubBucketStore(), api=backlog.HfApi(token=token),
                         fs=backlog.HfFileSystem(token=token), client=client,
                         include_profile_upgrades=os.getenv('READER_CHM_PROFILE_REBUILD_ENABLED') == 'true',
                         include_web_profile_upgrades=os.getenv('READER_WEB_PROFILE_REBUILD_ENABLED') == 'true',
                         include_ebook_profile_upgrades=os.getenv('READER_EBOOK_PROFILE_REBUILD_ENABLED') == 'true')
    print(json.dumps(result, ensure_ascii=False, sort_keys=True), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
