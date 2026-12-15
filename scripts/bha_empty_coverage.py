"""Pinned empty targets for normal BHA index delivery, including reconciliation."""
try:
    from . import bha_empty_archive_proof as proof
except ImportError:
    import bha_empty_archive_proof as proof


def source(archive, commit, tree, github_token, *, fetch=proof.read_json):
    if (type(archive) is not int or not 0 <= archive <= 31
            or not isinstance(commit, str) or not proof.SHA.fullmatch(commit)
            or not isinstance(tree, str) or not proof.SHA.fullmatch(tree)):
        raise ValueError('invalid empty target identity')
    base = f'https://api.github.com/repos/{proof.revisions.OWNER}/banned-historical-archives{archive}/git'
    value = fetch(base + '/commits/' + commit, github_token, proof.MAX_PROOF)
    if value.get('sha') != commit or value.get('tree', {}).get('sha') != tree:
        raise ValueError('empty target commit/tree binding differs')
    inventory = proof.empty_tree(fetch(base + '/trees/' + tree + '?recursive=1', github_token, proof.MAX_TREE), tree)
    return {'archive': archive, 'commit': commit, **inventory}


def _source_target_matches(row, archive, key, commits, trees, archives):
    return (type(archive) is int and key in commits and archive not in archives
            and row.get('commit') == commits[key] and row.get('tree') == trees[key])


def _source_counts_match(row):
    return (type(row.get('article_json_files')) is int and row['article_json_files'] == 0
            and type(row.get('tag_files')) is int and row['tag_files'] == 0
            and type(row.get('entries')) is int and row['entries'] >= 0
            and type(row.get('metadata_files')) is int and 0 <= row['metadata_files'] <= row['entries'])


def _source_inventory_matches(row):
    return (isinstance(row.get('inventory_sha256'), str)
            and proof.SHA256.fullmatch(row['inventory_sha256']))


def validate_sources(rows, commits, trees):
    if not isinstance(rows, list) or len(rows) > 32:
        raise ValueError('invalid empty source proofs')
    archives = set()
    for row in rows:
        if not isinstance(row, dict):raise ValueError('invalid empty source proof')
        archive = row.get('archive');key = str(archive)
        if (not _source_target_matches(row, archive, key, commits, trees, archives)
                or not _source_counts_match(row) or not _source_inventory_matches(row)):
            raise ValueError('empty source proof does not bind exact target')
        archives.add(archive)
    return archives


def _serving_target_matches(row, serving, trees, fingerprint):
    return (isinstance(serving, dict) and serving.get('kind') == 'bha-archive-cardinality'
            and type(serving.get('archive')) is int and serving['archive'] == row['archive']
            and serving.get('archive_revisions') == trees and serving.get('build_fingerprint') == fingerprint
            and serving.get('all_counts_equal') is True
            and type(serving.get('remote_writes')) is int and serving['remote_writes'] == 0)


def _serving_counts_match(serving):
    counts = serving.get('counts')
    return (isinstance(counts, dict)
            and set(counts) == {'elasticsearch','docs','facets'}
            and not any(type(v) is not int or v != 0 for v in counts.values()))


def validate_serving(rows, commits, trees, fingerprint):
    archives = validate_sources(rows, commits, trees)
    for row in rows:
        serving = row.get('serving')
        if not _serving_target_matches(row, serving, trees, fingerprint) or not _serving_counts_match(serving):
            raise ValueError('empty serving proof differs from exact ready target')
    return archives


def observe(record, archives, github_token, admin_token, *, fetch=proof.read_json, status=proof.access.read_status):
    before = proof.status_identity(status(admin_token))
    if before['archive_revisions'] != record['archive_revisions']:
        raise ValueError('empty archive target is not serving')
    rows = []
    for archive in archives:
        key = str(archive)
        row = source(archive, record['archive_commits'][key], record['archive_revisions'][key], github_token, fetch=fetch)
        row['serving'] = fetch(proof.BASE + '/api/reindex/archive/' + key, admin_token, proof.MAX_PROOF)
        rows.append(row)
    validate_serving(rows, record['archive_commits'], record['archive_revisions'], before['build_fingerprint'])
    if proof.status_identity(status(admin_token)) != before:
        raise ValueError('empty archive serving state changed')
    return rows
