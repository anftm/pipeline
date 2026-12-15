#!/usr/bin/env python3
"""Compare one BHA parsed commit/tree to the recorded baseline, without writes."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import re

try:
    from . import bha_consumer_sample as sample
    from . import check_bha_revisions as revisions, check_bha_reindex_access as access
except ImportError:
    import bha_consumer_sample as sample
    import check_bha_revisions as revisions
    import check_bha_reindex_access as access


def inspect(token, archive_id: int, state_path: Path, lookup=revisions.archive_identity):
    if not token:
        raise RuntimeError('GH_PAT is required')
    if not 0 <= archive_id <= 31:
        raise ValueError('archive number must be between 0 and 31')
    state = json.loads(state_path.read_bytes())
    if not isinstance(state, dict):
        raise ValueError('invalid parsed revision baseline')
    key = str(archive_id)
    previous = state.get(key)
    if not isinstance(previous, str) or not re.fullmatch(r'[0-9a-f]{40}', previous):
        raise ValueError('parsed revision baseline is missing or malformed')
    observed_key, commit, tree = lookup(token, archive_id)
    if (observed_key != key or not isinstance(commit, str) or not re.fullmatch(r'[0-9a-f]{40}', commit)
            or not isinstance(tree, str) or not re.fullmatch(r'[0-9a-f]{40}', tree)):
        raise ValueError('invalid parsed revision observation')
    return {'version': 1, 'kind': 'bha-parsed-readonly-report', 'archive': archive_id,
            'commit': commit, 'tree': tree, 'baseline_tree': previous,
            'tree_changed': tree != previous, 'remote_writes': 0, 'reindex_requested': False,
            'scope': 'GitHub parsed commit/tree compared to repository state; BHA consumer not checked'}


def _valid_revisions(value, expected):
    if not isinstance(value, dict) or set(value) != expected:
        return False
    return all(isinstance(tree, str) and re.fullmatch(r'[0-9a-f]{40}', tree)
               for tree in value.values())


def _consumer_revisions(read_status, reindex_token, expected):
    status = read_status(reindex_token)
    if (not isinstance(status, dict) or status.get('index_status') != 'ready'
            or status.get('switch_pending') is not False
            or not _valid_revisions(status.get('archive_revisions'), expected)):
        raise ValueError('BHA consumer must be ready with all 32 exact trees')
    return dict(status['archive_revisions'])


def _validate_observations(observed):
    for number, item in enumerate(observed):
        if (not isinstance(item, tuple) or len(item) != 3 or item[0] != str(number)
                or not isinstance(item[1], str) or not re.fullmatch(r'[0-9a-f]{40}', item[1])
                or not isinstance(item[2], str) or not re.fullmatch(r'[0-9a-f]{40}', item[2])):
            raise ValueError('invalid parsed revision observation')


def _archive_rows(observed, state, before):
    return [{'archive': int(key), 'commit': commit, 'tree': tree, 'baseline_tree': state[key],
             'consumer_tree': before[key], 'changed_from_baseline': tree != state[key],
             'consumer_matches_tree': tree == before[key]} for key, commit, tree in observed]


def _differing_archives(expected, trees, reference):
    return [int(key) for key in sorted(expected, key=int) if trees[key] != reference[key]]


def inspect_all(token, reindex_token, state_path: Path, lookup=revisions.archive_identity,
                read_status=access.read_status):
    """Compare all exact parsed trees to a stable authenticated consumer view."""
    if not token or not reindex_token:
        raise RuntimeError('both GitHub and BHA read-only credentials are required')
    state = json.loads(state_path.read_bytes())
    expected = {str(number) for number in range(32)}
    if not _valid_revisions(state, expected):
        raise ValueError('parsed revision baseline must contain all 32 exact trees')
    before = _consumer_revisions(read_status, reindex_token, expected)
    with ThreadPoolExecutor(max_workers=4) as pool:
        observed = list(pool.map(lambda number: lookup(token, number), range(32)))
    _validate_observations(observed)
    after = _consumer_revisions(read_status, reindex_token, expected)
    if after != before:
        raise RuntimeError('BHA consumer revisions changed during inspection')
    trees = {key: tree for key, _, tree in observed}
    rows = _archive_rows(observed, state, before)
    return {'version': 1, 'kind': 'bha-parsed-consumer-readonly-report', 'archives': rows,
            'changed_from_baseline': _differing_archives(expected, trees, state),
            'consumer_differences': _differing_archives(expected, trees, before),
            'consumer_ready_observed_twice': True, 'remote_writes': 0, 'reindex_requested': False,
            'scope': 'GitHub trees and stable reported consumer revisions; loaded bytes and later changes not verified'}


def _validate_arguments(args):
    output = args.output.resolve()
    state = args.state.resolve()
    if output == state or (args.samples is not None and output == args.samples.resolve()):
        raise ValueError('report cannot overwrite its inputs')
    if args.samples is not None and args.archive != 'all':
        raise ValueError('consumer sampling requires the all-archive inspection')


def _validate_sample_config(spec):
    if not isinstance(spec, dict) or set(spec) != {'version', 'samples'} or spec['version'] != 1:
        raise ValueError('invalid BHA sample configuration')


def _load_samples(token, args, report):
    spec = json.loads(args.samples.read_bytes())
    _validate_sample_config(spec)
    observed = sample.observe(token, spec['samples'])
    expected = {row['archive']: (row['commit'], row['tree']) for row in report['archives']}
    if any(expected.get(row['archive']) != (row['commit'], row['tree']) for row in observed['samples']):
        raise RuntimeError('sample revisions differ from the consumer revision observation')
    report['consumer_samples'] = observed


def _parse_archive(parser, value):
    try:
        return int(value)
    except ValueError:
        parser.error('archive must be all or an integer from 0 to 31')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive', required=True, help='one archive number or all')
    parser.add_argument('--state', type=Path, default=Path('state/bha-parsed-revisions.json'))
    parser.add_argument('--samples', type=Path, help='explicit pinned-source sample paths; all mode only')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args(argv)
    _validate_arguments(args)
    token = os.environ.get('GH_PAT') or os.environ.get('GITHUB_TOKEN', '')
    if args.archive == 'all':
        report = inspect_all(token, os.environ.get('BHA_REINDEX_TOKEN', ''), args.state)
        if args.samples is not None:
            _load_samples(token, args, report)
    else:
        archive = _parse_archive(parser, args.archive)
        report = inspect(token, archive, args.state)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
