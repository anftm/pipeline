"""Compare pinned BHA parser inputs to their recorded build baseline.

This is a GET-only diagnostic.  Changed inputs are not built or published and
an ahead/diverged fork is never overwritten. OCR-named upstream cache/patch
branches are existing inputs, not local OCR production.
"""
from __future__ import annotations

import argparse
import json
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

try:
    from . import bha_fork_safe_sync as identity
    from . import build_fork_parsed as parsed
except ImportError:
    import bha_fork_safe_sync as identity
    import build_fork_parsed as parsed


MAX_STATE = 2 * 1024 * 1024


def load_baseline(path: Path) -> dict:
    if path.is_symlink() or not path.is_file() or path.stat().st_size > MAX_STATE:
        raise ValueError('BHA input baseline is missing or oversized')
    value = json.loads(path.read_bytes())
    if (not isinstance(value, dict) or value.get('version') != 1 or not isinstance(value.get('archives'), dict)
            or set(value['archives']) != {str(i) for i in range(32)}):
        raise ValueError('BHA input baseline must contain all 32 archives')
    return value['archives']


def _row(token: str, archive: int, helper: str, baseline: dict) -> dict:
    repo, upstream_info, mirror_info = identity.identities(token, archive)
    mirror = parsed.branch_revisions(token, parsed.MIRROR_OWNER, repo)
    upstream = parsed.branch_revisions(token, parsed.UPSTREAM_OWNER, repo)
    for branch in (*parsed.INPUT_BRANCHES, parsed.PARSED_BRANCH):
        identity._sha(mirror[branch]); identity._sha(upstream[branch])
    snapshot = parsed.source_snapshot(mirror, helper)
    previous = baseline.get(str(archive))
    if not isinstance(previous, dict) or set(previous) != set(snapshot):
        raise ValueError('BHA input baseline lacks an exact source identity')
    for branch in (*parsed.INPUT_BRANCHES, 'helper'):
        identity._sha(previous[branch])
    if not isinstance(previous['patch_layout'], str):
        raise TypeError('BHA patch layout baseline is invalid')
    return {'archive': archive, 'upstream_repository_id': upstream_info['id'], 'mirror_repository_id': mirror_info['id'],
            'mirror_inputs': snapshot, 'upstream_inputs': parsed.source_snapshot(upstream, helper),
            'mirror_parsed': mirror['parsed'], 'upstream_parsed': upstream['parsed'],
            'input_changed': snapshot != previous, 'local_build_needed': parsed.needs_local_build(mirror, upstream),
            'upstream_parsed_equal': mirror['parsed'] == upstream['parsed']}


def _selected_archives(ids) -> list:
    if ids is None:
        return list(range(32))
    if (not isinstance(ids, list) or not ids or len(ids) > 32
            or any(type(number) is not int or not 0 <= number <= 31 for number in ids)
            or len(set(ids)) != len(ids)):
        raise ValueError('BHA archive selection must contain unique numbers 0 through 31')
    return ids


def _observations_changed(first, second, token, helper, helper_lookup) -> bool:
    return first != second or helper_lookup(token, parsed.UPSTREAM_OWNER, 'ocr_helper', 'main') != helper


def _observations_complete(selected, first) -> bool:
    return all(isinstance(row, dict) and row.get('archive') == number
               for number, row in zip(selected, first))


def _archive_ids(rows, field):
    return [row['archive'] for row in rows if row[field]]


def inspect(token: str, baseline_path: Path, *, ids=None, lookup=_row, helper_lookup=parsed.ref_revision) -> dict:
    if not token:
        raise ValueError('existing GitHub credential is required')
    selected = _selected_archives(ids)
    baseline = load_baseline(baseline_path)
    helper = identity._sha(helper_lookup(token, parsed.UPSTREAM_OWNER, 'ocr_helper', 'main'))
    with ThreadPoolExecutor(max_workers=3) as pool:
        first = list(pool.map(lambda number: lookup(token, number, helper, baseline), selected))
    with ThreadPoolExecutor(max_workers=3) as pool:
        second = list(pool.map(lambda number: lookup(token, number, helper, baseline), selected))
    if _observations_changed(first, second, token, helper, helper_lookup):
        raise RuntimeError('BHA source inputs changed during the read-only inspection')
    if not _observations_complete(selected, first):
        raise ValueError('BHA input observations are incomplete')
    return {'version': 1, 'kind': 'bha-input-readonly-report', 'helper_revision': helper, 'archives': first,
            'changed_archives': _archive_ids(first, 'input_changed'),
            'local_build_required': _archive_ids(first, 'local_build_needed'),
            'inputs_observed_twice': True, 'remote_writes': 0, 'build_requested': False, 'publication_ready': False,
            'scope': 'fixed branch identities and baseline only; built parsed bytes and consumer delivery unverified'}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline', type=Path, default=Path('state/bha-parsed-inputs.json'))
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--fail-on-change', action='store_true', help='return nonzero after writing a diagnostic drift report')
    parser.add_argument('--runtime-baseline', action='store_true', help='read verified BHA baseline overlay without writes')
    args = parser.parse_args(argv)
    if args.output.resolve() == args.baseline.resolve() or args.output.exists() or args.output.is_symlink():
        raise ValueError('BHA report must be a new path outside its baseline')
    token = os.environ.get('GH_PAT') or os.environ.get('GITHUB_TOKEN', '')
    if args.runtime_baseline:
        import tempfile
        try:
            from . import bha_upstream_auto as upstream, bha_runtime_baseline as overlays
        except ImportError:
            from scripts import bha_upstream_auto as upstream, bha_runtime_baseline as overlays
        receipts = upstream.Receipts(upstream.S3Store())
        state = receipts.state or {}
        overlay = receipts.read(state['baseline_overlay']) if state.get('baseline_overlay') else overlays.empty()
        trees_path = args.baseline.with_name('bha-parsed-revisions.json')
        inputs, _trees = overlays.apply(json.loads(args.baseline.read_bytes()),
                                        json.loads(trees_path.read_bytes()), overlay)
        with tempfile.TemporaryDirectory(prefix='bha-input-effective-') as directory:
            effective = Path(directory) / 'inputs.json'
            effective.write_text(json.dumps(inputs), encoding='utf-8')
            report = inspect(token, effective)
    else:
        report = inspect(token, args.baseline)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('x', encoding='utf-8') as output:
        json.dump(report, output, ensure_ascii=False, sort_keys=True)
        output.write('\n')
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    return 1 if args.fail_on_change and report['changed_archives'] else 0


if __name__ == '__main__':
    raise SystemExit(main())
