"""Bounded BHA upstream normalization and publication, one archive per invocation.

Inspect is read-only. Auto uses BHA-owned CAS receipts before branch writes;
unknown writes are observed, never replayed. Only main/config fast-forwards are
eligible. Existing local corrections are retained; helper/OCR input changes
require separate review. Changed regular inputs are
rebuilt through the pinned parser instead of replacing parsed with upstream.
After verified index/snapshot acceptance, a durable baseline overlay is adopted
without rewriting Pipeline main.
The handoff contains the full candidate pair and publication.json; validate its
BHA content address before feeding publication.json and its SHA-256 to the
existing baseline publisher. The manual baseline workflow's older provenance
allowlist does not accept this workflow's artifacts automatically.

Deploy with the maintain-archive-forks workflow concurrency group. CAS protects
cooperating callers, not external writers. No workflow artifact is a lock.
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import uuid

from . import bha_build_plan as planning, bha_fork_safe_sync as sync
from . import bha_input_monitor as monitor, bha_parsed_publish as publication
from . import bha_parsed_baseline as baseline, bha_reindex_journal as journal
from . import bha_reindex_run as delivery, build_fork_parsed as builder
from . import check_bha_reindex_access as access, search_snapshot, bha_runtime_baseline as overlays
from .reader_page_cas import strong_etag

ROOT = 'bha-upstream-auto/'
HEAD = ROOT + 'head.json'
MAX_JSON = 4 * 1024 * 1024
REGULAR = ('main', 'config')
STAGES = {'syncing', 'sync-intent', 'building', 'publish-intent', 'published',
          'baseline-deferred', 'equal-tree-deferred', 'complete'}


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def decode(raw):
    if not isinstance(raw, bytes) or not 0 < len(raw) <= MAX_JSON:
        raise ValueError('bounded receipt required')
    value = json.loads(raw)
    if not isinstance(value, dict) or search_snapshot.canonical(value) != raw:
        raise ValueError('canonical receipt required')
    return value


class S3Store:
    """Single-attempt writes in a separate namespace of the existing BHA bucket."""
    def __init__(self):
        self.backend = journal.S3Store()  # config disables SDK write retries

    @staticmethod
    def key(key):
        if key != HEAD and not re.fullmatch(ROOT + r'objects/[0-9a-f]{64}\.json', key):
            raise ValueError('upstream receipt key outside allowlist')

    def get(self, key):
        self.key(key)
        client, bucket = self.backend._client()
        try:
            response = client.get_object(Bucket=bucket, Key=key)
        except Exception as error:
            from botocore.exceptions import ClientError
            if isinstance(error, ClientError) and error.response.get('Error', {}).get('Code') in {'404', 'NoSuchKey', 'NotFound'}:
                return None, None
            raise
        body = response['Body']
        try:
            size = response.get('ContentLength')
            if type(size) is not int or not 0 < size <= MAX_JSON:
                raise ValueError('upstream receipt size invalid')
            raw = body.read(size + 1)
        finally:
            body.close()
        if len(raw) != size:
            raise ValueError('upstream receipt truncated')
        return raw, strong_etag(response.get('ETag'))

    def put(self, key, raw, etag=None):
        self.key(key)
        decode(raw)
        client, bucket = self.backend._client()
        condition = {'IfNoneMatch': '*'} if etag is None else {'IfMatch': strong_etag(etag)}
        client.put_object(Bucket=bucket, Key=key, Body=raw, ContentType='application/json', **condition)


class Receipts:
    """Content-addressed evidence and a CAS pointer. Readback never retries PUT."""
    def __init__(self, store):
        self.store = store
        raw, self.etag = store.get(HEAD)
        self.state = None
        if raw is None:
            if self.etag is not None:
                raise ValueError('absent head has ETag')
        else:
            strong_etag(self.etag)
            self.state = self.read(decode(raw))
            if (self.state.get('kind') != 'bha-upstream-auto-state' or self.state.get('version') != 1
                    or self.state.get('stage') not in STAGES
                    or type(self.state.get('archive')) is not int or not 0 <= self.state['archive'] < 32):
                raise ValueError('invalid upstream state')

    def read(self, ref):
        if (not isinstance(ref, dict) or set(ref) != {'bucket', 'key', 'sha256', 'bytes'}
                or ref['bucket'] != journal.BUCKET
                or not re.fullmatch(r'[0-9a-f]{64}', str(ref['sha256']))
                or ref['key'] != ROOT + 'objects/' + ref['sha256'] + '.json'):
            raise ValueError('receipt provenance differs')
        raw, _ = self.store.get(ref['key'])
        if raw is None or len(raw) != ref['bytes'] or digest(raw) != ref['sha256']:
            raise ValueError('exact receipt bytes unavailable')
        return decode(raw)

    def retain(self, value):
        raw = search_snapshot.canonical(value)
        decode(raw)
        ref = {'bucket': journal.BUCKET, 'key': ROOT + 'objects/' + digest(raw) + '.json',
               'sha256': digest(raw), 'bytes': len(raw)}
        prior, _ = self.store.get(ref['key'])
        if prior is None:
            try:
                self.store.put(ref['key'], raw)
            except Exception:
                # One read resolves an acknowledged or lost response, never a replay.
                if self.store.get(ref['key'])[0] != raw:
                    raise RuntimeError('receipt write unknown; stop') from None
        if self.read(ref) != value:
            raise ValueError('receipt readback differs')
        return ref

    def save(self, state):
        # A unique transition token distinguishes our lost response from a
        # competing caller that attempted the same semantic transition.
        state['transition'] = uuid.uuid4().hex
        ref = self.retain(state)
        raw = search_snapshot.canonical(ref)
        try:
            self.store.put(HEAD, raw, self.etag)
        except Exception:
            actual, etag = self.store.get(HEAD)
            if actual != raw:
                raise RuntimeError('upstream CAS outcome unknown or conflicting; stop') from None
        else:
            actual, etag = self.store.get(HEAD)
        if actual != raw:
            raise RuntimeError('upstream head readback differs')
        self.etag = strong_etag(etag)
        self.state = copy.deepcopy(state)
        return ref


def _inspect_archive_branches(row, inspect_branch):
    archive = row['archive']
    plans, reasons, preserved = [], [], []
    for branch in REGULAR:
        if row['mirror_inputs'][branch] == row['upstream_inputs'][branch]:
            continue
        plan = inspect_branch(archive, branch)
        if (plan['archive'] != archive or plan['branch'] != branch
                or plan['mirror'] != row['mirror_inputs'][branch]
                or plan['upstream'] != row['upstream_inputs'][branch]
                or plan['mirror_repository_id'] != row['mirror_repository_id']
                or plan['upstream_repository_id'] != row['upstream_repository_id']):
            raise ValueError('branch plan differs from observed inputs')
        if plan['mirror_relation'] == 'behind' and plan['can_fast_forward'] is True:
            plans.append(plan)
        elif plan['mirror_relation'] == 'ahead':
            preserved.append({'archive': archive, 'branch': branch})
        else:
            reasons.append('diverged-or-unknown-' + branch)
    return plans, reasons, preserved


def _choose_archive(row, inspect_branch):
    plans, reasons, preserved = _inspect_archive_branches(row, inspect_branch)
    choice = (row['archive'], plans) if not reasons and (plans or row['input_changed']) else None
    blocked = {'archive': row['archive'], 'reasons': reasons} if reasons else None
    return choice, blocked, preserved


def choose(report, inspect_branch):
    """Find the first eligible archive, preserving ahead corrections explicitly.

    Inspect every regular mismatch before selecting work. A diverged fork is
    blocked even if the built mirror inputs have not changed. OCR branch heads
    may differ from upstream (existing corrections) but are never synchronized.
    """
    choices, blocked, preserved = [], [], []
    for row in report['archives']:
        choice, blocked_row, preserved_rows = _choose_archive(row, inspect_branch)
        if choice:
            choices.append(choice)
        if blocked_row:
            blocked.append(blocked_row)
        preserved.extend(preserved_rows)
    return choices, blocked, preserved


def _regular_inputs_unchanged(plan):
    # OCR cache and patch inputs remain read-only; only regular branches trigger this slice.
    for key in ('ocr_cache', 'helper', 'patch_layout'):
        if plan['current_inputs'][key] != plan['recorded_inputs'][key]:
            return False
    return True


def _expected_branches(plan, branches):
    snapshot = plan['snapshot']
    expected = copy.deepcopy(snapshot['mirror_branches'])
    for branch in branches:
        name = branch['branch']
        if (branch['archive'] != plan['archive'] or name not in REGULAR
                or snapshot['mirror_branches'][name] != branch['mirror']
                or snapshot['upstream_branches'][name] != branch['upstream']
                or any(snapshot[k] != branch[k] for k in ('mirror_repository_id', 'upstream_repository_id'))):
            return None
        expected[name] = branch['upstream']
    return expected


def eligible(plan, branches):
    if plan['parsed_tree_changed']:
        return 'parsed-tree-drift'
    # Existing OCR cache and human-reviewed patches can be read by build_parsed,
    # but this workflow neither regenerates nor synchronizes them.
    if not _regular_inputs_unchanged(plan):
        return 'non-regular-input-change'
    snapshot = plan['snapshot']
    expected = _expected_branches(plan, branches)
    if expected is None:
        return 'branch-plan-drift'
    if (not builder.needs_local_build(expected, snapshot['upstream_branches'])
            and snapshot['mirror_branches']['parsed'] != snapshot['upstream_branches']['parsed']):
        return 'parsed-corrections-review-required'
    if not branches and plan['action'] != 'build-candidate':
        return 'build-plan-review-required'
    return None


def published_receipt(value):
    plan, candidate = value['plan'], value['candidate']
    return {'kind': 'bha-parsed-publication-result', 'status': 'published', 'archive': plan['archive'],
            'commit': candidate['commit'], 'tree': candidate['tree'], 'plan_sha256': plan['plan_sha256'],
            'built_inputs': plan['current_inputs'], 'previous_inputs': plan['recorded_inputs'],
            'previous_tree': plan['recorded_parsed_tree'], 'source_snapshot': plan['snapshot'],
            'consumer_verified': False, 'baseline_updated': False}


def published_snapshot(proof):
    expected = copy.deepcopy(proof['source_snapshot'])
    expected['mirror_branches']['parsed'] = proof['commit']
    expected['parsed_tree'] = proof['tree']
    return expected


def _result(base, status, **extra):
    return {**base, 'status': status, **extra}


def _save_stage(receipts, state, stage, **extra):
    state.update(stage=stage, **extra)
    receipts.save(state)


def _adopt_deferred_baseline(receipts, ops, state, proof, handoff):
    if proof is None:
        overlay = ops.advance_equal_baseline(handoff, receipts.read(handoff['candidate']))
    else:
        if ops.baseline(proof) != handoff:
            raise ValueError('verified baseline acceptance changed')
        overlay = ops.advance_baseline(proof, handoff)
    _save_stage(receipts, state, 'complete', baseline_overlay=receipts.retain(overlay))


def _resume_deferred(receipts, ops, state, adopt_baseline, base):
    proof = receipts.read(state['publication']) if 'publication' in state else None
    handoff = receipts.read(state['handoff'])
    if adopt_baseline:
        _adopt_deferred_baseline(receipts, ops, state, proof, handoff)
        return _result(base, 'baseline-adopted', archive=state['archive'],
                       consumer_verified=True, runtime_baseline_adopted=True)
    if ops.adopted(handoff):
        _save_stage(receipts, state, 'complete')
        return _result(base, 'baseline-adopted', archive=state['archive'], baseline_published=False)
    # Re-export exact retained bytes, no rebuild, reindex or new baseline.
    ops.export('handoff.json', handoff)
    if proof:
        ops.export('publication.json', proof)
    return _result(base, state['stage'], archive=state['archive'], handoff=state['handoff'],
                   remote_writes=0, reused=True)


def _resume_pending(receipts, ops, state, action, adopt_baseline, base):
    if action == 'inspect':
        return _result(base, 'pending-receipt', archive=state['archive'], stage=state['stage'], remote_writes=0)
    if state['stage'] in {'baseline-deferred', 'equal-tree-deferred'}:
        return _resume_deferred(receipts, ops, state, adopt_baseline, base)
    if state['stage'] == 'building':
        return _result(base, 'blocked', archive=state['archive'],
                       reason='interrupted-build-review-required', remote_writes=0)
    return None


def _select_work(receipts, ops, provenance, action, state, base):
    report = ops.monitor()
    choices, blocked, preserved = choose(report, ops.branch)
    if not choices:
        status = 'blocked' if blocked else 'no-change'
        return _result(base, status, blocked=blocked, preserved_corrections=preserved,
                       remote_writes=0, build_requested=False), state
    archive, branches = choices[0]
    plan = ops.plan(archive)
    reason = eligible(plan, branches)
    if reason:
        return _result(base, 'blocked', archive=archive, reason=reason, remote_writes=0,
                       blocked=blocked), state
    if action == 'inspect':
        return _result(base, 'eligible', archive=archive, plan=plan, fast_forwards=branches,
                       remote_writes=0, blocked=blocked), state
    return None, _start_syncing(receipts, state, provenance, archive, branches, plan)


def _start_syncing(receipts, state, provenance, archive, branches, plan):
    overlay_ref = state.get('baseline_overlay') if state else None
    state = {'version': 1, 'kind': 'bha-upstream-auto-state', 'archive': archive,
             'provenance': provenance, 'initial_plan': plan, 'branches': branches,
             'next_branch': 0, 'stage': 'syncing'}
    if overlay_ref is not None:
        state['baseline_overlay'] = overlay_ref
    receipts.save(state)
    return state


def _matches_synced_branch(observed, branch):
    return (observed['mirror'] == branch['upstream'] and observed['upstream'] == branch['upstream']
            and all(observed[key] == branch[key]
                    for key in ('mirror_repository_id', 'upstream_repository_id')))


def _resolve_sync_intent(receipts, ops, state, base):
    archive = state['archive']
    branch = state['branches'][state['next_branch']]
    observed = ops.branch(archive, branch['branch'])
    if not _matches_synced_branch(observed, branch):
        return _result(base, 'blocked', archive=archive, reason='sync-outcome-unknown-no-replay', remote_writes=0)
    _save_stage(receipts, state, 'syncing', next_branch=state['next_branch'] + 1)
    return None


def _sync_one_branch(receipts, ops, state, archive):
    branch = state['branches'][state['next_branch']]
    _save_stage(receipts, state, 'sync-intent')
    ops.sync(branch)
    # Even helper success must be read back against the exact target.
    observed = ops.branch(archive, branch['branch'])
    if not _matches_synced_branch(observed, branch):
        raise ValueError('fast-forward readback differs')
    _save_stage(receipts, state, 'syncing', next_branch=state['next_branch'] + 1)


def _normalized_plan_matches(plan, state):
    expected = copy.deepcopy(state['initial_plan']['snapshot'])
    for branch in state['branches']:
        expected['mirror_branches'][branch['branch']] = branch['upstream']
    return (plan['snapshot'] == expected and plan['action'] == 'build-candidate'
            and plan['recorded_inputs'] == state['initial_plan']['recorded_inputs']
            and plan['recorded_parsed_tree'] == state['initial_plan']['recorded_parsed_tree'])


def _build_equal_tree(receipts, ops, state, plan, value, candidate_ref, adopt_baseline, base):
    # No publication means no exact index operation for baseline.prepare.
    # Keep the build receipt rather than repeating this equal-tree build.
    handoff = {'kind': 'bha-upstream-equal-tree-handoff', 'archive': state['archive'],
               'built_inputs': plan['current_inputs'], 'tree': plan['snapshot']['parsed_tree'],
               'candidate': candidate_ref, 'baseline_published': False}
    _save_stage(receipts, state, 'equal-tree-deferred', handoff=receipts.retain(handoff))
    ops.export('handoff.json', handoff)
    if adopt_baseline:
        overlay = ops.advance_equal_baseline(handoff, value)
        _save_stage(receipts, state, 'complete', baseline_overlay=receipts.retain(overlay))
        return _result(base, 'complete', archive=state['archive'], consumer_verified=True,
                       runtime_baseline_adopted=True)
    return _result(base, 'equal-tree-deferred', archive=state['archive'], handoff=state['handoff'])


def _publish_candidate(receipts, ops, state, plan, value, candidate_ref):
    if value['status'] != 'candidate-ready' or value.get('plan') != plan:
        raise ValueError('candidate differs from exact normalized plan')
    # Persist full receipt and artifact digest before entering any push code.
    _save_stage(receipts, state, 'publish-intent', candidate=candidate_ref)
    proof = ops.publish(value, lambda checkpoint: receipts.retain(checkpoint))
    if proof != published_receipt(value):
        raise ValueError('publication receipt differs from candidate')
    _save_stage(receipts, state, 'published', publication=receipts.retain(proof))


def _sync_and_build(receipts, ops, state, adopt_baseline, base):
    archive = state['archive']
    while state['next_branch'] < len(state['branches']):
        _sync_one_branch(receipts, ops, state, archive)
    plan = ops.plan(archive)
    if not _normalized_plan_matches(plan, state):
        return _result(base, 'blocked', archive=archive, reason='normalized-plan-drift', remote_writes=None)
    _save_stage(receipts, state, 'building', plan=receipts.retain(plan))
    value = ops.build(plan)
    candidate_ref = receipts.retain(value)
    if value['status'] == 'no-change':
        return _build_equal_tree(receipts, ops, state, plan, value, candidate_ref, adopt_baseline, base)
    _publish_candidate(receipts, ops, state, plan, value, candidate_ref)
    return None


def _resume_publish_intent(receipts, ops, state, base):
    proof = published_receipt(receipts.read(state['candidate']))
    # A preimage still present is never replayed; recover only exact new inputs.
    if ops.snapshot(state['archive']) != published_snapshot(proof):
        return _result(base, 'blocked', archive=state['archive'],
                       reason='publication-outcome-unknown-no-replay', remote_writes=0)
    _save_stage(receipts, state, 'published', publication=receipts.retain(proof))
    return None


def _adopt_published_baseline(receipts, ops, state, proof, handoff):
    if ops.baseline(proof) != handoff:
        raise ValueError('verified baseline acceptance changed before adoption')
    overlay = ops.advance_baseline(proof, handoff)
    _save_stage(receipts, state, 'complete', baseline_overlay=receipts.retain(overlay))


def _deliver_published(receipts, ops, state, adopt_baseline, base):
    archive = state['archive']
    proof = receipts.read(state['publication'])
    if ops.snapshot(archive) != published_snapshot(proof):
        return _result(base, 'blocked', archive=archive, reason='published-source-drift', remote_writes=0)
    outcome = ops.deliver(proof)
    if not outcome.get('ok') or outcome['status'] not in {'verified', 'no-change'}:
        return _result(base, 'delivery-pending', archive=archive, delivery=outcome)
    handoff = ops.baseline(proof)  # exact audited operation, samples, snapshot
    _save_stage(receipts, state, 'baseline-deferred', handoff=receipts.retain(handoff),
                delivery=receipts.retain(outcome))
    ops.export('publication.json', proof)
    ops.export('handoff.json', handoff)
    if adopt_baseline:
        _adopt_published_baseline(receipts, ops, state, proof, handoff)
        return _result(base, 'complete', archive=archive, handoff=state['handoff'],
                       consumer_verified=True, runtime_baseline_adopted=True)
    return _result(base, 'baseline-deferred', archive=archive, handoff=state['handoff'],
                   consumer_verified=True, reason='main-commit-requires-reader-safe-handoff')


def _continue_active_stage(receipts, ops, state, adopt_baseline, base):
    if state['stage'] == 'sync-intent':
        result = _resolve_sync_intent(receipts, ops, state, base)
        if result is not None:
            return result
    if state['stage'] == 'syncing':
        result = _sync_and_build(receipts, ops, state, adopt_baseline, base)
        if result is not None:
            return result
    if state['stage'] == 'publish-intent':
        result = _resume_publish_intent(receipts, ops, state, base)
        if result is not None:
            return result
    if state['stage'] == 'published':
        return _deliver_published(receipts, ops, state, adopt_baseline, base)
    raise ValueError('unsupported orchestration state')


def run(*, action, receipts, ops, provenance, adopt_baseline=False):
    """Injectable orchestration. All write boundaries have durable intent first."""
    if action not in {'inspect', 'auto'}:
        raise ValueError('invalid action')
    state = copy.deepcopy(receipts.state)
    base = {'kind': 'bha-upstream-auto-result', 'version': 1, 'action': action,
            'baseline_published': False, 'external_writers_verified': False,
            'scope': 'regular main/config inputs; no OCR production or upstream parsed replacement',
            'consumer_verified': False}
    if state and state['stage'] != 'complete':
        result = _resume_pending(receipts, ops, state, action, adopt_baseline, base)
        if result is not None:
            return result
    else:
        result, state = _select_work(receipts, ops, provenance, action, state, base)
        if result is not None:
            return result
    return _continue_active_stage(receipts, ops, state, adopt_baseline, base)


class Operations:
    def __init__(self, token, output, inputs, trees, samples):
        self.token, self.output = token, output
        self.inputs, self.trees, self.samples = inputs, trees, samples

    def use_baseline(self, receipts):
        """Materialize only verified overrides; never edit repository state files."""
        state = receipts.state or {}
        ref = state.get('baseline_overlay')
        self.overlay = receipts.read(ref) if ref else overlays.empty()
        inputs, trees = overlays.apply(json.loads(self.inputs.read_bytes()),
                                        json.loads(self.trees.read_bytes()), self.overlay)
        target = self.output / 'effective-baseline'
        target.mkdir()
        self.inputs, self.trees = target / 'inputs.json', target / 'trees.json'
        self.inputs.write_bytes(search_snapshot.canonical(inputs))
        self.trees.write_bytes(search_snapshot.canonical(trees))

    def _validate_equal_candidate(self, handoff, value):
        plan, candidate = value['plan'], value['candidate']
        if (value.get('status') != 'no-change' or value.get('build_requested') is not True
                or candidate.get('changed') is not False or candidate['before_tree'] != candidate['tree']
                or candidate['commit'] != plan['snapshot']['mirror_branches']['parsed']
                or handoff['built_inputs'] != plan['current_inputs'] or handoff['tree'] != candidate['tree']
                or self.plan(plan['archive']) != plan):
            raise ValueError('equal-tree baseline requires exact completed build')
        return plan, candidate

    def _observe_equal_index(self, plan, credential, selected):
        observed = delivery.inspect_plan_with_samples(self.token, credential, self.trees, selected_samples=selected)
        if observed['changed_archives'] or observed['archive_revisions'] != json.loads(self.trees.read_bytes()):
            raise ValueError('equal-tree baseline requires current indexed baseline')
        if plan['archive'] not in {row['archive'] for row in selected}:
            from . import bha_empty_coverage
            bha_empty_coverage.observe(observed, [plan['archive']], self.token, credential)
        return observed

    def _validate_equal_snapshot(self, snapshots, observed):
        durable = snapshots.inspect(observed['archive_revisions'], full_sidecars=True)
        if (durable.get('sidecars_verified') is not True or durable.get('manifest_verified') is not True
                or durable.get('archive_revisions') != observed['archive_revisions']
                or durable.get('document_count') != observed['document_count']
                or durable.get('build_fingerprint') != observed['consumer_fingerprint']):
            raise ValueError('equal-tree baseline snapshot differs')
        return durable

    def _recheck_equal_acceptance(self, plan, observed, selected, credential):
        fresh = delivery.inspect_plan_with_samples(self.token, credential, self.trees,
                                                   selected_samples=selected)
        if fresh != observed or self.plan(plan['archive']) != plan:
            raise ValueError('equal-tree acceptance changed')

    def advance_equal_baseline(self, handoff, value):
        from . import bha_snapshot_inspection as snapshots
        plan, candidate = self._validate_equal_candidate(handoff, value)
        credential = os.environ.get('BHA_REINDEX_TOKEN', '')
        selected = json.loads(self.samples.read_bytes())['samples']
        observed = self._observe_equal_index(plan, credential, selected)
        durable = self._validate_equal_snapshot(snapshots, observed)
        self._recheck_equal_acceptance(plan, observed, selected, credential)
        inputs, trees = json.loads(self.inputs.read_bytes()), json.loads(self.trees.read_bytes())
        return overlays.advance(self.overlay, inputs, trees, archive=plan['archive'],
            after_inputs=plan['current_inputs'], after_tree=candidate['tree'],
            acceptance={'kind':'verified-equal-tree-build','commit':candidate['commit'],
                        'snapshot_generation':durable['generation'],
                        'snapshot_manifest_sha256':durable['manifest_sha256'],
                        'build_fingerprint':observed['consumer_fingerprint']})

    def advance_baseline(self, proof, handoff):
        inputs, trees = json.loads(self.inputs.read_bytes()), json.loads(self.trees.read_bytes())
        key = str(proof['archive'])
        if (handoff.get('kind') != 'bha-parsed-baseline-candidate'
                or handoff.get('published_commit') != proof['commit']
                or handoff.get('published_tree') != proof['tree']
                or inputs['archives'][key] != proof['previous_inputs']
                or trees[key] != proof['previous_tree']):
            raise ValueError('baseline overlay does not follow verified publication')
        return overlays.advance(self.overlay, inputs, trees, archive=proof['archive'],
            after_inputs=handoff['inputs']['archives'][key], after_tree=handoff['trees'][key],
            acceptance={'operation':handoff['operation'],'job_id':handoff['job_id'],
                        'snapshot_generation':handoff['snapshot_generation'],
                        'commit':proof['commit'],'tree':proof['tree']})

    def export(self, name, value):
        path = self.output / name
        raw = search_snapshot.canonical(value)
        if path.exists():
            if path.read_bytes() != raw:
                raise ValueError('local artifact already differs')
            return
        path.write_bytes(raw)

    def monitor(self):
        return monitor.inspect(self.token, self.inputs)

    def branch(self, archive, branch):
        return sync.inspect(self.token, archive=archive, branch=branch)

    def sync(self, plan):
        return sync.apply(self.token, plan, confirmed=True)

    def plan(self, archive):
        return planning.inspect(self.token, archive, input_path=self.inputs, tree_path=self.trees)

    def snapshot(self, archive):
        return planning._snapshot(self.token, archive)

    def build(self, plan):
        self.export('build-plan.json', plan)
        # Suppress helper subprocess output: inherited third-party diagnostics
        # are not safe audit messages. The exact candidate JSON remains visible.
        command = [sys.executable, '-m', 'scripts.bha_parsed_candidate', '--plan',
                   str(self.output / 'build-plan.json'), '--plan-sha256',
                   digest((self.output / 'build-plan.json').read_bytes()), '--output',
                   str(self.output / 'candidate.json'), '--bundle', str(self.output / 'parsed.bundle'),
                   '--inputs', str(self.inputs), '--trees', str(self.trees)]
        subprocess.run(command, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return json.loads((self.output / 'candidate.json').read_bytes())

    def publish(self, value, checkpoint):
        path = self.output / 'candidate.json'
        bundle = self.output / 'parsed.bundle'
        reviewed = publication.read_candidate(path, digest(path.read_bytes()), bundle)
        if reviewed != value:
            raise ValueError('candidate artifact changed before publication')
        def restore(root, candidate):
            from . import bha_parsed_content
            repo = publication.restore_bundle(root, candidate, bundle, self.token)
            actual = bha_parsed_content.inspect(repo, candidate['before_tree'], candidate['tree'],
                                                candidate['archive'], builder.clean_environment())
            if actual != candidate.get('content_review'):
                raise ValueError('bundle content review differs')
        # Git output is suppressed by the workflow; only runner diagnostics are
        # exported. The publisher still performs its exact lease and rechecks.
        with tempfile.TemporaryDirectory(prefix='bha-upstream-publish-') as directory:
            return publication.publish_reviewed(value, inspect_live=lambda: self.plan(value['plan']['archive']),
                restore=restore, publish=lambda root, candidate, record: builder.publish_candidate(
                    self.token, root, candidate, checkpoint=record), workspace=Path(directory), checkpoint=checkpoint)

    def deliver(self, proof):
        from . import bha_empty_coverage as empty
        token = os.environ.get('BHA_REINDEX_TOKEN', '')
        selected = json.loads(self.samples.read_bytes())['samples']
        store = journal.S3Store()
        current = journal.load(store)
        if current is not None:
            journal.audit(store, current)
            if current.record['state'] not in {'verified', 'abandoned'}:
                # Do not reconcile some unrelated pending operation on behalf of
                # this publication, nor start a multi-archive update here.
                record = current.record
                key = str(proof['archive'])
                if (record['changed_archives'] != [proof['archive']]
                        or record['archive_commits'][key] != proof['commit']
                        or record['archive_revisions'][key] != proof['tree']):
                    raise ValueError('unrelated index operation requires separate recovery')
        def collect():
            plan = delivery.inspect_plan_with_samples(self.token, token, self.trees, selected_samples=selected)
            if plan['changed_archives'] not in ([], [proof['archive']]):
                raise ValueError('index update exceeds one archive')
            key = str(proof['archive'])
            if plan['archive_commits'][key] != proof['commit'] or plan['archive_revisions'][key] != proof['tree']:
                raise ValueError('index target differs from publication')
            missing = plan['post_index_sample_missing_archives']
            if missing:
                plan['empty_source_proofs'] = [empty.source(n, plan['archive_commits'][str(n)],
                    plan['archive_revisions'][str(n)], self.token) for n in missing]
                plan['post_index_sample_missing_archives'] = []
                plan['plan_sha256'] = digest(search_snapshot.canonical({k: v for k, v in plan.items() if k != 'plan_sha256'}))
            return plan
        def empty_proofs(record):
            missing = sorted(set(record['changed_archives']) - {row['archive'] for row in selected})
            return empty.observe(record, missing, self.token, token) if missing else []
        return delivery.run(action='auto', store=store, collect_plan=collect, load_reviewed=lambda: None,
                            selected=selected, token=token, timeout_seconds=3600, empty_proofs=empty_proofs)

    def baseline(self, proof):
        return baseline.prepare(proof, json.loads(self.inputs.read_bytes()), json.loads(self.trees.read_bytes()),
            journal.S3Store(), inspect_source=lambda: self.snapshot(proof['archive']),
            observe_consumer=lambda: access.read_status(os.environ.get('BHA_REINDEX_TOKEN', '')))

    def adopted(self, handoff):
        inputs = json.loads(self.inputs.read_bytes())['archives']
        trees = json.loads(self.trees.read_bytes())
        key = str(handoff['archive'])
        if handoff['kind'] == 'bha-parsed-baseline-candidate':
            return inputs[key] == handoff['inputs']['archives'][key] and trees[key] == handoff['trees'][key]
        if handoff['kind'] != 'bha-upstream-equal-tree-handoff':
            raise ValueError('unknown baseline handoff kind')
        return inputs[key] == handoff['built_inputs'] and trees[key] == handoff['tree']


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--action', choices=('inspect', 'auto'), default='inspect')
    parser.add_argument('--output-dir', type=Path, required=True)
    parser.add_argument('--inputs', type=Path, default=Path('state/bha-parsed-inputs.json'))
    parser.add_argument('--trees', type=Path, default=Path('state/bha-parsed-revisions.json'))
    parser.add_argument('--samples', type=Path, default=Path('config/bha-delivery-samples.json'))
    args = parser.parse_args(argv)
    if args.output_dir.exists() or args.output_dir.is_symlink():
        parser.error('output directory must be new')
    args.output_dir.mkdir(parents=True)
    try:
        if args.action == 'auto' and (os.environ.get('GITHUB_REPOSITORY') != 'anftm/pipeline'
                or os.environ.get('GITHUB_REF') != 'refs/heads/main'
                or os.environ.get('GITHUB_RUN_ATTEMPT') != '1'):
            raise ValueError('auto requires first central main workflow attempt')
        token = os.environ.get('GH_PAT') or os.environ.get('GITHUB_TOKEN', '')
        if not token:
            raise ValueError('source credential unavailable')
        ops = Operations(token, args.output_dir.resolve(), args.inputs, args.trees, args.samples)
        receipts = Receipts(S3Store())
        ops.use_baseline(receipts)
        result = run(action=args.action, receipts=receipts, ops=ops, adopt_baseline=True,
                     provenance={'repository': os.environ.get('GITHUB_REPOSITORY'),
                                 'sha': os.environ.get('GITHUB_SHA'), 'run_id': os.environ.get('GITHUB_RUN_ID')})
    except Exception as error:
        result = {'kind': 'bha-upstream-auto-result', 'status': 'error', 'error_type': type(error).__name__,
                  'recovery': 'inspect durable upstream receipt and index journal; do not replay unknown writes',
                  'baseline_published': False}
    (args.output_dir / 'result.json').write_bytes(search_snapshot.canonical(result))
    print(json.dumps({'status': result['status'], 'baseline_published': False}))
    return 1 if result['status'] in {'error', 'blocked', 'delivery-pending'} else 0


if __name__ == '__main__':
    raise SystemExit(main())
