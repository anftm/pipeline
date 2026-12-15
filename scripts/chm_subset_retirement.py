#!/usr/bin/env python3
"""Pure validation for a possible CHM subset retirement.

This module is intentionally non-executable: it has no network client, writes,
delete calls, workflow entrypoint, or ability to authorize production. It
validates exact associations so a later separately reviewed transaction can
fail closed before considering the existing four-bucket/consumer barriers.
"""
from __future__ import annotations

import hashlib
import json
import re

try:
    from . import chm_epub_publication_preflight as chm
except ImportError:
    import chm_epub_publication_preflight as chm

ASSETS = chm.ASSETS
SOURCE = re.compile(r'chapters/ebook/chm/[0-9a-f]{64}/[0-9a-f]{16}/chapter-manifest\.json')
TARGET = re.compile(r'native/ebook/chm/[0-9a-f]{64}/document\.epub')
_RETENTION_PATH = 'reader-index/chm-epub-withdrawal-retention.json'


def _is_target_path(path):
    return isinstance(path, str) and TARGET.fullmatch(path) is not None


def _is_manifest_path(path):
    return isinstance(path, str) and SOURCE.fullmatch(path) is not None


def _is_sha256(value):
    return isinstance(value, str) and re.fullmatch(r'[0-9a-f]{64}', value) is not None


def _differs_from_inventory(path, row, approved, seen):
    return not isinstance(path, str) or path in seen or path not in approved or row != approved[path]


def _exact_inventory(rows):
    if not isinstance(rows, list):
        raise ValueError('invalid exact CHM inventory')
    approved = {}
    for row in rows:
        path = row.get('path') if isinstance(row, dict) else None
        if (not _is_target_path(path) or row.get('bucket') != ASSETS or path in approved
                or type(row.get('bytes')) is not int or row['bytes'] < 1
                or not re.fullmatch(r'[0-9a-f]{64}', str(row.get('sha256', '')))):
            raise ValueError('invalid or duplicate exact CHM inventory')
        approved[path] = row
    return approved


def _is_absence_receipt(batch, paths):
    if (batch.get('bucket') != ASSETS or batch.get('status') != 'verified-absent'
            or not isinstance(paths, list) or not paths or len(paths) > 100
            or any(not isinstance(path, str) for path in paths)):
        return False
    return True


def _prior_receipt_paths(batches, approved):
    if not approved or not isinstance(batches, list):
        raise ValueError('missing exact CHM inventory or prior receipts')
    submitted = set()
    for batch in batches:
        if not isinstance(batch, dict):
            raise ValueError('invalid old CHM receipt')
        paths = batch.get('paths')
        if (not _is_absence_receipt(batch, paths) or len(paths) != len(set(paths))
                or any(p not in approved or p in submitted for p in paths)):
            raise ValueError('invalid or duplicate old CHM receipt')
        submitted.update(paths)
    return submitted


def _unsubmitted_group(group, approved, submitted):
    if not isinstance(group, list):
        raise ValueError('subset is not a list')
    values = {}
    for row in group:
        if not isinstance(row, dict):
            raise ValueError('invalid subset row')
        path = row.get('path')
        if _differs_from_inventory(path, row, approved, values) or path in submitted:
            raise ValueError('subset row differs from the reviewed exact inventory')
        values[path] = row
    return values


def verify_exact_partition(rows, batches, selected, withheld):
    """The two new lists partition every unsubmitted target, never old receipts."""
    approved = _exact_inventory(rows)
    submitted = _prior_receipt_paths(batches, approved)
    chosen = _unsubmitted_group(selected, approved, submitted)
    retained = _unsubmitted_group(withheld, approved, submitted)
    if not chosen or not retained or set(chosen) & set(retained) or set(chosen) | set(retained) != set(approved) - submitted:
        raise ValueError('subset does not partition every unsubmitted target')
    return {'old_receipts': len(submitted), 'old_receipt_bytes': sum(approved[path]['bytes'] for path in submitted),
            'selected': len(chosen), 'withheld': len(retained),
            'selected_bytes': sum(row['bytes'] for row in chosen.values()),
            'withheld_bytes': sum(row['bytes'] for row in retained.values()),
            'remote_mutations': 0, 'deletion_authorized': False}


def _graph_target_scope(rows):
    if not isinstance(rows, list) or not rows:
        raise ValueError('empty selected or withheld graph scope')
    refs = set()
    for row in rows:
        path = row.get('path') if isinstance(row, dict) else None
        if not _is_target_path(path) or row.get('bucket') != ASSETS or (ASSETS, path) in refs:
            raise ValueError('invalid or duplicate graph target')
        refs.add((ASSETS, path))
    return refs


def _graph_header_incomplete(proof, mode):
    if not isinstance(proof, dict) or proof.get('mode') != mode or proof.get('graph_complete') is not True:
        return True
    return False


def _check_subset_graph_proof(proof, graph):
    if (_graph_header_incomplete(proof, 'actual') or proof.get('buckets') != list(graph.BUCKETS)
            or proof.get('root_recheck_complete') is not True or proof.get('reader_acceptance_complete') is not True
            or proof.get('consumer_receipts') != {'hf': True, 'pages': True}
            or proof.get('rollback_alias_count') != 5 or proof.get('blockers') != []
            or proof.get('ambiguous_paths') != [] or proof.get('remote_mutations') != 0):
        raise ValueError('actual four-bucket graph or consumer proof is incomplete')


def _exact_graph_refs(values):
    if not isinstance(values, list) or any(not isinstance(item, dict) or set(item) != {'bucket', 'path'}
                                           or item['bucket'] != ASSETS or not _is_target_path(item['path'])
                                           for item in values):
        raise ValueError('invalid graph target references')
    refs = {(row['bucket'], row['path']) for row in values}
    if len(refs) != len(values):
        raise ValueError('duplicate graph target references')
    return refs


def _graph_object_invalid(value, graph):
    return (not isinstance(value, dict) or value.get('bucket') not in graph.BUCKETS
            or not isinstance(value.get('path'), str) or not value['path'])


def _graph_sha_invalid(value):
    return not isinstance(value.get('sha256'), str) or not re.fullmatch(r'[0-9a-f]{64}', value['sha256'])


def _check_graph_sha_entries(values, graph):
    if (not isinstance(values, list) or not values
            or any(_graph_object_invalid(value, graph) or _graph_sha_invalid(value) for value in values)):
        raise ValueError('actual graph SHA-256 evidence is incomplete')
    if len({(value['bucket'], value['path']) for value in values}) != len(values):
        raise ValueError('duplicate graph SHA-256 evidence')


def _roots_bound_to_closure(roots, closure):
    return not any(closure.get(ref) != sha for ref, sha in roots.items())


def verify_subset_graph_evidence(proof, selected, withheld):
    """Check a supplied four-bucket proof; does not create or authenticate it.

    Unlike the original all-972 barrier, this requires the exact withheld
    objects to be protected while every selected object has zero references.
    A caller must independently establish the proof is fresh, constructed under
    the right locks, and bound to exact remote control bytes.
    """
    try:
        from . import reader_gc_graph as graph
    except ImportError:
        import reader_gc_graph as graph
    chosen = _graph_target_scope(selected)
    retained = _graph_target_scope(withheld)
    if chosen & retained:
        raise ValueError('graph target scopes overlap')
    _check_subset_graph_proof(proof, graph)
    protected = proof.get('protected_targets')
    unreferenced = proof.get('unreferenced_targets')
    if _exact_graph_refs(protected) != retained or _exact_graph_refs(unreferenced) != chosen:
        raise ValueError('actual graph does not match selected and withheld sets')
    for field in ('root_sha256', 'closure_sha256'):
        _check_graph_sha_entries(proof.get(field), graph)
    roots = {(row['bucket'], row['path']): row['sha256'] for row in proof['root_sha256']}
    closure = {(row['bucket'], row['path']): row['sha256'] for row in proof['closure_sha256']}
    if not _roots_bound_to_closure(roots, closure):
        raise ValueError('graph root hashes are not bound to the closure')
    return {'selected': len(chosen), 'withheld': len(retained), 'roots': len(roots), 'closure': len(closure),
            'remote_mutations': 0, 'deletion_authorized': False}


def _cursor_paths(rows):
    values = []
    for row in rows:
        path = row.get('path') if isinstance(row, dict) else None
        if not _is_target_path(path) or row.get('bucket') != ASSETS:
            raise ValueError('cursor scope contains an invalid target')
        values.append(path)
    if len(values) != len(set(values)):
        raise ValueError('cursor scope contains duplicate targets')
    return values


def _check_cursor_claims(state):
    if (not isinstance(state, dict) or not isinstance(state.get('receipts'), list)
            or type(state.get('subset_complete')) is not bool or state.get('original_complete') is not False
            or state.get('producer_restore_authorized') is not False):
        raise ValueError('invalid subset cursor or original transaction claim')


def _verified_cursor_paths(receipts, chosen):
    verified = []
    for batch in receipts:
        paths = batch.get('paths') if isinstance(batch, dict) else None
        if not isinstance(batch, dict) or not _is_absence_receipt(batch, paths):
            raise ValueError('subset receipt is malformed')
        verified.extend(paths)
    if len(verified) != len(set(verified)) or verified != chosen[:len(verified)]:
        raise ValueError('subset receipts are duplicated or out of exact order')
    if len(verified) > len(chosen):
        raise ValueError('subset receipts exceed exact target inventory')
    return verified


def _check_pending_intent(pending, chosen, start):
    if (not isinstance(pending, dict) or pending.get('bucket') != ASSETS
            or pending.get('status') != 'submitted' or not isinstance(pending.get('paths'), list)
            or not pending['paths'] or len(pending['paths']) > 100
            or pending['paths'] != chosen[start:start + len(pending['paths'])]):
        raise ValueError('subset pending intent is outside exact order')


def verify_subset_cursor(selected, withheld, state):
    """Check a supplied cursor's exact order and claimed subset completion.

    This is not durable storage, CAS, a receipt, or a remote absence check. A
    caller must bind the cursor to an immutable plan and reread every target.
    """
    if not isinstance(selected, list) or not selected or not isinstance(withheld, list) or not withheld:
        raise ValueError('invalid selected or withheld cursor scope')
    chosen = _cursor_paths(selected)
    kept = _cursor_paths(withheld)
    if set(chosen) & set(kept) or chosen != sorted(chosen):
        raise ValueError('cursor scopes overlap or are not in deterministic order')
    _check_cursor_claims(state)
    verified = _verified_cursor_paths(state['receipts'], chosen)
    pending = state.get('pending')
    if pending is not None:
        _check_pending_intent(pending, chosen, len(verified))
    if state['subset_complete'] and (len(verified) != len(chosen) or pending is not None):
        raise ValueError('subset cannot be complete with missing or pending targets')
    return {'verified': len(verified), 'pending': len(pending['paths']) if pending else 0,
            'subset_complete': state['subset_complete'], 'original_complete': False,
            'producer_restore_authorized': False, 'remote_mutations': 0, 'deletion_authorized': False}


def _check_retention_identity(ref, sha256):
    if (not isinstance(ref, tuple) or len(ref) != 2 or ref[0] != ASSETS
            or ref[1] != _RETENTION_PATH or not _is_sha256(sha256)):
        raise ValueError('invalid exact retention transition identity')


def _closure_proof_incomplete(proof, mode):
    if (_graph_header_incomplete(proof, mode) or proof.get('blockers') != [] or proof.get('ambiguous_paths') != []
            or proof.get('root_recheck_complete') is not True or proof.get('reader_acceptance_complete') is not True
            or proof.get('remote_mutations') != 0):
        return True
    return False


def _check_original_graph(previous):
    if (previous.get('target_count') != 972 or previous.get('retained_targets') != 0
            or previous.get('origins') != [] or not isinstance(previous.get('root_sha256'), list)
            or previous.get('root_count') != len(previous['root_sha256'])):
        raise ValueError('original all-target zero-reference graph evidence is incomplete')


def _closure_pairs(values, field, graph, *, digest=False):
    if not isinstance(values, list):
        raise ValueError('invalid ' + field)
    result = {}
    for value in values:
        if _graph_object_invalid(value, graph) or digest and _graph_sha_invalid(value):
            raise ValueError('invalid ' + field + ' entry')
        ref = (value['bucket'], value['path'])
        if ref in result:
            raise ValueError('duplicate ' + field + ' entry')
        result[ref] = value['sha256'] if digest else True
    return result


def _root_members_changed(old_members, new_members, old_retired, new_retired, old_roots, new_roots):
    return (not old_members or set(old_members) != set(new_members)
            or not set(old_retired) <= set(new_retired) or not set(new_retired) <= set(new_members)
            or not (set(old_members) - set(old_retired)) <= set(old_roots)
            or not (set(new_members) - set(new_retired)) <= set(new_roots)
            or not set(old_roots) <= set(old_members) or not set(new_roots) <= set(new_members))


def _other_hashes(hashes, retention):
    return {ref: sha for ref, sha in hashes.items() if ref != retention}


def _compare_graph_digests(old_roots, new_roots, old_closure, new_closure, retention, planned_sha):
    if (old_roots[retention] != old_closure[retention] or new_roots[retention] != planned_sha
            or new_closure[retention] != planned_sha):
        raise ValueError('retention root SHA does not bind both closures')
    old_root_other = _other_hashes(old_roots, retention)
    new_root_other = _other_hashes(new_roots, retention)
    old_closure_other = _other_hashes(old_closure, retention)
    new_closure_other = _other_hashes(new_closure, retention)
    if (new_root_other != old_root_other or not set(new_closure_other) <= set(old_closure_other)
            or any(old_closure_other[ref] != sha for ref, sha in new_closure_other.items())
            or not _roots_bound_to_closure(old_roots, old_closure)
            or not _roots_bound_to_closure(new_roots, new_closure)):
        raise ValueError('non-retention graph closure changed or grew')


def compare_subset_closure(previous, actual, *, old_retention_ref, planned_retention_sha256):
    """Permit only one explicitly supplied root-byte change in supplied proofs.

    This is a data comparator, not a proof producer. Both inputs must come from
    real, independently authenticated graph traversals under isolation. The
    retention object also needs its own exact semantic diff and CAS audit; a
    matching SHA alone does not prove authorship or exclude ETag ABA.
    """
    try:
        from . import reader_gc_graph as graph
    except ImportError:
        import reader_gc_graph as graph
    _check_retention_identity(old_retention_ref, planned_retention_sha256)
    for proof in (previous, actual):
        if _closure_proof_incomplete(proof, 'actual'):
            raise ValueError('actual graph proof incomplete')
    _check_original_graph(previous)
    old_members = _closure_pairs(previous.get('root_members'), 'old root members', graph)
    new_members = _closure_pairs(actual.get('root_members'), 'new root members', graph)
    old_roots = _closure_pairs(previous.get('root_sha256'), 'old root SHA', graph, digest=True)
    new_roots = _closure_pairs(actual.get('root_sha256'), 'new root SHA', graph, digest=True)
    old_closure = _closure_pairs(previous.get('closure_sha256'), 'old closure SHA', graph, digest=True)
    new_closure = _closure_pairs(actual.get('closure_sha256'), 'new closure SHA', graph, digest=True)
    old_retired = _closure_pairs(previous.get('retired_roots'), 'old retired roots', graph)
    new_retired = _closure_pairs(actual.get('retired_roots'), 'new retired roots', graph)
    if (_root_members_changed(old_members, new_members, old_retired, new_retired, old_roots, new_roots)
            or old_retention_ref not in old_members or old_retention_ref in old_retired
            or old_retention_ref in new_retired or old_retention_ref not in old_roots
            or old_retention_ref not in old_closure or old_retention_ref not in new_roots
            or old_retention_ref not in new_closure):
        raise ValueError('graph roots or retention identity changed')
    _compare_graph_digests(old_roots, new_roots, old_closure, new_closure,
                           old_retention_ref, planned_retention_sha256)
    return {'root_members': len(old_members), 'old_closure': len(old_closure), 'new_closure': len(new_closure),
            'retention_sha256': planned_retention_sha256, 'remote_mutations': 0, 'deletion_authorized': False}


def compare_subset_overlay_graph(previous, simulated, withheld, *, before_raw):
    """Compare old actual closure with a real-store graph's in-memory overlay.

    This cannot turn a simulation into actual evidence or deletion authority.
    The caller must independently authenticate the traversal, original bytes,
    controls and raw producer isolation; no remote object is written here.
    """
    try:
        from . import chm_subset_protection as protection
    except ImportError:
        import chm_subset_protection as protection
    if _closure_proof_incomplete(simulated, 'hypothetical-overlay') or simulated.get('deletion_authorized') is not False:
        raise ValueError('hypothetical graph is incomplete or claims authorization')
    planned = protection.prepare(before_raw, withheld)
    retention = (ASSETS, _RETENTION_PATH)
    roots = previous.get('root_sha256') if isinstance(previous, dict) else None
    previous_retention = [entry for entry in roots if isinstance(entry, dict)
                          and (entry.get('bucket'), entry.get('path')) == retention] if isinstance(roots, list) else []
    if len(previous_retention) != 1 or previous_retention[0].get('sha256') != planned['before_sha256']:
        raise ValueError('overlay before bytes do not match the original graph retention SHA')
    comparable = {**simulated, 'mode': 'actual'}
    compared = compare_subset_closure(previous, comparable, old_retention_ref=retention,
                                       planned_retention_sha256=planned['after_sha256'])
    return {**compared, 'mode': 'hypothetical-overlay-only', 'old_retention_sha256': planned['before_sha256'],
            'new_retention_sha256': planned['after_sha256'], 'remote_mutations': 0, 'deletion_authorized': False}


def _selected_route_targets(rows, selected):
    if not isinstance(rows, list) or not isinstance(selected, list):
        raise ValueError('invalid route target inventory')
    approved = {}
    for row in rows:
        if (not isinstance(row, dict) or not isinstance(row.get('path'), str)
                or not TARGET.fullmatch(row['path']) or row.get('bucket') != ASSETS or row['path'] in approved):
            raise ValueError('invalid or duplicate route target')
        approved[row['path']] = row
    chosen = {}
    for row in selected:
        path = row.get('path') if isinstance(row, dict) else None
        if _differs_from_inventory(path, row, approved, chosen):
            raise ValueError('selected target differs from exact inventory')
        chosen[path] = row
    return chosen


def _sidecar_invalid(sidecar):
    if not isinstance(sidecar, dict) or sidecar.get('v') != 1 or not isinstance(sidecar.get('f'), dict):
        return True
    return False


def _index_entries(index):
    if not isinstance(index, dict) or not isinstance(index.get('files'), list):
        raise ValueError('invalid chapter index')
    entries = {}
    for item in index['files']:
        if not isinstance(item, dict) or not isinstance(item.get('key'), str) or item['key'] in entries:
            raise ValueError('invalid or duplicate chapter index key')
        entries[item['key']] = item
    return entries


def _check_manifest_evidence(evidence):
    if not isinstance(evidence, dict) or not evidence or any(
            not _is_manifest_path(path) or not _is_sha256(sha) for path, sha in evidence.items()):
        raise ValueError('invalid chapter manifest evidence')


def _chapter_route_invalid(route, path, evidence):
    if (not _is_manifest_path(path) or route.get('p') != path or route.get('b') != ASSETS
            or route.get('cb') != ASSETS or route.get('m') != 'e' or route.get('s') != 2 or path not in evidence):
        return True
    return False


def _indexed_manifest_invalid(indexed, path):
    if (indexed.get('manifest') != path or indexed.get('bucket') != ASSETS
            or indexed.get('mode') != 'chapter-stream' or indexed.get('source_sha256') != path.split('/')[3]
            or indexed.get('root') != path.rsplit('/', 1)[0]
            or indexed.get('search_index') != path.rsplit('/', 1)[0] + '/epub-search-index.json.gz'
            or type(indexed.get('chapter_count')) is not int or indexed['chapter_count'] < 1):
        return True
    return False


def _historical_manifest(key, route, evidence):
    old = route.get('c')
    if not isinstance(key, str) or not key.lower().endswith('.chm') or _chapter_route_invalid(route, old, evidence):
        raise ValueError('historical CHM route is not evidenced')
    return old


def _current_manifest(key, current, entries, evidence):
    now, indexed = current['f'].get(key), entries.get(key)
    if not isinstance(now, dict) or not isinstance(indexed, dict):
        raise ValueError('current CHM route or index is missing')
    new = now.get('c')
    if _chapter_route_invalid(now, new, evidence) or _indexed_manifest_invalid(indexed, new):
        raise ValueError('current CHM route or index is inconsistent')
    return new


def _historical_references(chosen, history, current, entries, evidence):
    references = {path: set() for path in chosen}
    keys = {path: set() for path in chosen}
    for generation, sidecar in history.items():
        if not isinstance(generation, str) or _sidecar_invalid(sidecar):
            raise ValueError('invalid historical sidecar')
        for key, route in sidecar['f'].items():
            if not isinstance(route, dict):
                raise ValueError('invalid historical route')
            target = route.get('f')
            if target is not None and not isinstance(target, str):
                raise ValueError('invalid historical fallback')
            if target not in chosen:
                continue
            old = _historical_manifest(key, route, evidence)
            new = _current_manifest(key, current, entries, evidence)
            references[target].update((old, new))
            keys[target].add(key)
    return references, keys


def verify_route_limit_inputs(rows, selected, history, current, index, evidence):
    """Return exact manifest identities for all selected old/current routes.

    This only constructs a checklist. Callers must freshly GET and hash every
    manifest and require the deployed Reader limit validator to pass; saved
    evidence or a source hash is not evidence of current bytes/readability.
    """
    chosen = _selected_route_targets(rows, selected)
    if not chosen or not isinstance(history, dict) or not history:
        raise ValueError('selected targets or historical routes missing')
    if _sidecar_invalid(current):
        raise ValueError('invalid current sidecar')
    entries = _index_entries(index)
    _check_manifest_evidence(evidence)
    references, keys = _historical_references(chosen, history, current, entries, evidence)
    if any(not links for links in references.values()):
        raise ValueError('selected target lacks a verified historical fallback route')
    manifests = {path: evidence[path] for paths in references.values() for path in paths}
    return {'manifests': dict(sorted(manifests.items())),
            'routes': {path: {'keys': sorted(keys[path]), 'manifests': sorted(references[path])}
                       for path in sorted(chosen)},
            'remote_mutations': 0, 'deletion_authorized': False}


def _check_manifest_identity(path, expected, raw):
    if (not _is_manifest_path(path) or not _is_sha256(expected) or not isinstance(raw, bytes)
            or not raw or len(raw) > chm.READER_CHM_MANIFEST_BYTES or hashlib.sha256(raw).hexdigest() != expected):
        raise ValueError('CHM manifest byte identity differs')


def verify_manifest_bytes(manifest_checklist, raw_by_path):
    """Validate *provided* bytes and deployed size/schema; never fetch or mutate.

    An exact byte mapping is mandatory: omitted, extra, malformed, or larger
    manifests cannot be counted as a pass. This cannot authenticate where the
    caller obtained the bytes or prove chapter bodies/resources are present.
    """
    if (not isinstance(manifest_checklist, dict) or not manifest_checklist
            or not isinstance(raw_by_path, dict) or set(raw_by_path) != set(manifest_checklist)):
        raise ValueError('exact CHM manifest byte inventory differs')
    results = []
    for path, expected in sorted(manifest_checklist.items()):
        raw = raw_by_path[path]
        _check_manifest_identity(path, expected, raw)
        try:
            manifest = json.loads(raw)
            chm.verify_reader_chapter_limits(raw, manifest, path=path)
        except (TypeError, ValueError) as error:
            raise ValueError('selected CHM manifest fails Reader limits') from error
        results.append({'manifest': path, 'sha256': expected, 'bytes': len(raw)})
    return {'manifests': results, 'remote_mutations': 0, 'deletion_authorized': False}
