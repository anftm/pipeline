#!/usr/bin/env python3
"""Narrow CHM EPUB retirement gates and exact, journalled batch helper.

The batch helper is not an execution entry point; callers must establish the
actual four-bucket and two-consumer barriers before invoking it.
"""
import json

try:
    from . import chm_epub_publication_preflight as chm, publish_reader_v3 as publication
except ImportError:
    import chm_epub_publication_preflight as chm
    import publish_reader_v3 as publication


def require_projection_acceptance(plan, reports):
    """Both deployed Readers must acknowledge the planned exact generation."""
    generation = plan['new_v3_generation']
    pointer = json.loads(plan['overrides']['reader-index/v3/current.json'])
    ref = pointer['catalog']
    if pointer.get('generation') != generation or ref.get('sha256') is None:
        raise ValueError('planned CHM Reader pointer is inconsistent')
    if set(reports) != {'hf', 'pages'}:
        raise ValueError('both Reader surfaces must be verified')
    for surface, receipt in reports.items():
        if (receipt.get('version') != 1 or receipt.get('surface') != surface
                or receipt.get('active') is not True or receipt.get('generation') != generation
                or receipt.get('catalog_sha256') != ref['sha256']
                or receipt.get('projection_verified') is not True):
            raise ValueError('Reader surface has not accepted the CHM replacement: ' + surface)
    return {'hf': True, 'pages': True}


def observe_planned_projection(store, client, plan):
    """Read both deployed surfaces and compare their complete planned routes."""
    import gzip
    pointer = json.loads(plan['overrides']['reader-index/v3/current.json'])
    catalog = publication.validate_catalog(json.loads(plan['immutable'][pointer['catalog']['path']]))
    base = json.loads(gzip.decompress(plan['immutable'][catalog['base_sidecar']['path']]))
    expected = publication.project_sidecar(base, catalog)['f']
    urls = {'hf': ('https://voiceofml-search.hf.space/api/reader-v3-status',
                   'https://voiceofml-search.hf.space/api/reader-assets'),
            'pages': ('https://vomebook.github.io/search/data/reader_v3_receipt.json',
                      'https://vomebook.github.io/search/data/reader_assets.json.gz')}
    reports = {}
    for surface, (status_url, projection_url) in urls.items():
        status_response = client.get(status_url, headers={'Cache-Control': 'no-cache'}, timeout=60)
        status_response.raise_for_status()
        receipt = status_response.json()
        response = client.get(projection_url, headers={'Cache-Control': 'no-cache'}, timeout=120)
        response.raise_for_status()
        raw = response.content
        if surface == 'pages':
            if (receipt.get('reader_contract') != 'pdf-reading-v3-v1'
                    or chm.digest(raw) != receipt.get('sidecar_sha256')):
                raise ValueError('Pages sidecar receipt does not match the deployed projection')
            raw = gzip.decompress(raw)
        projection = json.loads(raw)
        if projection.get('v') != 1 or projection.get('f') != expected:
            raise ValueError('Reader surface does not serve the complete planned projection: ' + surface)
        reports[surface] = {**receipt, 'projection_verified': True, 'checked_url': status_url}
    require_projection_acceptance(plan, reports)
    if publication.current(store)[0] != pointer:
        raise ValueError('Reader pointer changed during consumer acceptance')
    return reports


def validate_document_reset_identity(plan, reports):
    """Validate the planned receipt identity without authorizing document GC.

    This intentionally does not replace the existing reset guard's checks of
    registries, current projections, and CCRD controls.
    """
    require_projection_acceptance(plan, reports)
    overrides = plan['overrides']
    immutable = plan['immutable']
    receipt = json.loads(overrides['reader-index/gc/document-reset/withdrawal.json'])
    pointer = json.loads(overrides['reader-index/v3/current.json'])
    catalog = publication.validate_catalog(json.loads(immutable[pointer['catalog']['path']]))

    if (receipt.get('kind') != 'reader-document-reset' or receipt.get('status') != 'withdrawn'
            or pointer.get('generation') != receipt.get('generation') or catalog.get('files')
            or catalog.get('document_reset') != receipt.get('reset_id')
            or catalog.get('base_sidecar') != receipt.get('base_snapshot')):
        raise ValueError('planned document reset receipt and v3 identity disagree')
    return {'document_reset': receipt['reset_id'], 'identity_compatible': True,
            'remote_mutations': 0, 'document_collection_authorized': False}


def _verify_preserved_document_registries(store, sidecar, documents, reset):
    derived_raw = store.read_bytes(reset.PAGES, reset.DERIVED)
    derived = reset.decode(derived_raw)
    if any(reset.is_djvu(entry) for entry in derived['files']):
        raise ValueError('DjVu derived registry was repopulated')
    documents.withdrawn_sidecar(sidecar, derived)
    hashes = {'derived': chm.digest(derived_raw)}
    for name in reset.REGISTRIES:
        raw = store.read_bytes(reset.ASSETS, 'reader-index/' + name)
        if reset.decode(raw).get('files') != {}:
            raise ValueError('document registry was repopulated: ' + name)
        hashes[name] = chm.digest(raw)
    return hashes


def verify_document_reset_prerequisites(store, plan):
    """Verify no document/DjVu route is introduced by the CHM replacement.

    This is a read-only prerequisite, not a request to run the broad document
    collector; its separate preflight retains full authority over that scope.
    """
    import gzip
    try:
        from . import reader_gc_documents as documents, reader_document_reset as reset
    except ImportError:
        import reader_gc_documents as documents
        import reader_document_reset as reset
    receipt = json.loads(plan['overrides'][reset.RECEIPT])
    pointer = json.loads(plan['overrides'][publication.POINTER])
    catalog = publication.validate_catalog(json.loads(plan['immutable'][pointer['catalog']['path']]))
    if (receipt.get('reset_id') != catalog.get('document_reset') or receipt.get('status') != 'withdrawn'
            or receipt.get('generation') != pointer['generation'] or catalog['files']
            or catalog.get('base_sidecar') != receipt.get('base_snapshot')):
        raise ValueError('document reset identity cannot be preserved')
    sidecar = json.loads(gzip.decompress(plan['overrides'][reset.SIDECAR]))
    hashes = _verify_preserved_document_registries(store, sidecar, documents, reset)
    ccrd_path = f"reports/ccrd-ocr-reset/{receipt['reset_id']}/withdrawal.json"
    ccrd_raw = store.read_bytes('vomebook/ccrd-index', ccrd_path)
    if reset.decode(ccrd_raw).get('status') != 'withdrawn':
        raise ValueError('previous OCR withdrawal receipt is not complete')
    try:
        store.read_bytes('vomebook/ccrd-index', 'control/ocr-current.json')
    except FileNotFoundError:
        assert_all_buckets_available(store)
    else:
        raise ValueError('OCR pointer was republished')
    hashes['ccrd_withdrawal'] = chm.digest(ccrd_raw)
    return {'reset_id': receipt['reset_id'], 'registry_sha256': hashes,
            'document_collection_authorized': False, 'remote_mutations': 0}


def verify_prepared_chapter_retention(plan):
    """Every retained current/historical CHM bundle must have an exact root pin."""
    retention = json.loads(plan['overrides']['reader-index/chm-epub-withdrawal-retention.json'])
    if (retention.get('kind') != 'reader-chm-epub-withdrawal-retention'
            or retention.get('inventory_sha256') != plan.get('inventory_sha256')):
        raise ValueError('CHM reading retention root has the wrong identity')
    refs = retention.get('resources')
    if not isinstance(refs, list):
        raise ValueError('CHM reading retention references are missing')
    paths = [(r.get('bucket'), r.get('path')) for r in refs if isinstance(r, dict)]
    if len(paths) != len(refs) or len(paths) != len(set(paths)):
        raise ValueError('CHM reading retention references are invalid or duplicated')
    wanted = {(chm.ASSETS, path) for path in plan['chapter_manifests_to_preserve']}
    if not wanted <= set(paths):
        raise ValueError('CHM reading retention omits a preserved chapter manifest')
    return {'protected_chapter_manifests': len(wanted), 'retention_resources': len(refs)}


def _protected_manifest_hashes(plan):
    import re
    manifests = plan['chapter_manifests_to_preserve']
    if not manifests or len(manifests) != len(set(manifests)):
        raise ValueError('CHM chapter manifest inventory is empty or duplicated')
    retention = json.loads(plan['overrides']['reader-index/chm-epub-withdrawal-retention.json'])
    expected = {r['path']: r['sha256'] for r in retention['resources']
                if r['bucket'] == chm.ASSETS and r['path'] in manifests}
    if set(expected) != set(manifests) or any(not re.fullmatch(r'[0-9a-f]{64}', str(value))
                                               for value in expected.values()):
        raise ValueError('protected CHM manifest hashes are incomplete')
    return manifests, expected


def _valid_chapter_resource_counts(row):
    return (type(row.get('required')) is int and row['required'] >= 2
            and type(row.get('other_resources')) is int and row['other_resources'] >= 0
            and row.get('bundle_objects') == row['required'] + row['other_resources'])


def _check_chapter_evidence_rows(rows, expected):
    import re
    checked = {}
    for row in rows:
        if (not isinstance(row, dict) or row.get('manifest') in checked
                or row.get('manifest') not in expected
                or row.get('manifest_sha256') != expected[row['manifest']]
                or row.get('remote_mutations') != 0
                or not re.fullmatch(r'[0-9a-f]{64}', str(row.get('bundle_paths_sha256', '')))
                or not _valid_chapter_resource_counts(row)):
            raise ValueError('CHM chapter evidence is not bound to protected manifest hashes and resources')
        checked[row['manifest']] = row
    return checked


def require_chapter_evidence(plan, evidence):
    """Bind a complete, independently checked closure to each protected manifest."""
    verify_prepared_chapter_retention(plan)
    manifests, expected = _protected_manifest_hashes(plan)
    rows = evidence.get('results')
    if (evidence.get('remote_mutations') != 0 or evidence.get('manifests') != len(manifests)
            or not isinstance(rows, list) or len(rows) != len(manifests)):
        raise ValueError('preserved CHM chapter closure has not been fully verified')
    checked = _check_chapter_evidence_rows(rows, expected)
    if (set(checked) != set(expected)
            or evidence.get('required_objects') != sum(r['required'] for r in rows)
            or evidence.get('companion_objects') != sum(r['other_resources'] for r in rows)):
        raise ValueError('CHM chapter evidence totals or manifest inventory differ')
    return {'manifests': len(checked), 'required_objects': evidence['required_objects'],
            'companion_objects': evidence['companion_objects'],
            'all_bundle_resources_hashed': evidence.get('all_bundle_resources_hashed') is True}


def verify_originals_and_chapter_retention(before, after, chapter_roots):
    """Prove a bounded metadata transition leaves all unrelated paths intact."""
    expected = set(before)
    observed = set(after)
    if expected != observed:
        raise ValueError('unrelated object inventory changed during CHM retirement')
    for key in expected:
        if before[key] != after[key]:
            raise ValueError('unrelated object identity changed during CHM retirement')
    for root in chapter_roots:
        if not any(path.startswith(root + '/') for bucket, path in observed if bucket == chm.ASSETS):
            raise ValueError('preserved CHM chapter bundle disappeared')
    return {'unrelated_objects_verified': len(expected), 'chapter_roots_verified': len(chapter_roots),
            'remote_mutations': 0}


def before_values(store, paths):
    """Capture exact current bytes for resumable compare-before-write planning."""
    values = {}
    for path in sorted(paths):
        try:
            raw = store.read_bytes(chm.ASSETS, path)
        except FileNotFoundError:
            raw = None
        values[path] = {'present': raw is not None, 'sha256': chm.digest(raw) if raw is not None else None,
                        'bytes': len(raw) if raw is not None else None}
    return values


def enforce_transition(path, current, expected_before, planned_after):
    """Classify a control as original/already-applied; reject every other value."""
    if current == planned_after:
        return 'already-applied'
    if expected_before is None:
        if current is not None:
            raise ValueError('new CHM control unexpectedly exists: ' + path)
    elif current != expected_before:
        raise ValueError('CHM control changed outside the exact plan: ' + path)
    return 'ready'


def require_exact_epub_inventory(plan, rows):
    """A publication plan cannot widen its supplied, independently hashed set."""
    try:
        from . import chm_epub_withdrawal_preview as preview
    except ImportError:
        import chm_epub_withdrawal_preview as preview
    if (plan.get('inventory_sha256') != preview.INVENTORY_SHA256
            or plan.get('target_count') != len(rows) or len(rows) != 972
            or plan.get('target_bytes') != sum(row['bytes'] for row in rows)
            or plan.get('target_bytes') != preview.DATA_BYTES):
        raise ValueError('CHM retirement plan differs from the exact reviewed inventory')
    if len({(row['bucket'], row['path']) for row in rows}) != len(rows):
        raise ValueError('CHM retirement inventory contains duplicates')
    _require_reviewed_inventory_rows(preview, rows)


def _require_reviewed_inventory_rows(preview, rows):
    # Reload the checked-in inventory to bind every supplied row to exact bytes.
    from pathlib import Path
    inventory = preview.load_inventory(Path(__file__).resolve().parents[1] /
                                       'config/chm-history-inventory-20261030.json')
    expected = {(r['bucket'], r['path']): r for r in inventory['targets']}
    if {(r['bucket'], r['path']): r for r in rows} != expected:
        raise ValueError('CHM retirement targets differ from the hashed reviewed inventory')


def require_actual_zero_graph(proof, rows):
    """Never use hypothetical CHM graph evidence as deletion authority."""
    if (proof.get('graph_complete') is not True or proof.get('mode') != 'actual'
            or proof.get('target_count') != len(rows) or proof.get('retained_targets') != 0
            or proof.get('origins') or proof.get('ambiguous_paths') or proof.get('blockers')
            or proof.get('root_recheck_complete') is not True
            or proof.get('reader_acceptance_complete') is not True):
        raise ValueError('actual CHM graph and two-site acceptance have not cleared every target')


def _expected_actual_roots(graph, traversal):
    expected_roots = {(bucket, path) for bucket, files in traversal.files.items()
                      for path in files if graph.is_root(path, bucket)}
    unrecorded = expected_roots - set(traversal.root_hashes) - traversal.retired_roots
    if unrecorded or set(traversal.files) != set(graph.BUCKETS):
        raise ValueError('actual CHM graph did not read every active four-bucket root')
    return expected_roots


def _verify_consumer_identity(reports, reports_after):
    for site in ('hf', 'pages'):
        for field in ('generation', 'catalog_sha256', 'surface'):
            if reports[site].get(field) != reports_after[site].get(field):
                raise ValueError('Reader consumer changed during CHM graph traversal: ' + site)


def _actual_graph_proof(traversal, report, targets, retained, origins, expected_roots):
    return {'mode': 'actual', 'graph_complete': True, 'target_count': len(targets),
            'retained_targets': len(retained), 'origins': origins, 'blockers': [], 'ambiguous_paths': [],
            'root_recheck_complete': True, 'reader_acceptance_complete': True,
            'root_count': len(report['roots']), 'remote_mutations': 0,
            'root_members': [{'bucket': bucket, 'path': path} for bucket, path in sorted(expected_roots)],
            'root_sha256': [{'bucket': b, 'path': p, 'sha256': sha}
                            for (b, p), sha in sorted(traversal.root_hashes.items())],
            'retired_roots': [{'bucket': b, 'path': p} for b, p in sorted(traversal.retired_roots)],
            # Bind nested graph documents as well as top-level controls.
            'closure_sha256': [{'bucket': b, 'path': p, 'sha256': sha}
                               for (b, p), sha in sorted(traversal.loaded_digests.items())]}


def actual_graph_evidence(store, fence, client, rows, plan, *, workers=8, deadline_minutes=300):
    """Build current four-bucket reachability and recheck roots from real bytes."""
    import time
    try:
        from . import reader_gc_graph as graph, reader_gc_collect as collector
    except ImportError:
        import reader_gc_graph as graph
        import reader_gc_collect as collector
    reports = observe_planned_projection(store, client, plan)
    assert_all_buckets_available(store)
    fence.check()
    if hasattr(store, 'read_cache'):
        store.read_cache = None
    store.root_predicate = graph.is_root
    traversal = graph.ReferenceGraph(store, workers=workers, max_rounds=40,
                                     deadline=time.monotonic() + deadline_minutes * 60)
    report = traversal.build()
    if not report.get('graph_complete') or report.get('blockers') or report.get('ambiguous_paths'):
        raise ValueError('actual CHM four-bucket graph is incomplete or ambiguous')
    targets = {(row['bucket'], row['path']) for row in rows}
    retained = targets & traversal.references
    origins = [{'bucket': bucket, 'path': path, 'targets': len(refs & targets)}
               for (bucket, path), refs in traversal.direct.items() if refs & targets]
    fence.check()
    collector.verify_roots(store, traversal)
    reports_after = observe_planned_projection(store, client, plan)
    _verify_consumer_identity(reports, reports_after)
    expected_roots = _expected_actual_roots(graph, traversal)
    proof = _actual_graph_proof(traversal, report, targets, retained, origins, expected_roots)
    return proof, traversal


def validate_delete_batch(rows, batch):
    allowed = {(row['bucket'], row['path']) for row in rows}
    if not batch or len(batch) > 100 or len(batch) != len(set(batch)) or not set(batch) <= allowed:
        raise ValueError('CHM delete batch exceeds the reviewed exact list')
    return True


def _valid_observed_graph_version(tag, observed, ref):
    return (isinstance(tag, str) and len(tag) >= 3 and tag.startswith('"')
            and tag.endswith('"') and not tag.startswith('W/') and tag == observed.get(ref))


def capture_graph_versions(store, traversal, *, omitted=()):
    """Bind every parsed graph document to its GET-time and fresh listed ETag."""
    omitted = set(omitted)
    expected = set(traversal.loaded_digests) - omitted
    observed = getattr(store, 'read_etags', {})
    if not callable(getattr(store, 'list_exact_versions', None)):
        raise RuntimeError('fresh exact graph version listing is unavailable')
    versions = {}
    for bucket in sorted({owner for owner, _ in expected}):
        paths = {path for owner, path in expected if owner == bucket}
        current = store.list_exact_versions(bucket, paths)
        if set(current) != paths:
            raise ValueError('fresh graph version listing is incomplete')
        for path in paths:
            ref = (bucket, path)
            tag = current[path]
            if not _valid_observed_graph_version(tag, observed, ref):
                raise ValueError('graph document changed between read and fresh listing: ' + ':'.join(ref))
            versions[ref] = tag
    if set(versions) != expected:
        raise ValueError('graph closure versions are incomplete')
    return versions


def recheck_graph_versions(store, versions):
    """Compare every closure member with fresh current listing validators."""
    if not versions or not callable(getattr(store, 'list_exact_versions', None)):
        raise ValueError('complete fresh graph versions are required')
    for bucket in sorted({owner for owner, _ in versions}):
        expected = {path: tag for (owner, path), tag in versions.items() if owner == bucket}
        if store.list_exact_versions(bucket, set(expected)) != expected:
            raise ValueError('CHM graph document version changed after traversal: ' + bucket)
    return True


def recheck_graph_sha256(store, digests, *, workers=8):
    """Read and hash every graph document; ETags alone are not content proof."""
    from concurrent.futures import ThreadPoolExecutor
    import re
    if (not isinstance(digests, dict) or not digests or any(
            not isinstance(ref, tuple) or len(ref) != 2
            or any(not isinstance(part, str) or not part for part in ref)
            or not isinstance(digest, str) or not re.fullmatch(r'[0-9a-f]{64}', digest)
            for ref, digest in digests.items())):
        raise ValueError('complete CHM graph SHA-256 evidence is required')
    def check(item):
        ref, expected = item
        if store.digest(*ref) != expected:
            raise ValueError('CHM graph document SHA-256 changed: ' + ':'.join(ref))
    with ThreadPoolExecutor(max_workers=max(1, min(workers, 16))) as pool:
        for _ in pool.map(check, sorted(digests.items())):
            pass
    return True


def recheck_full_root_inventory(store, traversal, *, expected_absent=()):
    """Find roots even in directories that did not exist during the graph scan."""
    try:
        from . import reader_gc_graph as graph
    except ImportError:
        import reader_gc_graph as graph
    if set(traversal.files) != set(graph.BUCKETS):
        raise ValueError('CHM root inventory does not cover all four buckets')
    absent = set(expected_absent)
    predicate = getattr(store, 'root_predicate', None)
    try:
        store.root_predicate = graph.is_root
        for bucket in graph.BUCKETS:
            expected = {path for path in traversal.files[bucket] if graph.is_root(path, bucket)}
            expected -= {path for owner, path in absent if owner == bucket}
            current = {path for path in store.list_files(bucket, ('',)) if graph.is_root(path, bucket)}
            if current != expected:
                raise ValueError('CHM complete root inventory changed: ' + bucket)
    finally:
        store.root_predicate = predicate
    return True


def _check_added_audit_paths(graph, traversal, bucket, added_audit):
    for path in added_audit:
        parent = path.rsplit('/', 1)[0]
        while parent:
            if (bucket, parent) in traversal.trees:
                raise ValueError('CHM audit addition intersects a protected graph tree')
            parent = parent.rsplit('/', 1)[0] if '/' in parent else ''
        if (graph.is_root(path, bucket) or graph.is_manifest(path)
                or (bucket, path) in traversal.references):
            raise ValueError('CHM audit addition intersects the graph closure')


def _added_safe_audit_paths(graph, traversal, bucket, current, expected):
    # Only the operation's exact non-root receipts may appear mid-scan.
    try:
        from . import chm_epub_journal as journal
    except ImportError:
        import chm_epub_journal as journal
    audit = {journal.PLAN, journal.PLAN_SHA, journal.PROGRESS}
    added_audit = (current - expected) & audit
    _check_added_audit_paths(graph, traversal, bucket, added_audit)
    return added_audit


def recheck_complete_graph_inventory(store, traversal, *, expected_absent=()):
    """Refuse reuse if *any* four-bucket member changed after the graph scan.

    Tree references protect existing sibling files, not just graph documents.
    Comparing the complete inventories catches a newly published descendant
    that could otherwise be lost when an in-memory traversal is reused.
    This is deliberately stricter than comparing roots or ETags alone. The
    three exact audit files can first appear while this run records progress;
    they are not graph roots, manifests, or members of any active graph tree.
    No other changes under the journal prefix are ignored.
    """
    try:
        from . import reader_gc_graph as graph
    except ImportError:
        import reader_gc_graph as graph
    if set(traversal.files) != set(graph.BUCKETS):
        raise ValueError('CHM graph inventory does not cover all four buckets')
    absent = set(expected_absent)
    if any(bucket not in graph.BUCKETS for bucket, _ in absent):
        raise ValueError('CHM absent inventory contains an unsupported bucket')
    for bucket in graph.BUCKETS:
        current = store.list_files(bucket, ('',))
        expected = traversal.files[bucket] - {path for owner, path in absent if owner == bucket}
        if bucket == graph.READER_ASSETS_BUCKET:
            current -= _added_safe_audit_paths(graph, traversal, bucket, current, expected)
        if current != expected:
            added = sorted(current - expected)
            missing = sorted(expected - current)
            raise ValueError('CHM complete graph inventory changed: ' + bucket
                             + f' added={len(added)} missing={len(missing)}')
    return True


def _versioned_actual_closure(traversal, proof, versions):
    closure = {(item['bucket'], item['path']): item['sha256'] for item in proof['closure_sha256']}
    roots = {(item['bucket'], item['path']): item['sha256'] for item in proof['root_sha256']}
    members = {(item['bucket'], item['path']) for item in proof['root_members']}
    retired = {(item['bucket'], item['path']) for item in proof['retired_roots']}
    if (len(closure) != len(proof['closure_sha256']) or set(closure) != set(versions)
            or closure != traversal.loaded_digests or len(roots) != len(proof['root_sha256'])
            or not (members - retired) <= set(roots)
            or any(closure.get(key) != digest for key, digest in roots.items())):
        raise ValueError('versioned CHM barrier lacks complete actual graph closure')
    return closure


def recheck_actual_graph_by_version(store, traversal, proof, rows, fence, client, plan, versions,
                                    *, expected_absent=()):
    """Per-batch actual closure SHA-256, version, root, producer and site barrier."""
    try:
        from . import reader_gc_collect as collector
    except ImportError:
        import reader_gc_collect as collector
    require_actual_zero_graph(proof, rows)
    approved = {(row['bucket'], row['path']) for row in rows}
    expected_absent = set(expected_absent)
    if not expected_absent <= approved:
        raise ValueError('CHM reused graph excludes a foreign object')
    closure = _versioned_actual_closure(traversal, proof, versions)
    assert_all_buckets_available(store)
    fence.check()
    collector.verify_roots(store, traversal)
    recheck_graph_versions(store, versions)
    recheck_graph_sha256(store, closure)
    recheck_complete_graph_inventory(store, traversal, expected_absent=expected_absent)
    observe_planned_projection(store, client, plan)
    collector.verify_roots(store, traversal)
    recheck_graph_versions(store, versions)
    fence.check()
    return True


def finish_actual_graph_barrier(store, traversal, proof, rows, fence, client, plan, versions):
    """After a batch, reject root/version/site drift without rehashing for deletion."""
    try:
        from . import reader_gc_collect as collector
    except ImportError:
        import reader_gc_collect as collector
    require_actual_zero_graph(proof, rows)
    closure = {(item['bucket'], item['path']): item['sha256'] for item in proof['closure_sha256']}
    if (len(closure) != len(proof['closure_sha256']) or closure != traversal.loaded_digests
            or set(closure) != set(versions)):
        raise ValueError('CHM post-batch graph closure is incomplete')
    assert_all_buckets_available(store)
    fence.check()
    collector.verify_roots(store, traversal)
    recheck_graph_versions(store, versions)
    recheck_full_root_inventory(store, traversal)
    observe_planned_projection(store, client, plan)
    collector.verify_roots(store, traversal)
    recheck_graph_versions(store, versions)
    fence.check()
    return True


def _live_simulation_roots(store, graph_module, traversal, bucket):
    if bucket == graph_module.ccrd_lifecycle.BUCKET:
        candidates = store.list_files(bucket, ('control/', 'current.json'))
    else:
        parents = {path.rsplit('/', 1)[0] + '/' for path in traversal.root_names.get(bucket, set())
                   if not path.startswith('reader-index/') and '/' in path}
        candidates = store.list_roots(bucket, parents)
    return {path for path in candidates if graph_module.is_root(path, bucket)}


def _recheck_staged_simulation_roots(store, graph_module, traversal, details, applied, is_overlay_path):
    # The overlay models the exact staged roots. Check membership before contents.
    for bucket in traversal.files:
        roots = _live_simulation_roots(store, graph_module, traversal, bucket)
        planned_missing = {path for (owner, path), old in details['live_control_sha256'].items()
                           if owner == bucket and old is None and graph_module.is_root(path, bucket)}
        staged_new = {path for path in applied if is_overlay_path((bucket, path))}
        expected = {path for path in traversal.files[bucket] if graph_module.is_root(path, bucket)}
        expected -= planned_missing - staged_new
        if roots != expected:
            raise ValueError('CHM root inventory changed after staged publication')


def _simulation_live_digests(details, applied):
    current = dict(details['live_control_sha256'])
    for path, raw in (applied or {}).items():
        current[(chm.ASSETS, path)] = chm.digest(raw)
    return current


def _verify_simulation_input(store, ref, expected):
    try:
        actual = store.digest(*ref)
    except FileNotFoundError:
        actual = None
    if actual != expected:
        raise ValueError('CHM live input changed after simulation: ' + ':'.join(ref))


def recheck_simulation_by_version(store, details, fence, *, versions, applied=None, pre_ack_only=False):
    """Revalidate a simulated closure without treating its ETags as content hashes."""
    try:
        from . import reader_gc_collect as collector, reader_gc_graph as graph_module
    except ImportError:
        import reader_gc_collect as collector
        import reader_gc_graph as graph_module
    traversal = details['graph']
    omitted = details['overlay_paths']
    if pre_ack_only and applied is not None:
        raise ValueError('pre-ack-only CHM check cannot authorize applied controls')
    if set(versions) != set(traversal.loaded_digests) - omitted:
        raise ValueError('versioned CHM simulation does not bind its entire closure')
    assert_all_buckets_available(store)
    fence.check()
    if not applied:
        collector.verify_roots(traversal.store, traversal)
    else:
        _recheck_staged_simulation_roots(store, graph_module, traversal, details, applied,
                                       lambda ref: ref in omitted)
    for ref, digest in sorted(_simulation_live_digests(details, applied).items()):
        _verify_simulation_input(store, ref, digest)
    recheck_graph_versions(store, versions)
    if not pre_ack_only:
        recheck_graph_sha256(store, {ref: traversal.loaded_digests[ref] for ref in versions})
    _recheck_simulation_root_inventory(store, traversal, details, applied)
    recheck_graph_versions(store, versions)
    fence.check()
    return True


def _recheck_simulation_root_inventory(store, traversal, details, applied):
    absent = {ref for ref, original in details['live_control_sha256'].items()
              if original is None and ref[1] not in (applied or {})}
    recheck_full_root_inventory(store, traversal, expected_absent=absent)


def recheck_actual_graph(store, traversal, proof, rows, fence, client, plan):
    """Repeat root membership and SHA checks immediately before deletion."""
    from concurrent.futures import ThreadPoolExecutor
    try:
        from . import reader_gc_collect as collector
    except ImportError:
        import reader_gc_collect as collector
    require_actual_zero_graph(proof, rows)
    assert_all_buckets_available(store)
    fence.check()
    collector.verify_roots(store, traversal)
    expected = {(row['bucket'], row['path']): row['sha256'] for row in proof['root_sha256']}
    closure = {(row['bucket'], row['path']): row['sha256'] for row in proof['closure_sha256']}
    members = {(row['bucket'], row['path']) for row in proof['root_members']}
    retired = {(row['bucket'], row['path']) for row in proof['retired_roots']}
    if (not (members - retired) <= set(expected) or len(expected) != len(proof['root_sha256'])
            or len(closure) != len(proof['closure_sha256'])
            or any(closure.get(key) != value for key, value in expected.items())):
        raise ValueError('CHM root fingerprint evidence is incomplete')
    def check(item):
        ref, digest = item
        if store.digest(*ref) != digest:
            raise ValueError('CHM graph document changed before deletion: ' + ':'.join(ref))
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(check, sorted(closure.items())))
    observe_planned_projection(store, client, plan)
    return True


def recheck_simulation_inputs(store, details, fence, *, applied=None):
    """Bind a proposed transition to the still-current real graph inputs."""
    from concurrent.futures import ThreadPoolExecutor
    try:
        from . import reader_gc_collect as collector, reader_gc_graph as graph_module
    except ImportError:
        import reader_gc_collect as collector
        import reader_gc_graph as graph_module
    graph = details['graph']
    assert_all_buckets_available(store)
    fence.check()
    if not applied:
        collector.verify_roots(graph.store, graph)
    else:
        _recheck_staged_simulation_roots(store, graph_module, graph, details, applied,
                                       lambda ref: ref in details['overlay_paths'])
    originals = _simulation_live_digests(details, applied)

    def verify(item):
        _verify_simulation_input(store, *item)
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(verify, sorted(originals.items())))
        list(pool.map(verify, [(ref, graph.loaded_digests[ref])
                              for ref in sorted(set(graph.loaded_digests) - details['overlay_paths'])]))
    fence.check()
    return True


def verify_live_chm_controls(store, plan):
    """Require every staged CHM publication control to match the exact plan."""
    assert_all_buckets_available(store)
    for path, expected in plan['overrides'].items():
        if store.read_bytes(chm.ASSETS, path) != expected:
            raise ValueError('live CHM control differs from the approved plan: ' + path)
    for path, expected in plan['immutable'].items():
        if store.read_bytes(chm.ASSETS, path) != expected:
            raise ValueError('live CHM immutable replacement differs from the approved plan: ' + path)
    return True


def verify_live_chm_controls_before_retirement(store, plan, staged):
    """Verify the exact unacknowledged projection plus its immutable snapshots."""
    assert_all_buckets_available(store)
    for path, raw in {**plan['immutable'], **staged}.items():
        if store.read_bytes(chm.ASSETS, path) != raw:
            raise ValueError('staged CHM replacement changed before acknowledgment: ' + path)
    return True


def verify_live_processing_controls(store, updates):
    assert_all_buckets_available(store)
    for path, item in updates.items():
        if store.read_bytes(chm.ASSETS, path) != item['after']:
            raise ValueError('live CHM processing protection differs: ' + path)
    return True


def verify_live_chapter_reader_limits(store, plan, state, updates, *, workers=4):
    """Revalidate saved manifest bytes and deployed-reader limits before a resume.

    The original saved evidence predates the Reader-limit guard. Never trust a
    cached size or a user-provided replacement: bind each fresh read to the
    recorded manifest SHA-256 and fail the entire transaction on any mismatch,
    unsupported size, missing evidence, or inaccessible bucket. A read-only
    audit is not a substitute for this check in the active isolation window.
    """
    from concurrent.futures import ThreadPoolExecutor
    assert_all_buckets_available(store)
    require_chapter_evidence(plan, state.get('chapter_evidence') or {})
    evidence = state['chapter_evidence']['results'] + [item['chapter'] for item in updates.values()]
    expected = {item['manifest']: item['manifest_sha256'] for item in evidence}
    if len(expected) != len(evidence) or set(expected) != set(plan['chapter_manifests_to_preserve']) | {
            item['chapter']['manifest'] for item in updates.values()}:
        raise ValueError('CHM Reader limit evidence is incomplete or duplicated')
    def verify(item):
        path, digest = item
        raw = store.read_bytes(chm.ASSETS, path)
        if chm.digest(raw) != digest:
            raise ValueError('protected CHM manifest changed before Reader limit check: ' + path)
        try:
            manifest = json.loads(raw)
            chm.verify_reader_chapter_limits(raw, manifest, path=path)
        except (TypeError, ValueError) as error:
            raise ValueError('protected CHM manifest is not Reader-compatible: ' + path) from error
    with ThreadPoolExecutor(max_workers=max(1, min(workers, 8))) as pool:
        for _ in pool.map(verify, sorted(expected.items())):
            pass
    assert_all_buckets_available(store)
    return {'manifests': len(expected), 'reader_compatible': True, 'remote_mutations': 0}


def verify_retired_rollback_aliases(store, plan):
    """Exercise the production rollback resolver without changing a pointer."""
    for generation, alias in plan['rollback_aliases'].items():
        path = f'reader-index/v3/generations/{generation}/catalog.json'
        original = store.read_bytes(chm.ASSETS, path)
        ref = publication.metadata(chm.ASSETS, path, original)
        if chm.resolve_retired_rollback(store, ref) != alias:
            raise ValueError('CHM rollback alias does not resolve: ' + generation)
    return True


def _verify_rollback_replacement(plan, generation, old_catalog, alias, retained_paths):
    if (alias['bucket'], alias['path']) not in retained_paths:
        raise ValueError('CHM rollback replacement is not protected by the retirement root')
    raw = plan['immutable'].get(alias['path'])
    if raw is None or chm.digest(raw) != alias['sha256'] or len(raw) != alias['bytes']:
        raise ValueError('CHM rollback replacement catalog checksum mismatch')
    replacement = publication.validate_catalog(json.loads(raw))
    if replacement.get('rollback_target') != generation or replacement['files'] != old_catalog['files']:
        raise ValueError('CHM rollback replacement changes unrelated v3 overrides')
    return replacement


def _verify_rollback_replacement_base(plan, base_ref, targets):
    import gzip
    packed = plan['immutable'].get(base_ref['path'])
    if packed is None or chm.digest(packed) != base_ref['sha256'] or len(packed) != base_ref['bytes']:
        raise ValueError('CHM rollback replacement sidecar checksum mismatch')
    base = json.loads(gzip.decompress(packed))
    if any(isinstance(value, str) and value in targets for mapping in base['f'].values()
           if isinstance(mapping, dict) for value in mapping.values()):
        raise ValueError('CHM rollback replacement still contains an approved EPUB')


def validate_preserved_catalog_roots(plan, old_catalogs, rows):
    """Every withdrawn v3 root must have an independently verified successor."""
    targets = {row['path'] for row in rows}
    aliases = plan.get('rollback_aliases', {})
    if set(aliases) != set(old_catalogs):
        raise ValueError('CHM rollback history does not have exact replacement aliases')
    journal = json.loads(plan['overrides']['reader-index/v3/retirement.json'])
    retained_paths = {(ref['bucket'], ref['path']) for ref in journal['resources']}
    for generation, old_catalog in old_catalogs.items():
        publication.validate_catalog(old_catalog)
        alias = aliases[generation]
        replacement = _verify_rollback_replacement(plan, generation, old_catalog, alias, retained_paths)
        _verify_rollback_replacement_base(plan, replacement['base_sidecar'], targets)
        expected_retired = {f'reader-index/v3/generations/{generation}/catalog.json',
                            f'reader-index/v3/promotions/{generation}.json'}
        if not expected_retired <= set(journal.get('retired_paths', [])):
            raise ValueError('CHM old history roots were not explicitly retired')
        if journal.get('rollback_replacements', {}).get(generation) != alias:
            raise ValueError('CHM rollback alias is not recorded in the history journal')
    return True


def load_plan_history_catalogs(store, plan):
    """All original roots, including intermediate publications, need aliases."""
    generations = plan.get('history_generations')
    if generations is None:
        generations = sorted({plan['current_v3_generation'], plan['old_v3_generation']})
    if (not isinstance(generations, list) or generations != sorted(set(generations))
            or set(generations) != set(plan.get('rollback_aliases', {}))
            or not {plan['current_v3_generation'], plan['old_v3_generation']} <= set(generations)):
        raise ValueError('CHM saved history inventory does not bind every rollback alias')
    catalogs = {}
    for generation in generations:
        path = f'reader-index/v3/generations/{generation}/catalog.json'
        value = publication.validate_catalog(json.loads(store.read_bytes(chm.ASSETS, path)))
        if value['generation'] != generation:
            raise ValueError('historical Reader catalog identity changed')
        catalogs[generation] = value
    return catalogs


def validate_old_base_routes(store, plan, old_catalogs, rows):
    """Compare sanitized rollback bases with independently verified originals."""
    import gzip
    targets = {row['path'] for row in rows}
    for generation, old_catalog in old_catalogs.items():
        old_base = publication.pinned_base(store, old_catalog, None)
        expected, _ = chm.sanitize_historical_v3_base(old_base, targets)
        alias_ref = plan['rollback_aliases'][generation]
        replacement = publication.validate_catalog(json.loads(plan['immutable'][alias_ref['path']]))
        actual = json.loads(gzip.decompress(plan['immutable'][replacement['base_sidecar']['path']]))
        if actual != expected:
            raise ValueError('sanitized rollback changes preserved historical routes: ' + generation)
    return True


def confirm_initial_snapshot(store, plan):
    """Capture original control hashes without accepting changes since planning."""
    assert_all_buckets_available(store)
    paths = set(plan['overrides']) | set(plan['immutable'])
    values = before_values(store, paths)
    expected = {**plan['index_hashes_before'], chm.SIDECAR: plan['sidecar_sha256_before'],
                chm.CATALOG: plan['catalog_sha256_before']}
    # Source pointer formatting may differ; compare decoded identity separately.
    live_pointer, _ = publication.current(store)
    if live_pointer != plan['v3_pointer_before']:
        raise ValueError('Reader pointer moved after CHM planning')
    for path, digest in expected.items():
        if values[path]['sha256'] != digest:
            raise ValueError('CHM control changed after planning: ' + path)
    for path, raw in plan['immutable'].items():
        if values[path]['present'] and values[path]['sha256'] != chm.digest(raw):
            raise ValueError('CHM immutable replacement conflicts: ' + path)
    catalog_raw = store.read_bytes(chm.ASSETS, chm.CATALOG)
    if chm.digest(catalog_raw) != values[chm.CATALOG]['sha256']:
        raise ValueError('CHM base catalog changed while capturing recovery state')
    values[chm.CATALOG]['raw'] = catalog_raw.decode('utf-8')
    return values


def store_immutable_replacements(store, plan, fence, checkpoint):
    """Upload only content-addressed CHM replacement snapshots/catalogs."""
    for path, raw in sorted(plan['immutable'].items()):
        fence.check()
        publication.immutable_put(store, chm.ASSETS, path, raw)
        checkpoint('immutable-replacement-verified', path)


def apply_exact_controls(store, plan, before, paths, fence, checkpoint):
    """Apply approved controls one by one, accepting idempotent retries only."""
    if len(paths) != len(set(paths)) or any(path not in plan['overrides'] for path in paths):
        raise ValueError('CHM control write exceeds the approved plan')
    for path in paths:
        fence.check()
        raw = plan['overrides'][path]
        if compare_before_write(store, path, before[path]['sha256'], raw):
            store.put_bytes(chm.ASSETS, path, raw)
        if store.read_bytes(chm.ASSETS, path) != raw:
            raise ValueError('CHM control readback differs after publication: ' + path)
        checkpoint('control-verified', path)


def validate_publication_order(plan, receipt_state):
    """Do not release old CHM references until both real surfaces accept."""
    staged = set(receipt_state.get('staged_controls', []))
    post = set(receipt_state.get('post_ack_controls', []))
    allowed_pre_ack = {chm.SIDECAR, chm.CATALOG, 'reader-index/v3/current.json',
                       f"reader-index/v3/promotions/{plan['new_v3_generation']}.json",
                       'reader-index/chm-epub-withdrawal-retention.json'}
    if not staged <= allowed_pre_ack or post & staged:
        raise ValueError('CHM publication checkpoint contains an invalid phase')
    if post and receipt_state.get('both_surfaces_accepted') is not True:
        raise ValueError('CHM history references cannot retire before both surfaces accept')
    if receipt_state.get('delete_started') and not receipt_state.get('actual_graph_verified'):
        raise ValueError('CHM deletion cannot start before the actual graph barrier')
    return True


def staged_pre_ack_controls(plan, before):
    """Derive exact staged bytes deterministically for publication and recovery."""
    pointer_path = 'reader-index/v3/current.json'
    catalog = json.loads(plan['overrides'][chm.CATALOG])
    # Before both deployments acknowledge, retain the old base generation's
    # original complete reference set and snapshot unchanged. The post-ack
    # plan sanitizes that generation only after the consumer handoff.
    old_catalog = json.loads(before[chm.CATALOG]['raw'].encode('utf-8'))
    for generation, entry in old_catalog['generations'].items():
        if generation not in catalog['generations']:
            continue  # Already acknowledged/retired before this operation.
        desired = catalog['generations'][generation]
        catalog['generations'][generation] = {**entry, 'status': desired['status'],
            **({'superseded_at': desired['superseded_at']} if desired.get('superseded_at') else {})}
    for generation, entry in catalog['generations'].items():
        if generation == plan['base_generation']:
            entry['acks'] = {'hf': False, 'pages': False}
        elif entry.get('status') == 'superseded':
            entry.pop('replacement_acks', None)
    promotion_path = f"reader-index/v3/promotions/{plan['new_v3_generation']}.json"
    promotion = json.loads(plan['overrides'][promotion_path])
    promotion['acks'] = {'hf': False, 'pages': False}
    staged = {chm.SIDECAR: plan['overrides'][chm.SIDECAR],
              chm.CATALOG: publication.encode(catalog), promotion_path: publication.encode(promotion),
              'reader-index/chm-epub-withdrawal-retention.json':
                  plan['overrides']['reader-index/chm-epub-withdrawal-retention.json'],
              pointer_path: plan['overrides'][pointer_path]}
    return staged


def _write_staged_control(store, path, raw, current, before):
    if current == raw:
        return
    if current is None and before[path]['present']:
        raise ValueError('original CHM control disappeared: ' + path)
    if current is not None and chm.digest(current) != before[path]['sha256']:
        raise ValueError('CHM control moved during publication: ' + path)
    store.put_bytes(chm.ASSETS, path, raw)


def apply_pre_ack_publication(store, plan, before, fence, checkpoint, *, on_pointer_committed=None):
    """Publish replacement Reader pointer while keeping old history live."""
    pointer_path = 'reader-index/v3/current.json'
    planned_pointer = json.loads(plan['overrides'][pointer_path])
    live_pointer, _ = publication.current(store)
    if live_pointer not in (plan['v3_pointer_before'], planned_pointer):
        raise ValueError('Reader pointer moved before CHM publication')
    staged = staged_pre_ack_controls(plan, before)
    promotion_path = f"reader-index/v3/promotions/{plan['new_v3_generation']}.json"
    def apply(path):
        fence.check()
        raw = staged[path]
        current = store.read_bytes(chm.ASSETS, path) if before[path]['present'] else None
        # A prior interrupted run may already have uploaded the exact staged
        # bytes even when the original control did not exist.
        if current is None:
            try:current = store.read_bytes(chm.ASSETS, path)
            except FileNotFoundError:pass
        _write_staged_control(store, path, raw, current, before)
        if store.read_bytes(chm.ASSETS, path) != raw:
            raise ValueError('staged CHM control readback differs: ' + path)
        checkpoint('pre-ack-control-verified', path)
    # The protection root must exist before the first replacement catalog:
    # an otherwise unreferenced v3 catalog is itself discovered as a GC root.
    apply('reader-index/chm-epub-withdrawal-retention.json')
    store_immutable_replacements(store, plan, fence, checkpoint)
    for path in (promotion_path, chm.SIDECAR, chm.CATALOG):
        apply(path)
    if on_pointer_committed is not None:
        # Dispatch immediately after the pointer readback, before the durable
        # checkpoint PUT can be interrupted. Recovery can then observe both
        # surfaces and does not have to assume a POST outcome.
        fence.check()
        raw = staged[pointer_path]
        try:
            current = store.read_bytes(chm.ASSETS, pointer_path)
        except FileNotFoundError:
            current = None
        _write_staged_control(store, pointer_path, raw, current, before)
        if store.read_bytes(chm.ASSETS, pointer_path) != raw or publication.current(store)[0] != planned_pointer:
            raise ValueError('planned CHM Reader pointer did not publish')
        on_pointer_committed()
        checkpoint('pre-ack-control-verified', pointer_path)
    else:
        apply(pointer_path)
    if publication.current(store)[0] != planned_pointer:
        raise ValueError('planned CHM Reader pointer did not publish')
    return staged


def validate_reference_handoff(before, plan, rows):
    """Before acknowledgement no current or rollback route may be dropped."""
    import gzip
    old_sidecar = json.loads(gzip.decompress(before[chm.SIDECAR]))
    new_sidecar = json.loads(gzip.decompress(plan['overrides'][chm.SIDECAR]))
    expected, _ = chm.sanitize_historical_v3_base(old_sidecar, {r['path'] for r in rows})
    if new_sidecar != expected:
        raise ValueError('CHM handoff changes unrelated Reader routes')
    old_catalog = json.loads(before[chm.CATALOG])
    planned = json.loads(plan['overrides'][chm.CATALOG])
    old_id = old_catalog['current']['generation']
    prior = old_catalog['generations'][old_id]
    replacement = planned['generations'][old_id]
    previous_refs = {(r['bucket'], r['path']) for r in prior['references']}
    replacement_refs = {(r['bucket'], r['path']) for r in replacement['references']}
    target_refs = {(r['bucket'], r['path']) for r in rows}
    if previous_refs - replacement_refs != previous_refs & target_refs or replacement_refs - previous_refs:
        raise ValueError('CHM base history loses unrelated resource references')
    if plan['v3_pointer_before']['generation'] != plan['current_v3_generation']:
        raise ValueError('CHM handoff parent generation changed')
    verify_prepared_chapter_retention(plan)
    return True


def validate_chm_index_transition(before_indexes, planned_indexes, rows, sidecar, *, missing_processing,
                                  generation, acknowledged_generations):
    """Recompute every chapter-index update from exact pre-operation bytes."""
    # Catalog generation identity is immaterial to the index comparison; the
    # same canonical sidecar builds a deterministic temporary base catalog.
    catalog, _ = publication.reader_lifecycle.catalog_generation(sidecar)
    original = {path: json.loads(raw) for path, raw in before_indexes.items()}
    result = chm.synchronize_indexes(original, sidecar, catalog, rows, missing_processing,
                    current_generation=generation, receipts=acknowledged_generations)
    if set(planned_indexes) != set(result['indexes']):
        raise ValueError('planned CHM index inventory differs from recomputed scope')
    for path, expected in result['indexes'].items():
        if json.loads(planned_indexes[path]) != expected:
            raise ValueError('planned CHM index changes unapproved fields: ' + path)
    return {'indexes_verified': len(planned_indexes), 'remote_mutations': 0}


def apply_acknowledged_controls(store, plan, before, staged, client, fence, checkpoint):
    """After real consumer acceptance, retire only the planned CHM references."""
    reports = observe_planned_projection(store, client, plan)
    require_projection_acceptance(plan, reports)
    journal = 'reader-index/v3/retirement.json'
    pointer = 'reader-index/v3/current.json'
    promotion = f"reader-index/v3/promotions/{plan['new_v3_generation']}.json"
    # These controls were published in a deliberately unacknowledged form.
    # Verify their exact bytes before applying the acknowledged replacement.
    for path in (chm.CATALOG, promotion):
        fence.check()
        try:
            current = store.read_bytes(chm.ASSETS, path)
        except FileNotFoundError:
            assert_all_buckets_available(store)
            raise ValueError('staged CHM acknowledgment disappeared: ' + path) from None
        desired = plan['overrides'][path]
        if current not in (staged[path], desired):
            raise ValueError('staged CHM acknowledgment changed: ' + path)
        if current != desired:
            store.put_bytes(chm.ASSETS, path, desired)
        if store.read_bytes(chm.ASSETS, path) != desired:
            raise ValueError('CHM acknowledgment readback differs: ' + path)
        checkpoint('acknowledgment-verified', path)
    untouched = {chm.SIDECAR, pointer, chm.CATALOG, promotion,
                 'reader-index/chm-epub-withdrawal-retention.json'}
    ordered = sorted(set(plan['overrides']) - untouched - {journal}) + [journal]
    apply_exact_controls(store, plan, before, ordered, fence, checkpoint)
    verify_live_chm_controls(store, plan)
    return ordered


def verify_exact_epub_targets(store, rows, *, workers=8):
    """Read every reviewed EPUB and verify its exact length and SHA-256."""
    from concurrent.futures import ThreadPoolExecutor
    assert_bucket_available(store)
    def check(row):
        raw = store.read_bytes(row['bucket'], row['path'])
        if len(raw) != row['bytes'] or chm.digest(raw) != row['sha256']:
            raise ValueError('CHM EPUB target changed: ' + row['path'])
        return len(raw)
    with ThreadPoolExecutor(max_workers=max(1, min(workers, 16))) as pool:
        total = sum(pool.map(check, rows))
    if total != sum(row['bytes'] for row in rows):
        raise ValueError('CHM EPUB target byte total changed')
    return {'verified_objects': len(rows), 'verified_bytes': total, 'remote_mutations': 0}


def _verify_processing_update_payload(path, entry, item):
    try:
        prior_raw = item['before_raw'].encode('utf-8')
        prior = json.loads(prior_raw)
        after = json.loads(item['after'])
    except (KeyError, AttributeError, ValueError) as error:
        raise ValueError('CHM processing recovery bytes are invalid: ' + path) from error
    chapter_ref = {'bucket': chm.ASSETS, 'root': entry['chapter_root']}
    target_ref = {'bucket': chm.ASSETS, 'root': entry['target_root']}
    if chm.digest(prior_raw) != entry['sha256'] or prior.get('resources') != [chapter_ref, target_ref]:
        raise ValueError('CHM processing owner no longer has reviewed resources: ' + path)
    expected_after = dict(prior)
    expected_after['resources'] = [chapter_ref]
    expected_after['withdrawal'] = {'kind': 'explicit-chm-epub-withdrawal',
        'inventory_sha256': chm.preview.INVENTORY_SHA256, 'original_sha256': entry['sha256'],
        'removed_root_count': 1}
    if after != expected_after:
        raise ValueError('CHM processing update changes a protected chapter or other field: ' + path)


def _publish_processing_update(store, path, entry, item, checkpoint):
    try:
        current = store.read_bytes(chm.ASSETS, path)
    except FileNotFoundError:
        assert_all_buckets_available(store)
        raise ValueError('CHM processing owner disappeared: ' + path) from None
    if current != item['after'] and chm.digest(current) != entry['sha256']:
        raise ValueError('CHM processing owner changed before update: ' + path)
    _verify_processing_update_payload(path, entry, item)
    if current != item['after']:
        checkpoint('processing-update-submitted', path)
        store.put_bytes(chm.ASSETS, path, item['after'])
    if store.read_bytes(chm.ASSETS, path) != item['after']:
        raise ValueError('CHM processing update readback mismatch: ' + path)
    checkpoint('processing-update-verified', path)


def apply_processing_protection_updates(store, rows, fence, client, plan, updates, checkpoint, *, deleted=()):
    """After both Readers accept, narrow only the exact failed-upload roots."""
    inventory = chm.processing_protection_inventory()
    expected = {row['path']: row for row in inventory['records']}
    if set(updates) != set(expected):
        raise ValueError('CHM processing update differs from the reviewed owner inventory')
    targets = {row['path'] for row in rows}
    for path, item in sorted(updates.items()):
        entry = expected[path]
        if item.get('before_sha256') != entry['sha256'] or not isinstance(item.get('after'), bytes):
            raise ValueError('CHM processing update identity differs: ' + path)
        target = entry['target_root'] + '/document.epub'
        expected_tree = set() if target in deleted else {target}
        if target not in targets or store.list_files(chm.ASSETS, (entry['target_root'] + '/',)) != expected_tree:
            raise ValueError('CHM processing target root changed: ' + path)
        fence.check()
        chm.verify_processing_owner_run(fence.api, inventory)
        observe_planned_projection(store, client, plan)
        _publish_processing_update(store, path, entry, item, checkpoint)
    return True


def _verify_chapter_bundle_inventory(row, current):
    if len(current) != row['count'] or chm.digest(publication.encode(sorted(current))) != row['paths_sha256']:
        raise ValueError('preserved CHM chapter bundle inventory changed: ' + row['root'])


def require_initial_chapter_inventory(store, bundles):
    """All previously checked chapter/resource paths must remain present."""
    from concurrent.futures import ThreadPoolExecutor
    import re
    roots = [row.get('root') for row in bundles]
    qualified = all(isinstance(root, str) and re.fullmatch(
        r'chapters/ebook/chm/[0-9a-f]{64}/[0-9a-f]{16}', root) for root in roots)
    if qualified and roots and len(roots) == len(set(roots)) and callable(getattr(store, 'list_files', None)):
        # One new full-tree listing covers every exact bundle. No prior graph
        # inventory or cached evidence is accepted as preservation proof.
        listed = chm.list_chapter_bundle_paths(store, roots)
        for row in bundles:
            _verify_chapter_bundle_inventory(row, listed[row['root']])
        return True

    def verify(row):
        current = store.list_files(chm.ASSETS, (row['root'] + '/',))
        _verify_chapter_bundle_inventory(row, current)

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(verify, bundles))
    return True


def verify_predelete_chapter_inventory(store, proof, processing_updates):
    """All previously checked chapter/resource paths must remain present."""
    require_initial_chapter_inventory(store, proof['chapter_bundles'])
    for path, item in processing_updates.items():
        if store.read_bytes(chm.ASSETS, path) != item['after']:
            raise ValueError('preserved CHM chapter protection changed: ' + path)
    return True


def _submitted_epub_targets(rows, batches):
    submitted = set()
    for batch in batches:
        refs = [(batch.get('bucket'), path) for path in batch.get('paths', [])]
        validate_delete_batch(rows, refs)
        if batch.get('status') not in {'submitted', 'verified-absent'} or submitted & set(refs):
            raise ValueError('CHM deletion receipt has conflicting batches')
        submitted.update(refs)
    return submitted


def reconcile_epub_deletions(store, rows, batches, *, workers=8):
    """Count direct absence only for targets previously submitted durably."""
    from concurrent.futures import ThreadPoolExecutor
    assert_bucket_available(store)
    approved = {(row['bucket'], row['path']) for row in rows}
    submitted = _submitted_epub_targets(rows, batches)

    def check(row):
        try:
            raw = store.read_bytes(row['bucket'], row['path'])
        except FileNotFoundError:
            return False
        if len(raw) != row['bytes'] or chm.digest(raw) != row['sha256']:
            raise ValueError('CHM EPUB target changed during recovery: ' + row['path'])
        return True
    with ThreadPoolExecutor(max_workers=max(1, min(workers, 16))) as pool:
        present = list(pool.map(check, rows))
    missing = {(r['bucket'], r['path']) for r, exists in zip(rows, present) if not exists}
    if not missing <= submitted or not submitted <= approved:
        raise ValueError('an unsubmitted CHM EPUB target is missing')
    verified = {(batch['bucket'], path) for batch in batches if batch['status'] == 'verified-absent'
                for path in batch['paths']}
    if not verified <= missing:
        raise ValueError('a previously deleted CHM EPUB was republished')
    return {'present_objects': sum(present), 'confirmed_absent_objects': len(missing),
            'confirmed_absent_bytes': sum(row['bytes'] for row, exists in zip(rows, present) if not exists),
            'missing': missing}


def assert_bucket_available(store):
    """A missing/inaccessible bucket is not evidence that EPUBs were deleted."""
    check = getattr(store, 'assert_chm_bucket_available', None)
    if not callable(check) or check() is not True:
        raise RuntimeError('CHM bucket availability was not independently verified')


def assert_all_buckets_available(store):
    check = getattr(store, 'assert_buckets_available', None)
    if not callable(check):
        raise RuntimeError('four-bucket availability was not independently verified')
    check()


def validate_staged_plan(plan, rows):
    """Reject an incomplete or out-of-scope saved CHM plan before publication."""
    import re
    require_exact_epub_inventory(plan, rows)
    if plan.get('kind') != 'chm-epub-withdrawal-plan':
        raise ValueError('unexpected CHM plan kind')
    overrides, immutable = plan.get('overrides'), plan.get('immutable')
    if not isinstance(overrides, dict) or not isinstance(immutable, dict):
        raise ValueError('CHM plan control maps are missing')
    new_generation = plan.get('new_v3_generation')
    if not re.fullmatch(r'[0-9a-f]{64}', str(new_generation)):
        raise ValueError('invalid planned Reader generation')
    fixed = {chm.SIDECAR, chm.CATALOG, 'reader-index/v3/current.json', 'reader-index/v3/retirement.json',
             'reader-index/reader_gc_consumers.json', 'reader-index/gc/document-reset/withdrawal.json',
             'reader-index/chm-epub-withdrawal-retention.json',
             f'reader-index/v3/promotions/{new_generation}.json',
             chm.INDEX, *(f'{chm.INDEX_PREFIX}index-0{i}.json' for i in range(8))}
    if set(overrides) != fixed or any(not isinstance(value, bytes) for value in overrides.values()):
        raise ValueError('CHM plan modifies an unexpected control path')
    for path, raw in immutable.items():
        _validate_planned_immutable_object(path, raw)
    _validate_planned_pointer(overrides, immutable, new_generation)
    return True


def _validate_planned_immutable_object(path, raw):
    import re
    if (not isinstance(raw, bytes) or not (re.fullmatch(
            r'reader-index/snapshots/[0-9a-f]{64}/reader_assets\.json\.gz', path)
            or re.fullmatch(r'reader-index/generations/[0-9a-f]{32}/reader_assets\.json\.gz', path)
            or re.fullmatch(r'reader-index/v3/generations/[0-9a-f]{64}/catalog\.json', path))):
        raise ValueError('CHM plan contains an unexpected immutable object')
    if path.startswith('reader-index/snapshots/') and path.split('/')[2] != chm.digest(raw):
        raise ValueError('planned CHM immutable sidecar checksum mismatch')
    if path.startswith('reader-index/v3/generations/'):
        generation = path.split('/')[3]
        if publication.validate_catalog(json.loads(raw))['generation'] != generation:
            raise ValueError('planned CHM immutable catalog identity mismatch')


def _validate_planned_pointer(overrides, immutable, new_generation):
    pointer = json.loads(overrides['reader-index/v3/current.json'])
    if pointer.get('generation') != new_generation:
        raise ValueError('planned CHM pointer generation mismatch')
    ref = pointer.get('catalog', {})
    raw = immutable.get(ref.get('path'))
    if raw is None or len(raw) != ref.get('bytes') or chm.digest(raw) != ref.get('sha256'):
        raise ValueError('planned CHM catalog pointer checksum mismatch')
    publication.validate_catalog(json.loads(raw))


def compare_before_write(store, path, before_digest, after):
    """Return whether an exact CHM control still needs its planned update."""
    assert_bucket_available(store)
    try:
        current = store.read_bytes(chm.ASSETS, path)
    except FileNotFoundError:
        current = None
    if current == after:
        return False
    if before_digest is None:
        if current is not None:
            raise ValueError('new CHM control appeared after planning: ' + path)
    elif current is None or chm.digest(current) != before_digest:
        raise ValueError('CHM control changed after planning: ' + path)
    return True


def _validate_epub_batch_options(batch_size, max_new_batches, barrier):
    if not 1 <= batch_size <= 100:
        raise ValueError('invalid CHM deletion batch size')
    if max_new_batches is not None and (type(max_new_batches) is not int or max_new_batches < 1):
        raise ValueError('invalid CHM per-stage batch limit')
    if not callable(barrier):
        raise ValueError('CHM per-batch root and consumer barrier is required')


def _epub_deletion_work(rows, progress, batch_size):
    submitted = {(batch['bucket'], path) for batch in progress for path in batch['paths']}
    remaining = [row for row in rows if (row['bucket'], row['path']) not in submitted]
    work = list(progress)
    for start in range(0, len(remaining), batch_size):
        work.append({'bucket': chm.ASSETS, 'paths': [row['path'] for row in remaining[start:start + batch_size]],
                     'status': 'new'})
    return work


def _verify_epub_batch_targets(store, batch, refs, by_key):
    existing = []
    for ref in refs:
        row = by_key[ref]
        try:
            raw = store.read_bytes(*ref)
        except FileNotFoundError:
            if batch['status'] == 'new':
                raise ValueError('unsubmitted CHM EPUB disappeared before deletion')
            continue
        if len(raw) != row['bytes'] or chm.digest(raw) != row['sha256']:
            raise ValueError('CHM EPUB target changed before deletion: ' + row['path'])
        existing.append(row['path'])
    if batch['status'] == 'verified-absent' and existing:
        raise ValueError('a previously deleted CHM EPUB was republished')
    return existing


def _delete_and_verify_epub_batch(store, fence, barrier, batch, refs, existing, by_key):
    if existing:
        # Recheck both consumers and every actual root immediately before each POST.
        barrier()
        # The closure barrier can take hours. Re-read every remaining exact key
        # after it so a missing, shortened or changed body stops this batch.
        verify_exact_epub_targets(store, [by_key[(batch['bucket'], path)] for path in existing])
        fence.check()
        store.delete(chm.ASSETS, existing)
    assert_bucket_available(store)
    for ref in refs:
        try:
            store.read_bytes(*ref)
        except FileNotFoundError:
            continue
        raise ValueError('CHM EPUB remains readable after deletion: ' + ref[1])


def _verified_epub_batch_totals(progress, by_key):
    completed = {(entry['bucket'], path) for entry in progress
                 if entry['status'] == 'verified-absent' for path in entry['paths']}
    return {'confirmed_absent_objects': len(completed),
            'confirmed_absent_bytes': sum(by_key[key]['bytes'] for key in completed)}


def delete_exact_epub_batches(store, rows, fence, checkpoint, *, barrier, batches=None, batch_size=100,
                              max_new_batches=None):
    """Delete only submitted exact keys, recording partial outcomes durably."""
    import copy
    _validate_epub_batch_options(batch_size, max_new_batches, barrier)
    progress = copy.deepcopy(batches or [])
    status = reconcile_epub_deletions(store, rows, progress)

    def serializable(value):
        return {key: item for key, item in value.items() if key != 'missing'}

    checkpoint('reconciled', progress, serializable(status))
    by_key = {(row['bucket'], row['path']): row for row in rows}
    attempted = 0
    for batch in _epub_deletion_work(rows, progress, batch_size):
        if batch['status'] == 'verified-absent':
            continue
        if max_new_batches is not None and attempted >= max_new_batches:
            break
        refs = [(batch['bucket'], path) for path in batch['paths']]
        validate_delete_batch(rows, refs)
        fence.check()
        existing = _verify_epub_batch_targets(store, batch, refs, by_key)
        if batch['status'] == 'new':
            batch['status'] = 'submitted'
            progress.append(batch)
        checkpoint('batch-submitted', progress, serializable(status))
        _delete_and_verify_epub_batch(store, fence, barrier, batch, refs, existing, by_key)
        batch['status'] = 'verified-absent'
        attempted += 1
        status = _verified_epub_batch_totals(progress, by_key)
        checkpoint('batch-verified', progress, status)
    status = reconcile_epub_deletions(store, rows, progress)
    if status['present_objects'] or status['confirmed_absent_objects'] != len(rows):
        if max_new_batches is None:
            raise ValueError('not every reviewed CHM EPUB is absent')
        checkpoint('partial-stage-complete', progress, serializable(status))
        return progress, serializable(status)
    checkpoint('all-direct-reads-absent', progress, serializable(status))
    return progress, serializable(status)


def write_exact_progress(store, path, state):
    """Persist and read back a narrow CHM operation checkpoint."""
    if not path.startswith('reader-index/gc/chm-epub-withdrawal/') or '..' in path.split('/'):
        raise ValueError('CHM checkpoint escaped its audit prefix')
    raw = publication.encode(state)
    store.put_bytes(chm.ASSETS, path, raw)
    if store.read_bytes(chm.ASSETS, path) != raw:
        raise ValueError('CHM checkpoint readback mismatch')


def _simulation_has_unresolved_references(preflight, rows):
    return (preflight.get('graph_complete') is not True or preflight.get('retained_targets') != 0
            or preflight.get('target_count') != len(rows))


def _verify_retirement_preconditions(store, fence, plan, rows, preflight, chapter_evidence):
    validate_staged_plan(plan, rows)
    if _simulation_has_unresolved_references(preflight, rows) or preflight.get('remote_mutations') != 0:
        raise ValueError('fresh simulated CHM graph has unresolved references')
    if preflight.get('deletion_authorized') is not False:
        raise ValueError('CHM preflight does not identify itself as simulation')
    require_chapter_evidence(plan, chapter_evidence)
    assert_all_buckets_available(store)
    fence.check()
    verify_exact_epub_targets(store, rows)


def _prepare_retirement_simulation(store, fence, plan, rows, preflight, processing_updates, details):
    overlays = {**plan['overrides'], **{path: item['after'] for path, item in processing_updates.items()}}
    if details is None:
        details = {}
        fresh_preflight = chm.simulate_complete_withdrawal(
            store, overlays, rows, fence, workers=8, deadline_minutes=300,
            immutable=plan['immutable'], details=details)
        if _simulation_has_unresolved_references(fresh_preflight, rows):
            raise ValueError('current simulated CHM graph has unresolved references')
        return fresh_preflight, details
    if (details.get('overlay_sha256') != {
            (chm.ASSETS, path): chm.digest(raw) for path, raw in {**overlays, **plan['immutable']}.items()}
            or set(details.get('overlay_paths', ())) != set(details.get('overlay_sha256', {}))
            or not details.get('graph')):
        raise ValueError('CHM simulated graph is not bound to the exact planned overlay')
    return preflight, details


def _verify_initial_retirement_controls(store, plan, rows):
    before = confirm_initial_snapshot(store, plan)
    old_catalogs = load_plan_history_catalogs(store, plan)
    validate_preserved_catalog_roots(plan, old_catalogs, rows)
    validate_old_base_routes(store, plan, old_catalogs, rows)
    old_sidecar = store.read_bytes(chm.ASSETS, chm.SIDECAR)
    old_catalog = store.read_bytes(chm.ASSETS, chm.CATALOG)
    validate_reference_handoff({chm.SIDECAR: old_sidecar, chm.CATALOG: old_catalog}, plan, rows)
    verify_prepared_chapter_retention(plan)
    index_bytes = {path: store.read_bytes(chm.ASSETS, path) for path in plan['index_hashes_before']}
    index = json.loads(index_bytes[chm.INDEX])
    processing = {path for item in index['files'] for path in item.get('processing_roots', [])}
    missing = processing - store.existing_files(chm.ASSETS, processing)
    import gzip
    validate_chm_index_transition(index_bytes, {path: plan['overrides'][path] for path in index_bytes}, rows,
         json.loads(gzip.decompress(old_sidecar)), missing_processing=missing,
         generation=plan['current_v3_generation'],
         acknowledged_generations={'hf': plan['current_v3_generation'], 'pages': plan['current_v3_generation']})
    return before


def _verify_retirement_chapter_inventory(store, chapter_evidence, processing_updates):
    preserved_chapters = list(chapter_evidence['results']) + [item['chapter'] for item in processing_updates.values()]
    if len({row['manifest'] for row in preserved_chapters}) != len(preserved_chapters):
        raise ValueError('CHM preserved chapter evidence contains duplicate bundles')
    inventory = [{'root': row['manifest'].rsplit('/', 1)[0], 'count': row['bundle_objects'],
                  'paths_sha256': row['bundle_paths_sha256']} for row in preserved_chapters]
    require_initial_chapter_inventory(store, inventory)
    return inventory


def run_guarded_retirement(store, fence, client, plan, rows, *, preflight, persist, save_plan,
                           publish_pages, chapter_evidence, processing_updates, acknowledge_timeout=1200,
                           simulation_details=None, stop_after_handoff=False):
    """Execute a freshly planned CHM withdrawal with fail-closed phase barriers.

    The caller supplies durable plan/preflight evidence and a serialized
    producer-isolated window. No broad collector or document reset is invoked.
    """
    import time
    import httpx
    _verify_retirement_preconditions(store, fence, plan, rows, preflight, chapter_evidence)
    # A prior Actions preview is diagnostic only. Rebuild the hypothetical
    # closure from current roots under the same isolation window.
    reviewed_processing = chm.prepare_processing_protection_updates(store, rows, fence)
    if reviewed_processing['updates'] != processing_updates:
        raise ValueError('CHM processing protection plan changed before publication')
    preflight, simulation_details = _prepare_retirement_simulation(
        store, fence, plan, rows, preflight, processing_updates, simulation_details)
    before = _verify_initial_retirement_controls(store, plan, rows)
    reset_evidence = verify_document_reset_prerequisites(store, plan)
    chapter_bundle_inventory = _verify_retirement_chapter_inventory(store, chapter_evidence, processing_updates)
    versions = None
    if stop_after_handoff:
        versions = capture_graph_versions(store, simulation_details['graph'],
                                          omitted=simulation_details['overlay_paths'])
        # Pre-ack publication retains the original history. Full content SHA
        # verification is mandatory again after both sites accept and before
        # any old reference is retired; this first pass authorizes no deletion.
        recheck_simulation_by_version(store, simulation_details, fence, versions=versions,
                                      pre_ack_only=True)
    else:
        recheck_simulation_inputs(store, simulation_details, fence)
    save_plan(plan, before, processing_updates)
    state = {'kind': 'chm-epub-retirement', 'complete': False, 'target_count': len(rows),
             'confirmed_deleted_objects': 0, 'confirmed_deleted_bytes': 0, 'batches': [],
             'preflight': preflight, 'document_reset_prerequisites': reset_evidence,
             'chapter_evidence': chapter_evidence,
             'processing_owner': reviewed_processing['owner_run'], 'processing_updates_verified': [],
             'chapter_bundles': chapter_bundle_inventory,
             'staged_controls': [], 'post_ack_controls': [], 'both_surfaces_accepted': False,
             'actual_graph_verified': False, 'delete_started': False}
    persist('plan-and-preconditions-verified', state, before)

    def checkpoint(phase, path):
        if phase == 'pre-ack-control-verified' and path not in state['staged_controls']:
            state['staged_controls'].append(path)
        if phase == 'control-verified' and path not in state['post_ack_controls']:
            state['post_ack_controls'].append(path)
        if phase == 'processing-update-verified' and path not in state['processing_updates_verified']:
            state['processing_updates_verified'].append(path)
        validate_publication_order(plan, state)
        persist(phase, state, before)

    try:
        staged = apply_pre_ack_publication(store, plan, before, fence, checkpoint,
                                           on_pointer_committed=lambda:publish_pages(plan))
        deadline = time.monotonic() + acknowledge_timeout
        while True:
            try:
                reports = observe_planned_projection(store, client, plan)
                break
            except (ValueError, OSError, httpx.HTTPError):
                if time.monotonic() >= deadline:
                    raise
                time.sleep(15)
        state['both_surfaces_accepted'] = True
        state['consumer_receipts'] = reports
        persist('both-readers-accepted', state, before)
        verify_live_chm_controls_before_retirement(store, plan, staged)
        if versions is not None:
            recheck_simulation_by_version(store, simulation_details, fence, versions=versions,
                                          applied={**plan['immutable'], **staged})
        else:
            recheck_simulation_inputs(store, simulation_details, fence,
                                      applied={**plan['immutable'], **staged})
        state['retirement_started'] = True
        persist('retirement-started', state, before)
        apply_acknowledged_controls(store, plan, before, staged, client, fence, checkpoint)
        validate_document_reset_identity(plan, reports)
        apply_processing_protection_updates(store, rows, fence, client, plan, processing_updates, checkpoint)
        persist('chm-references-retired', state, before)
        if stop_after_handoff:
            state['handoff_complete'] = True
            persist('handoff-complete', state, before)
            return state
        actual, traversal = actual_graph_evidence(store, fence, client, rows, plan)
        require_actual_zero_graph(actual, rows)
        state['actual_graph_verified'] = True
        state['actual_graph'] = actual
        persist('actual-graph-verified', state, before)
        recheck_actual_graph(store, traversal, actual, rows, fence, client, plan)
        verify_predelete_chapter_inventory(store, state, processing_updates)
        state['delete_started'] = True
        validate_publication_order(plan, state)
        persist('deletion-started', state, before)

        def deletion_checkpoint(phase, batches, status):
            state['batches'] = batches
            state['confirmed_deleted_objects'] = status.get('confirmed_absent_objects', 0)
            state['confirmed_deleted_bytes'] = status.get('confirmed_absent_bytes', 0)
            persist(phase, state, before)

        state['batches'], final = delete_exact_epub_batches(store, rows, fence, deletion_checkpoint,
            barrier=lambda: recheck_actual_graph(store, traversal, actual, rows, fence, client, plan))
        state['confirmed_deleted_objects'] = final['confirmed_absent_objects']
        state['confirmed_deleted_bytes'] = final['confirmed_absent_bytes']
        recheck_actual_graph(store, traversal, actual, rows, fence, client, plan)
        verify_live_chm_controls(store, plan)
        verify_predelete_chapter_inventory(store, state, processing_updates)
        verify_retired_rollback_aliases(store, plan)
        state['complete'] = True
        persist('complete', state, before)
        return state
    except Exception as error:
        state.update(complete=False, error_type=type(error).__name__, error=str(error))
        try:
            counts = reconcile_epub_deletions(store, rows, state['batches'])
            state['confirmed_deleted_objects'] = counts['confirmed_absent_objects']
            state['confirmed_deleted_bytes'] = counts['confirmed_absent_bytes']
        except Exception as reconcile_error:
            state['reconciliation_error'] = type(reconcile_error).__name__
        persist('failed', state, before)
        raise
