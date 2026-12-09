"""Compare bounded, independently captured managed Web evidence offline.

This binds exact bytes to supplied pins. It does not collect evidence, prove
freshness or Pages artifact selection, acquire a writer fence, or authorize an
ACK, retirement hint or index change. No hosted path consumes the result.
"""
from datetime import datetime, timedelta
from hashlib import sha256
import re

from . import publish_reader_v3 as reader
from . import reader_web_batch_plan as plan, reader_web_exact_plan as web
from . import reader_web_hold_admission as admission, reader_web_managed_projection as projection
from . import reader_web_managed_space as space, reader_web_pages_artifact as artifact
from . import search_daily_journal, search_gc, search_snapshot
from .reader_web_exact_legacy import route
from .reader_web_managed_review import MAX_CONTENT
from .reader_web_pages_operator import claim_time, check_claim

PAGES = 'pages-public'
SPACE = 'space-public'
PROXY = 'space-proxy'
BUCKET = 'reader-bucket'
_PAGES_FILES = {
    artifact.RELEASE: ('release_sha256', artifact.MAX_RECEIPT),
    artifact.RECEIPT: ('receipt_sha256', artifact.MAX_RECEIPT),
    artifact.SIDECAR: ('sidecar_sha256', artifact.MAX_SIDECAR),
    artifact.MANIFEST: ('manifest_sha256', artifact.MAX_MANIFEST),
}
_LOADED = (SPACE, '/api/search-data-generation')
_HF_STATUS = (SPACE, '/api/reader-v3-status')
_HF_SIDECAR = (SPACE, '/api/reader-assets')
_SEARCH_FIELDS = {'version', 'kind', 'state', 'sequence', 'transition', 'records_audited', 'head_sha256',
                  'head_etag_sha256', 'pointer_sha256', 'generation', 'pointer_transition', 'remote_writes',
                  'external_writers_verified'}
_HOLD_FIELDS = {'registry_raw', 'prior_proof', 'replay', 'parents', 'pointer', 'routes'}
_SEARCH_COMMON = set(search_snapshot.SHAREABLE) | {
    'initial/global.json', 'initial/manifest.json', 'sidebar/global.json', 'sidebar/manifest.json',
}
_MAX_SEARCH_SURFACE = 96 * 1024**2


def _sha(raw):
    return sha256(raw).hexdigest()


def _bytes(raw, limit, label):
    if type(raw) is not bytes or not 0 < len(raw) <= limit:
        raise ValueError(f'invalid {label} capture size or type')
    return raw


def _claim(claim, now):
    if type(now) is not datetime or now.utcoffset() != timedelta(0):
        raise ValueError('comparison requires a supplied UTC check time')
    try:
        check_claim(claim, claim['pipeline_run'], claim['pipeline_sha'])
        created, expires = claim_time(claim['created']), claim_time(claim['expires'])
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError):
        raise ValueError('invalid managed Pages claim pin') from None
    if not created <= now < expires:
        raise ValueError('managed Pages claim is outside its comparison interval')
    return claim['target']


def _search(pin, observed, target, manifest_raw):
    for value in (pin, observed):
        if (type(value) is not dict or value.keys() != _SEARCH_FIELDS
                or type(value['version']) is not int or value['version'] != 1
                or value['kind'] != 'search-daily-journal-observation' or value['state'] not in ('complete', 'rolled-back')
                or type(value['sequence']) is not int or value['sequence'] < 0
                or type(value['records_audited']) is not int or value['records_audited'] != value['sequence'] + 1
                or type(value['remote_writes']) is not int or value['remote_writes'] != 0
                or value['external_writers_verified'] is not False
                or any(not web._is_sha(value[k]) for k in ('head_sha256', 'head_etag_sha256', 'pointer_sha256', 'generation'))
                or any(type(value[k]) is not str or not re.fullmatch(r'[0-9a-f]{32}', value[k])
                       for k in ('transition', 'pointer_transition'))
                or (value['state'] == 'complete' and value['transition'] != value['pointer_transition'])):
            raise ValueError('invalid or nonterminal Search journal observation')
    search_daily_journal.verify_unchanged(pin, observed)
    generation = target['search_generation']
    if (pin['generation'], pin['head_sha256']) != (generation, target['search_head']):
        raise ValueError('settled Search journal differs from the claim pin')
    _bytes(manifest_raw, artifact.MAX_MANIFEST, 'immutable Search manifest')
    manifest = artifact._json(manifest_raw, 'immutable Search manifest')
    try:
        source = manifest['source_payload']
        if (type(manifest['version']) is not int or manifest['publication_ready'] is not False
                or type(source) is not dict or source.keys() != {'sha256', 'bytes'}
                or type(source['bytes']) is not int or not 0 < source['bytes'] <= search_snapshot.MAX_DATA_EXPANDED
                or not web._is_sha(source['sha256'])):
            raise ValueError
        search_gc.manifest_refs(manifest_raw, f'generations/{generation}/manifest.json')
        for surface, entries in manifest['objects'].items():
            required = _SEARCH_COMMON | (set(search_snapshot.SPACE_INDEXES) if surface == 'space' else set())
            if (not required <= entries.keys() or len(entries) > search_snapshot.MAX_FILES
                    or any(re.search(r'[\x00-\x1f\x7f]', name) or (name not in required and not re.fullmatch(
                        r'(?:initial|sidebar)/repos/[^/]+\.json', name)) for name in entries)
                    or any(type(item['bytes']) is not int for item in entries.values())
                    or sum(item['bytes'] for item in entries.values()) > _MAX_SEARCH_SURFACE):
                raise ValueError
    except (AttributeError, KeyError, TypeError, ValueError, RecursionError):
        raise ValueError('invalid immutable Search manifest identity, schema or references') from None
    files = manifest['files']
    for name in search_snapshot.SHAREABLE:
        if files['pages'][name] != files['space'][name]:
            raise ValueError(f'invalid immutable Search manifest: Pages and Space shared files differ for {name}')
    return manifest


def _pages(claim, pages_run, full_run, proof, captures, manifest_raw):
    if (any(type(n) is not int or n <= 0 for n in (pages_run, full_run)) or pages_run == full_run):
        raise ValueError('invalid admitted Pages run or full proof run')
    if (type(proof) is not dict or proof.keys() != {'release'} | {k for k, _ in _PAGES_FILES.values()}
            or any(not web._is_sha(proof[k]) for k, _ in _PAGES_FILES.values())):
        raise ValueError('invalid archive byte proof')
    for member, (key, limit) in _PAGES_FILES.items():
        raw = _bytes(captures[(PAGES, '/search/' + member)], limit, 'public Pages file')
        if _sha(raw) != proof[key]:
            raise ValueError(f'public Pages {member} bytes differ from archive proof')
    if captures[(PAGES, '/search/' + artifact.MANIFEST)] != manifest_raw:
        raise ValueError('public Pages Search manifest is not the vetted immutable manifest')
    target = claim['target']
    expected = dict(version=1, workflow_sha=claim['workflow_sha'], code_sha=claim['workflow_sha'],
                    run_id=pages_run, run_attempt=1, code_proof_run_id=full_run, code_proof_run_attempt=1,
                    event='workflow_dispatch', reader_refresh_id=claim['operation'],
                    **{k: target[k] for k in ('search_generation', 'reader_generation', 'reader_catalog_sha256')})
    release = artifact._json(captures[(PAGES, '/search/' + artifact.RELEASE)], 'public Pages release receipt')
    for value in (release, proof['release']):
        if (type(value) is not dict or value != expected
                or any(type(value[k]) is not int for k in ('version', 'run_id', 'run_attempt',
                                                         'code_proof_run_id', 'code_proof_run_attempt'))):
            raise ValueError('Pages release receipt differs from admitted first attempt, refresh or full proof pins')


def _hold(review, held, claim, space_pin):
    # These are parent-phase captures. Do not pass target routes to a v1 hold
    # proof or substitute the proof's old Space revision for the detached pin.
    if admission.DIGEST_FIELD not in review:
        if held is not None:
            raise ValueError('no-hold review cannot carry a hold proof')
        return None
    if type(held) is not dict or held.keys() != _HOLD_FIELDS or type(held['prior_proof']) is not dict:
        raise ValueError('hold review requires its independently sealed v1 parent proof and captures')
    registry = admission.parse(held['registry_raw'], review[admission.DIGEST_FIELD])
    admission.validate_proof(registry, review, held['parents'], search_generation=claim['target']['search_generation'],
                             pages_commit=claim['workflow_sha'], space_commit=space_pin['sha'],
                             reader_pointer=held['pointer'], routes=held['routes'], report=held['replay'],
                             prior_proof=held['prior_proof'])
    return registry['scope']


def _web_pins(review, scope):
    rows = review['rows']
    if (type(rows) is not list or type(review['selected']) is not int
            or not 1 <= review['selected'] == len(rows) <= plan.MAX_MANAGED_ROWS):
        raise ValueError('invalid managed review row count')
    assets, routes, total = {}, {}, 0
    for row in rows:
        old, new = row['old'], row['new']
        web._web_row(old, old=True)
        web._web_row(new, old=False)
        if (old['key'] in routes or any(old[k] != new[k] for k in ('key', 'source_sha256', 'source_revision'))
                or old['object'] == new['object'] or old['sha256'] == new['sha256']):
            raise ValueError('invalid exact managed Web route pair')
        large = scope == admission.LARGE_HTM_SCOPE
        if large:
            if len(rows) != 1 or not plan.reviewed_large_htm(old, new):
                raise ValueError('large HTM must be the exact reviewed hold')
            plan.validate_large_htm_manifests(row)
        routes[new['key']] = route(new)
        total += new['bytes']
        for kind, asset, channel in (('old', old, BUCKET), ('new', new, PROXY)):
            size = asset['bytes']
            maximum = size if large else plan.MAX_PUBLIC_WEB_BYTES
            if size > maximum:
                raise ValueError('reviewed Web HTML exceeds readback bound')
            for key, pin in (((channel, asset['object']), (asset['sha256'], maximum, size)),
                             ((BUCKET, asset['manifest']), (row[kind + '_manifest_sha256'], web.MAX_MANIFEST, None))):
                if key in assets or not web._is_sha(pin[0]):
                    raise ValueError('duplicate or invalid reviewed Web asset pin')
                assets[key] = pin
    if total > MAX_CONTENT:
        raise ValueError('reviewed Web HTML exceeds aggregate successor bound')
    return assets, routes


def compare(*, claim, now, pages_run, full_run, archive_proof, review, reader_pointer_raw, catalog_raw,
            base_packed, search_pin, search_observed, search_manifest_raw, space_pin, space_metadata,
            captures, hold_parent=None):
    """Check one set of exact bytes against vetted pins, without I/O.

    Pass the parsed managed ZIP review, exact promoted Reader pointer, pinned
    catalog/base bytes, terminal Search journal pin and resampled observation
    (search_daily_journal.inspect shape), vetted immutable Search manifest,
    independent Space pin and normalized metadata, and the Pages ZIP proof
    (reader_web_pages_artifact.download shape; this never calls it). Runs are
    the independently admitted Pages refresh and its first-attempt full proof.
    ``captures`` maps (channel, exact path) to raw response bytes; transport
    provenance and the UTC comparison time must be established by the caller.
    """
    target = _claim(claim, now)
    _bytes(reader_pointer_raw, 8192, 'promoted Reader pointer')
    if type(review) is not dict or review.get('kind') != 'reader-web-managed-v1':
        raise ValueError('parsed managed Web review required')
    pointer, parent = review.get('target_pointer'), review.get('parent_pointer')
    if (type(pointer) is not dict or type(parent) is not dict or type(pointer.get('catalog')) is not dict
            or type(parent.get('catalog')) is not dict or reader.encode(pointer) != reader_pointer_raw
            or (pointer.get('generation'), pointer['catalog'].get('sha256')) !=
                (target['reader_generation'], target['reader_catalog_sha256'])
            or (parent.get('generation'), parent['catalog'].get('sha256')) !=
                (claim['parent']['generation'], claim['parent']['catalog_sha256'])):
        raise ValueError('exact reviewed Reader parent or promoted pointer differs from the claim')
    manifest = _search(search_pin, search_observed, target, search_manifest_raw)
    static_paths = {(PAGES, '/search/' + member) for member in _PAGES_FILES} | {_LOADED, _HF_STATUS, _HF_SIDECAR}
    if type(captures) is not dict or not static_paths <= captures.keys():
        raise ValueError('missing captured Pages or Space files')
    _pages(claim, pages_run, full_run, archive_proof, captures, search_manifest_raw)
    space.compare(space_pin, space_metadata, captures[_LOADED], generation=target['search_generation'],
                  files=len(manifest['files']['space']), records=manifest['record_count'])
    scope = _hold(review, hold_parent, claim, space_pin)
    assets, routes = _web_pins(review, scope)
    if captures.keys() != static_paths | assets.keys():
        raise ValueError('captured Web asset channel or exact path differs')
    for key, (digest, bound, size) in assets.items():
        raw = _bytes(captures[key], bound, 'reviewed Web asset')
        if (size is not None and len(raw) != size) or _sha(raw) != digest:
            raise ValueError('captured Web asset bytes differ from the review')
    result = projection.compare(pointer, catalog_raw, base_packed,
                                pages_status=captures[(PAGES, '/search/' + artifact.RECEIPT)],
                                pages_sidecar=captures[(PAGES, '/search/' + artifact.SIDECAR)],
                                hf_status=captures[_HF_STATUS], hf_sidecar=captures[_HF_SIDECAR], reviewed_routes=routes,
                                expected_parent=claim['parent']['generation'])
    return {'version': 1, 'kind': 'reader-web-managed-offline-comparison', 'operation': claim['operation'],
            'reader_generation': target['reader_generation'], 'search_generation': target['search_generation'],
            'pages_archive_member_sha256': {member: archive_proof[key] for member, (key, _) in _PAGES_FILES.items()},
            'catalog_file_count': result['catalog_file_count'], 'route_count': result['route_count'],
            'space_filtered_route_count': result['space_filtered_route_count'],
            'web_rows': len(routes), 'remote_writes': 0, 'publication_ready': False}
