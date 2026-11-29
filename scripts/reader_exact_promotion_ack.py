"""Acknowledge one *current* Reader promotion, not legacy GC or retirement.

Run inside the central serialized publisher. The promotion CAS is not a
multi-object lock. After an unconfirmed PUT inspect with fresh pins, never
replay. A completed promotion still requires two new projection observations.
"""
import argparse
from datetime import datetime, timezone
from hashlib import sha256
import gzip
import io
import json
import os
from pathlib import Path
import re
import sys
from tempfile import NamedTemporaryFile

import httpx

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import publish_reader_v3 as v3
from scripts.reader_format_daily import GitHub, local_head
from scripts.reader_image_history_fence import _owner
from scripts.reader_image_history_store import S3ClaimStore, WriteUnconfirmed
from scripts.reader_producer_scope_transition import unique_object

PINS = {'expected_generation', 'expected_pointer_sha256', 'expected_promotion_sha256'}
URL = {'hf': 'https://voiceofml-search.hf.space/api/reader-v3-status',
       'pages': 'https://vomebook.github.io/search/data/reader_v3_receipt.json'}
PROJECTION = {'hf': 'https://voiceofml-search.hf.space/api/reader-assets',
              'pages': 'https://vomebook.github.io/search/data/reader_assets.json.gz'}
MAX_HISTORY = 256 * 1024
MAX_PROJECTION = 64 * 1024**2


class Rejected(ValueError):
    """Only static, credential-free diagnostics may cross the CLI boundary."""


def require(condition, message):
    if not condition:
        raise Rejected(message)


def parse_pins(raw):
    value = json.loads(raw, object_pairs_hook=unique_object)
    require(isinstance(value, dict) and set(value) == PINS, 'exactly three promotion pins required')
    return {k: v3.text.sha(v) for k, v in value.items()}


def digest(raw):
    return sha256(raw).hexdigest()


def timestamp(value):
    t = datetime.fromisoformat(value.replace('Z', '+00:00'))
    require(t.tzinfo is not None and t <= datetime.now(timezone.utc), 'invalid promotion or receipt time')
    return t


def fetch(http, url, limit):
    with http.stream('GET', url, headers={'Cache-Control': 'no-cache', 'Accept-Encoding': 'identity'}) as response:
        require(response.status_code == 200 and response.headers.get('Content-Encoding', 'identity') == 'identity',
                'unexpected projection response')
        raw = bytearray()
        for chunk in response.iter_raw(chunk_size=65536):
            require(len(raw) + len(chunk) <= limit, 'consumer response exceeds limit')
            raw.extend(chunk)
        return raw


def observe_exact(hub, http, catalog, ref):
    # Pages projectV3/receiptFor and HF merge_sidecar + /api/reader-v3-status
    # both expose this metadata, with the digest of the actual catalog wire.
    expected = v3.project_sidecar(v3.pinned_base(hub, catalog, None), catalog)
    meta = expected['v3'] = dict(generation=catalog['generation'], catalog_sha256=ref['sha256'], files=len(catalog['files']))
    canonical = v3.encode(expected)
    receipts = {}
    for site in URL:
        status = json.loads(fetch(http, URL[site], 1024**2), object_pairs_hook=unique_object)
        raw = fetch(http, PROJECTION[site], MAX_PROJECTION)
        identity = dict(version=1, surface=site, active=True, **meta)
        if site == 'pages':
            identity.update(reader_contract='pdf-reading-v3-v1', sidecar_sha256=digest(raw))
            with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
                raw = stream.read(MAX_PROJECTION + 1)
            require(len(raw) <= MAX_PROJECTION, 'expanded Pages projection exceeds limit')
        require(v3.encode(status) == v3.encode(identity), 'consumer status or deployment receipt differs')
        actual = json.loads(raw, object_pairs_hook=unique_object)
        require(v3.encode(actual) == canonical, 'full deployed projection differs')
        receipts[site] = {**identity, 'checked_url': URL[site], 'projection_verified': True,
                          'checked_at': v3.reader_lifecycle.now_iso()}
    return receipts


def writer_guard():
    _, attempt, head = _owner()  # Exact central repository, protocol, workflow, manual main and workflow SHA.
    require(attempt == '1', 'first workflow attempt required')
    GitHub(os.environ['GH_TOKEN'], local_head=local_head).check_main(head)


def run(pins, *, hub, s3, http, apply=False, guard=writer_guard):
    gen = pins['expected_generation']
    catalog_path = f'reader-index/v3/generations/{v3.text.sha(gen)}/catalog.json'
    path = f'reader-index/v3/promotions/{gen}.json'

    def read(key, maximum):
        # S3ClaimStore binds bounded Body + ContentLength + ETag in one GET;
        # its single-attempt _put also verifies exact response ETag and bytes.
        raw, tag = s3._get(key, maximum=maximum)
        require(raw is not None and re.fullmatch(r'"[\x21\x23-\x7e]+"', tag), 'missing object or invalid strong ETag')
        require(hub.read_bytes(v3.ASSETS, key) == raw, 'Hub and S3 object bytes disagree')
        return raw, tag

    if apply:
        guard()
    pointer = read(v3.POINTER, 64 * 1024)
    require(digest(pointer[0]) == pins['expected_pointer_sha256'], 'current pointer pin differs')
    p = json.loads(pointer[0], object_pairs_hook=unique_object)
    ref = v3.index_resource(p['catalog'])
    require(type(p.get('version')) is int and p['version'] == 1 and p.get('kind') == 'reader-reading-pointer'
            and p.get('generation') == gen and ref['path'] == catalog_path and ref.get('role') == 'runtime'
            and v3.encode(p.get('resources')) == v3.encode([ref]) and ref['bytes'] <= 16 * 1024**2,
            'pointer/catalog identity differs')
    catalog = read(catalog_path, ref['bytes'])
    require(len(catalog[0]) == ref['bytes'] and digest(catalog[0]) == ref['sha256'], 'catalog wire identity differs')
    c = v3.validate_catalog(json.loads(catalog[0], object_pairs_hook=unique_object))
    require(c['generation'] == gen and c.get('base_sidecar'), 'current full pinned projection required')
    history = read(path, MAX_HISTORY)
    require(digest(history[0]) == pins['expected_promotion_sha256'], 'current promotion pin differs')
    h = json.loads(history[0], object_pairs_hook=unique_object)
    parent = c['parent_generation']
    require((parent is None or v3.text.sha(parent) != gen) and h['parent_generation'] == parent
            and type(h['version']) is int and h['version'] == 1 and h['kind'] == 'reader-reading-promotion'
            and h['generation'] == gen and v3.encode(h['resources']) == v3.encode([ref])
            and type(h['retention_days']) is int and h['retention_days'] >= 30, 'promotion history identity differs')
    created = timestamp(h['created_at'])
    acks = h['acks']
    require(isinstance(acks, dict) and acks.keys() == URL.keys() and all(type(v) is bool for v in acks.values()),
            'invalid promotion ACK fields')

    def evidence(surface, receipt):
        identity = dict(version=1, surface=surface, active=True, generation=gen, catalog_sha256=ref['sha256'],
                        files=len(c['files']), checked_url=URL[surface], projection_verified=True)
        if surface == 'pages':
            identity.update(reader_contract='pdf-reading-v3-v1', sidecar_sha256=v3.text.sha(receipt['sidecar_sha256']))
        require(v3.encode({k: receipt.get(k) for k in identity}) == v3.encode(identity)
                and timestamp(receipt['checked_at']) >= created, 'receipt does not establish current projection identity')
        return {**identity, 'checked_at': receipt['checked_at']}

    prior = h.get('receipts', {})
    require(isinstance(prior, dict) and set(prior) == {s for s in URL if acks[s]}, 'ACK without matching evidence')
    old = {s: evidence(s, r) for s, r in prior.items()}
    fresh = {s: evidence(s, r) for s, r in observe_exact(hub, http, c, ref).items()}
    for s, r in old.items():
        require({**r, 'checked_at': fresh[s]['checked_at']} == fresh[s], 'existing receipt identity differs')

    def check_roots():
        require(read(v3.POINTER, 64 * 1024) == pointer and read(catalog_path, ref['bytes']) == catalog,
                'current pointer or catalog changed')

    check_roots()
    require(read(path, MAX_HISTORY) == history, 'promotion changed during observation')
    after = history[0]
    status = 'already_acknowledged' if all(acks.values()) else 'verified_only'
    if apply and not all(acks.values()):
        after = v3.encode({**h, 'acks': dict.fromkeys(URL, True), 'receipts': fresh})
        require(len(after) <= MAX_HISTORY, 'updated promotion exceeds limit')
        guard()  # Recheck live main immediately before spending the single conditional PUT.
        if not s3._put(path, after, maximum=MAX_HISTORY, IfMatch=history[1]):
            raise Rejected('conditional promotion PUT conflicted; inspect fresh pins')
        try:
            require(hub.read_bytes(v3.ASSETS, path) == after, 'promotion not visible to Hub')
            check_roots()
        except Exception:
            raise WriteUnconfirmed('post-write verification incomplete') from None
        status = 'applied'
    return {'version': 1, 'kind': 'reader-exact-promotion-ack', 'status': status, **pins,
            'pointer_bytes': len(pointer[0]), 'catalog_sha256': ref['sha256'], 'catalog_bytes': ref['bytes'],
            'promotion_sha256': digest(after), 'consumers': fresh, 'retirement_authorized': False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--resource-json', required=True)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args(argv)
    written = False
    try:
        pins = parse_pins(args.resource_json)
        require(not os.path.lexists(args.output), 'output must be a new report path')
        with NamedTemporaryFile(dir=args.output.parent) as out:
            with httpx.Client(timeout=30, follow_redirects=False) as http:
                result = run(pins, hub=v3.CentralHubStore(), s3=S3ClaimStore(), http=http, apply=args.apply)
                written = result['status'] == 'applied'
            out.write(v3.encode(result) + b'\n')
            out.flush()
            os.fsync(out.fileno())
            os.link(out.name, args.output)  # atomic, same filesystem, never replace another report
    except Rejected as error:
        raise SystemExit(str(error)) from None
    except WriteUnconfirmed:
        raise SystemExit('promotion PUT unconfirmed; inspect current pins read-only, do not replay') from None
    except Exception:
        # Never print provider errors, signed URLs, remote JSON or operator inputs.
        if written:
            raise SystemExit('promotion PUT verified but report unconfirmed; inspect read-only, do not replay') from None
        raise SystemExit('exact promotion ACK failed; inspect current pins read-only') from None


if __name__ == '__main__':
    main()
