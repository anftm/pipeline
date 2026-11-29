"""Prepare one reviewed rollback snapshot; never change which snapshot a reader uses.

Central manual stage-web-history, resource_json={}, recovery_phase=inspect.
Use apply=false first. For apply=true reserve ONE first-attempt workflow run
number in READER_WEB_HISTORY_08B7_STAGE_RUN_NUMBER. Leave unset by default;
never reassign after an uncertain write. Inspect the fixed target with
apply=false and resource_json={"target_only":true}, never a stage rerun.
A staged receipt is neither a catalog successor nor a retention root.
"""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
from urllib.parse import quote

from . import publish_reader_v3 as v3
from .reader_chm_single_publish import Reads
from .reader_exact_promotion_ack import writer_guard
from .reader_image_history_catalog import _sidecar
from .reader_image_history_publish_s3 import BUCKET, CATALOG, SIDECAR, _digest
from .reader_image_history_store import S3ClaimStore, WriteUnconfirmed
from .reader_page_cas import strong_etag
from .reader_web_history_hub import HubSnapshot
from .reader_web_history_index import LIVE_INDEX_BYTES, live_index
from .reader_web_index_guard import _index
from .reader_web_managed_convert import Downloads, anonymous_fetch
from .reader_web_retention_plan import historical_sidecar_preview

B = v3.ASSETS
GEN = '08b7c3e6a6cfef98b4b345da2a21535c'
OLD = f'reader-index/generations/{GEN}/reader_assets.json.gz'
PARENT = (419325644, '1092fde2ae0544bfaa233e6e7cb02a43ab1242b3c9e6bc7b9ee49d7a13bc4137')
BEFORE = (2079024, '6b2c1bf4f7b14d018634102baac8814c5bb225bc7c3a41ec3da62514d5af3dbb')
CURRENT = (2154504, '78285298e0b21fd21476981c894f2e5d40921126888876f398ed73ac1321844a')
INDEX = 'documents/web/html/index.json'
AFTER = (2079035, '860312fd31f493245f2a66ab31f03057d1b96434f049564555426653abebe40c')
SEMANTIC = 'fb6d0c55394f4daab4284860cdcae20346510c7cb9a23e705f788ce7804568de'
REF = dict(bucket=B, path=f'reader-index/snapshots/{AFTER[1]}/reader_assets.json.gz',
           bytes=AFTER[0], sha256=AFTER[1], role='runtime')
# Key hashes only: accepted residual17 rows + web17-backup/backup/index.json
# (0c53a9e4...) and its manifests, plus separately observed original lengths.
PINS = Path(__file__).resolve().parents[1] / 'config/reader-web-history-08b7c3e6.json'


def require(ok, message):
    if not ok:
        raise ValueError(message)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def checked(raw, pin):
    require((len(raw), sha(raw)) == pin, 'reviewed object size or digest differs')
    return raw


def cohort():
    raw = PINS.read_bytes()
    require(sha(raw) == '4a31fedd2324abdbac093579c254c9bc280646d46a15f925797b91c19380c102', 'wrong cohort')
    return json.loads(raw)


def reviewed_rows(index, get):
    """Resolve private route keys only from the digest-bound accepted source index."""
    _, files = _index(live_index(index))
    by_key = {sha(key.encode()): row for key, row in files.items()}
    rows = []
    for pin in cohort():
        row = by_key[pin['key_sha256']]
        require(row['bucket'] == B and row['mode'] == 'document-stream' and row['extension'] == 'html'
                and row['source_sha256'] == pin['source_sha256'] and row['key'] == row['repo'] + '\0' + row['path'],
                'canonical source identity differs')
        old = {'bucket': B, 'object': pin['old_root'] + '/document.html'}
        for side, path, size, digest in [('old', old['object'], pin['old_bytes'], pin['old_sha256']),
                                         ('new', row['object'], row['bytes'], row['sha256'])]:
            manifest = path.removesuffix('.html') + '-manifest.json'
            expected = dict(version=1, kind='web-document-stream', path='document.html', source_extension='html',
                            source_sha256=pin['source_sha256'], bytes=size, sha256=digest)
            raw = get(manifest, 2048)
            require(sha(raw) == pin[side + '_manifest_sha256'] and json.loads(raw) == expected,
                    'historical manifest or original identity differs')
            checked(get(path, size), (size, digest))
        rows.append({'key': row['key'], 'old': old, 'new': row})
    return rows


def verify_originals(rows, fetch=anonymous_fetch):
    pins = cohort()
    downloads = Downloads(sum(p['source_bytes'] for p in pins), fetch)
    for entry, pin in zip(rows, pins, strict=True):
        row = entry['new']
        require(row['repo'] == 'VoiceOfML/MLMRL-Hub' and row['source_revision'] == '06527a7019d61acc986be78b6e0e828ebf1d027a'
                and sha(row['key'].encode()) == pin['key_sha256'], 'wrong original revision or key')
        url = f"https://huggingface.co/datasets/{row['repo']}/resolve/{row['source_revision']}/{quote(row['path'])}"
        checked(downloads.get(url, pin['source_bytes']), (pin['source_bytes'], pin['source_sha256']))


def build(before, current, rows):
    result, changed = historical_sidecar_preview(_sidecar(checked(before, BEFORE)),
                                                _sidecar(checked(current, CURRENT)), rows)
    wire = v3.encode(result)
    require(changed == 17 and sha(wire) == SEMANTIC, 'unreviewed historical delta')
    # Linux gzip header (OS=3), mtime=0, level=9. Never substitute a different
    # address if a Python/zlib upgrade changes even one compressed byte.
    packed = checked(gzip.compress(wire, compresslevel=9, mtime=0), AFTER)

    class CandidateView:
        def read_bytes(self, bucket, path):
            require((bucket, path) == (B, REF['path']), 'unexpected runtime lookup')
            return packed

    runtime(CandidateView())
    return packed


def runtime(view):
    actual = v3.pinned_base(view, {'base_sidecar': REF}, None)
    require(sha(v3.encode(actual)) == SEMANTIC, 'runtime projection differs')


def parent(reads):
    # The complete original wire pins the selected superseded record AND the
    # current generation. No 419 MB JSON reconstruction or catalog successor.
    with reads.stream(B, CATALOG, PARENT[0]) as (body, size, etag):
        require(size == PARENT[0] and _digest(body, size) == PARENT[1], 'legacy catalog parent differs')
        return etag


def inspect_target(open_reads, open_hub):
    """Fixed target only, no parent fetch and no dependency on both clients starting."""
    tag = None
    try:
        raw, etag = open_reads().get(B, REF['path'], AFTER[0], optional=True)
        if raw is None:
            s3 = 'absent'
        else:
            checked(raw, AFTER)
            tag = strong_etag(etag)
            s3 = 'verified'
    except Exception:
        s3 = 'unconfirmed'
    try:
        hub = open_hub()
    except Exception:
        runtime_state = 'unconfirmed'
    else:
        runtime_state = inspect_runtime(hub)
    state = s3 if s3 == runtime_state else 'unconfirmed'
    return dict(status='target-' + state, generation=GEN, snapshot=REF, s3=s3,
                hub_runtime=runtime_state, etag=tag, parent='not-requested',
                release_authorized=False, remote_writes=0)


def inspect_runtime(hub):
    try:
        runtime(hub)
        return 'verified'
    except FileNotFoundError:
        return 'absent'
    except Exception:
        return 'unconfirmed'


def observe(reads, hub, candidate):
    path = REF['path']
    raw, tag = reads.get(B, path, AFTER[0], optional=True)
    if raw is None:
        try:
            hub.read_bytes(B, path)
        except FileNotFoundError:
            return None
        raise ValueError('target absent only on S3')
    require(raw == candidate, 'immutable target conflict')
    # Production runtime validates bucket/path/address/size and decodes the
    # bytes from the Hub, independently of the fresh S3 GET and its ETag.
    runtime(hub)
    return strong_etag(tag)


def create_once(client, candidate, before_send=lambda: None):
    checked(candidate, AFTER)
    require(client.meta.config.retries.get('total_max_attempts') == 1, 'single-attempt S3 client required')
    # Enforce the budget at the signed HTTP boundary too (SDK redirects and
    # retry handlers must not turn one API call into two wire attempts).
    sent = False
    def once(request, **_):
        nonlocal sent
        require(not sent and request.method == 'PUT' and request.headers.get('If-None-Match') == b'*'
                and request.url == f"https://s3.hf.co/{B}/{REF['path']}",
                'unexpected or repeated S3 wire attempt')
        sent = True
        before_send()

    event = 'before-send.s3.PutObject'
    client.meta.events.register_first(event, once)
    try:
        response = client.put_object(Bucket=BUCKET, Key=REF['path'], Body=candidate, ContentLength=len(candidate),
                                     ContentType='application/gzip', IfNoneMatch='*')
    finally:
        client.meta.events.unregister(event, once)
    require(sent, 'missing signed PUT observation')
    meta = response['ResponseMetadata']
    require(meta['HTTPStatusCode'] in (200, 201) and meta.get('RetryAttempts') == 0, 'ambiguous PUT')
    return strong_etag(response.get('ETag'))


def run(mode, reads, hub, *, guard, originals=verify_originals, phase=lambda name: None):
    require(mode in ('prepare', 'stage'), 'invalid stage mode')
    guard()
    phase('parent')
    etag = parent(reads)

    def get(path, limit):
        return reads.get(B, path, limit)[0]

    phase('index-and-artifacts')
    index = get(INDEX, LIVE_INDEX_BYTES)
    rows = reviewed_rows(index, get)
    phase('originals')
    originals(rows)
    phase('rebuild')
    current = get(SIDECAR, CURRENT[0])
    candidate = build(get(OLD, BEFORE[0]), current, rows)
    phase('target-observation')
    observed = observe(reads, hub, candidate)
    status = 'verified-existing' if observed else 'prepared-absent'
    if mode == 'stage' and not observed:
        phase('prewrite-recheck')
        require(parent(reads) == etag and get(SIDECAR, CURRENT[0]) == current, 'parent drift')
        require(get(INDEX, LIVE_INDEX_BYTES) == index, 'live index drift')
        guard()
        phase('pre-send')
        attempted = False
        def sending():
            nonlocal attempted
            attempted = True
            phase('create-once')
        try:
            written = create_once(reads.client, candidate, sending)
            phase('postwrite-readback')
            observed = observe(reads, hub, candidate)
            require(observed == written, 'S3 target version differs')
        except Exception as error:
            if not attempted:
                raise
            raise WriteUnconfirmed('snapshot PUT unconfirmed; inspect target only, never replay') from error
        status = 'staged-verified'
    return dict(status=status, generation=GEN, parent_sha256=PARENT[1], before_sha256=BEFORE[1], snapshot=REF,
                etag=observed, semantic_sha256=SEMANTIC, changed_rows=17, live_index_sha256=sha(index),
                remote_writes=int(status == 'staged-verified'), release_authorized=False)


def central_guard(mode):
    writer_guard()
    if mode == 'inspect-target':
        return  # No write reservation or maintenance hold needed to inspect the fixed target.
    require(os.environ.get('READER_PAUSED') == 'true' and os.environ.get('GC_APPLY') == 'false', 'holds required')
    if mode == 'stage':
        # One explicitly reserved workflow number, attempt 1 (writer_guard).
        # A new dispatch cannot spend this reservation, even after a lost PUT.
        number = os.environ.get('GITHUB_RUN_NUMBER', '')
        require(number.isdecimal() and number == os.environ.get('WEB_HISTORY_STAGE_RUN_NUMBER'), 'run not reserved')


class GetOnly:
    """Only expose the S3 read operation to the non-writing modes."""
    def __init__(self, client):
        self.get_object = client.get_object
        self.meta = client.meta


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('prepare', 'stage', 'inspect-target'))
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    # A failed or interrupted stage without a complete receipt is unknown. Never replay it.
    with args.output.open('x') as out:
        phases = ['central-guard-and-client']
        try:
            def open_reads():
                client = S3ClaimStore()._client
                return Reads(client if args.mode == 'stage' else GetOnly(client))
            if args.mode == 'inspect-target':
                central_guard(args.mode)
                phases.append('inspect-target')
                result = inspect_target(open_reads, HubSnapshot)
            else:
                result = run(args.mode, open_reads(), HubSnapshot(),
                             guard=lambda: central_guard(args.mode), phase=phases.append)
        except WriteUnconfirmed:
            result = dict(status='write-unconfirmed', next_action='inspect-target', release_authorized=False)
        except Exception:
            if phases[-1] in ('create-once', 'postwrite-readback'):
                result = dict(status='write-unconfirmed', next_action='inspect-target', release_authorized=False)
            else:
                result = dict(status='preflight-rejected', remote_writes=0, release_authorized=False)
        result['phase'] = phases[-1]
        out.write(json.dumps(result, sort_keys=True) + '\n')
    if result['status'] in ('preflight-rejected', 'write-unconfirmed', 'target-unconfirmed'):
        raise SystemExit(result['status'])


if __name__ == '__main__':
    main()
