"""Review the fixed one-CHM addition against live roots; no production mutation command.

The 02:05 serialization is an offline replay, NOT a proposed publication time.
Even an exact prepared report is not a permit, recovery input archive or ACK.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from dataclasses import asdict
import gzip
import hashlib
import json
from pathlib import Path
import shutil
import tempfile

from botocore.exceptions import ClientError

from . import chm_single_catalog_plan as planner, publish_reader_v3 as v3
from . import reader_chm_single_pins as pin, reader_image_history_catalog as catalog
from . import reader_image_history_publish as legacy, reader_image_history_v3 as promotion
from . import reader_lifecycle as life, search_publication_pointer as search
from .reader_bucket_store import s3_error_code
from .reader_ebook_rebuild_transport import _GuardedLegacyClient
from .reader_image_history_publish_journal import LegacyJournal
from .reader_image_history_publish_s3 import LegacyRoots
from .reader_page_cas import strong_etag
from .reader_stream_checkpoint_cas import ConditionalCheckpointStore

B = pin.B
KIND = 'reader-chm-single-legacy-v1'
FLAGS = {'remote_writes': 0, 'publication_authorized': False, 'recovery_authorized': False,
         'consumer_acceptance_proved': False, 'processing_released': False, 'deletion_authorized': False,
         'clock_scope': 'offline replay only; never use this timestamp for publication, retention or GC',
         'apply_supported': False}


def require(value, why):
    if not value:
        raise ValueError(why)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def decode(raw):
    return json.loads(raw, object_pairs_hook=catalog._unique)


class Reads:
    """No mutating methods. Optional absence is only an exact S3 key 404."""
    def __init__(self, client):
        self.client = client
        self.roots = LegacyRoots(client)
        self.journal = LegacyJournal(client)

    @contextmanager
    def stream(self, bucket, path, limit, *, optional=False, etag=None):
        require(bucket in {B, search.BUCKET}, 'unexpected bucket')
        try:
            response = self.client.get_object(Bucket=bucket.split('/')[1], Key=path,
                                              **({'IfMatch': etag} if etag else {}))
        except ClientError as exc:
            code, status = s3_error_code(exc)
            if not optional or status != 404 or code not in {'NoSuchKey', '404', 'NotFound'}:
                raise
            yield None
            return
        stream = response['Body']
        try:
            n, tag = response['ContentLength'], strong_etag(response['ETag'])
            require(response['ResponseMetadata']['HTTPStatusCode'] == 200 and type(n) is int and 0 < n <= limit
                    and (etag is None or etag == tag), 'unexpected full-object S3 response: ' + path)
            yield stream, n, tag
        finally:
            stream.close()

    def get(self, bucket, path, limit, *, optional=False):
        with self.stream(bucket, path, limit, optional=optional) as result:
            if result is None:
                return None, None
            stream, n, etag = result
            raw = stream.read(n + 1)
            require(type(raw) is bytes and len(raw) == n, 'incomplete S3 read: ' + path)
            return raw, etag


def version(raw, tag):
    return legacy.Version(sha(raw), len(raw), strong_etag(tag))


def capture(reads):
    wires, versions = {}, {}

    def read(bucket, path, limit, digest):
        raw, tag = reads.get(bucket, path, limit)
        actual = version(raw, tag)
        require(actual.sha256 == digest, 'reviewed bytes differ: ' + path)
        versions[bucket + ':' + path] = asdict(actual)
        return raw, actual

    for (bucket, path), expected in pin.FIXED.items():
        raw, actual = read(bucket, path, expected.size, expected.sha256)
        require(actual == expected, 'reviewed ETag/size differs: ' + path)
        wires[path] = raw
    selection = planner.ChmSelection(pin.FIXED[B, pin.INDEX].sha256, pin.KEY)
    row = planner._selected(wires[pin.INDEX], selection)
    require(search.decode_pointer(wires[search.KEY])['desired'] == pin.SEARCH_GEN and
            decode(wires[pin.SEARCH_MANIFEST])['source_revisions'][row['repo']] == pin.SEARCH_REV,
            'reviewed Search revision differs')
    routes = catalog._sidecar(wires[pin.BASE])['f']
    owners = {}
    for item in decode(wires[pin.INDEX])['files']:
        if item['key'] in routes:
            require(not set(item.get('processing_roots', ())).intersection(pin.PROCESSING), 'shared CHM protection')
            continue
        paths = item.get('processing_roots')
        require(isinstance(paths, list) and len(paths) == 1 and paths[0] in pin.PROCESSING
                and paths[0] not in owners, 'missing or ambiguous CHM protection')
        owners[paths[0]] = item
    require(owners.keys() == pin.PROCESSING.keys(), 'absent CHM protection inventory differs')
    for path, owner in owners.items():
        record = decode(read(B, path, 128 * 1024, pin.PROCESSING[path])[0])
        require(record.get('kind') == 'reader-processing-roots' and record.get('status') == 'processing' and
                record.get('release_policy') == 'explicit-publisher-handoff' and
                record.get('resources') == [{'bucket': B, 'root': owner['root']}], 'processing protection differs')
        life.validate_processing_handoff(record, owner)
    manifest = decode(read(B, row['manifest'], 128 * 1024, pin.MANIFEST_SHA)[0])
    for member in [*manifest['chapters'], manifest['search_index']]:  # Manifest paths bound by independent wire SHA.
        raw, _ = read(B, row['root'] + '/' + member['path'], member['bytes'], member['sha256'])
        require(len(raw) == member['bytes'], 'short reviewed bundle member')
    return wires, row, versions


def projection(wires, row, pointer_raw):
    candidate = catalog._sidecar(wires[pin.BASE])
    planner._add(candidate, row)
    after = gzip.compress(v3.encode(candidate), compresslevel=9, mtime=0)
    require((sha(after), len(after)) == pin.SIDE_TARGET, 'reviewed snapshot wire differs')

    class View:
        def read_bytes(self, bucket, path):
            require(bucket == B, 'foreign Reader bucket')
            return {**wires, v3.POINTER: pointer_raw, legacy.SIDECAR: after}[path]

    view = View()
    pointer, reading = v3.current(view)
    before = v3.project_sidecar(v3.pinned_base(view, reading, {}), reading)
    target = v3.unify(view, apply=False, expected_pointer=pointer, expected_canonical=sha(after))['pointer']
    require(target['generation'] == pin.NEXT_GEN and sha(v3.encode(target)) == pin.NEXT_POINTER,
            'reviewed ordinary v3 successor differs')
    # Compare the entire projected document, not just the selected CHM route.
    next_catalog = dict(reading, parent_generation=pointer['generation'], generation=target['generation'],
                        base_sidecar=v3.metadata(B, f'reader-index/snapshots/{sha(after)}/reader_assets.json.gz', after))
    require(target['catalog']['sha256'] == sha(v3.encode(next_catalog)), 'projected v3 catalog differs')
    actual = v3.project_sidecar(candidate, next_catalog)
    require(row['key'] not in before['f'], 'CHM already projected')
    before['f'][row['key']] = planner._route(row)
    before['v3'] = actual['v3']
    require(v3.encode(before) == v3.encode(actual), 'unrelated projected route or metadata changed')
    return after, target


def plan(source, sink, index, before, after, *, now):
    return planner.plan(source, sink, selection=planner.ChmSelection(pin.FIXED[B, pin.INDEX].sha256, pin.KEY),
                        index_wire=index, before_sidecar=before, after_sidecar=after,
                        expected_parent_sha256=pin.PARENT.sha256, now=now)


def review_legacy(reads, wires, row, after, pointer_raw):
    """Run the real coordinator up to its first external-authority check.

    This S3-only review must NOT confirm its guard: no independent resolver,
    release clock or continuous writer/GC authority is available. The guarded
    client also denies every PUT (including journal claims), at transport time.
    Neither the captured plan nor a spent permit can be used to resume here.
    """
    class NoAuthority(Exception):
        pass

    def deny_write(phase):
        raise RuntimeError('read-only CHM transport refuses ' + phase)

    client = _GuardedLegacyClient(reads.client, deny_write)
    roots = LegacyRoots(client)

    class ReaderView:
        def read_bytes(self, bucket, path):
            require(bucket == B and path in {pin.READING, v3.POINTER}, 'unexpected coordinator read')
            return reads.get(B, path, promotion.LIMIT)[0]

    def stop(phase):
        require(phase == 'parents', 'no CHM resume lane')
        raise NoAuthority

    with reads.stream(B, legacy.CATALOG, pin.PARENT.size, etag=pin.PARENT.etag) as (stream, size, _):
        summary = None

        def generate(sink):
            nonlocal summary
            summary = plan(stream, sink, wires[pin.INDEX], wires[pin.BASE], after, now=pin.NOW)
            require(size == summary['parent_bytes'] == pin.PARENT.size and summary['snapshot']['path'] == pin.SNAPSHOT
                    and summary['retirement_hint'] is None, 'CHM replay plan differs')
            return summary

        try:
            legacy.publish_route_transition(parent=pin.PARENT, before_sidecar=wires[pin.BASE],
                sidecar_etag=pin.BEFORE.etag, after_sidecar=after, key=row['key'],
                expected_catalog_sha256=pin.CAT_TARGET[0], expected_catalog_bytes=pin.CAT_TARGET[1],
                expected_pointer_raw=pointer_raw, journal=LegacyJournal(client), observe=roots.observe,
                reader_catalog_digest=lambda: deny_write('independent resolver proof not supplied'),
                cas=roots.put_once, store=ReaderView(), guard=stop, resume=False, seal_kind=KIND, plan_catalog=generate)
        except NoAuthority:
            return summary
        raise RuntimeError('legacy coordinator did not stop at the read-only boundary')


def _lane(actual, parent, target):
    if actual == parent:
        return 'parent'
    if (actual.sha256, actual.size) == target and actual.etag != parent.etag:
        return 'target'
    return 'foreign'


def classify(record, seal, cat, side, pointer, snapshot, v3_claimed):
    lanes = (_lane(cat, pin.PARENT, pin.CAT_TARGET), _lane(side, pin.BEFORE, pin.SIDE_TARGET))
    if pointer != pin.POINTER or v3_claimed or snapshot == 'foreign':
        return 'inspect-only-diverged'
    if not record:
        return 'unclaimed-parents' if lanes == ('parent', 'parent') else 'unjournaled-roots'
    if (record.seal != seal or snapshot != 'target' or
            (record.catalog_etag is not None and record.catalog_etag != cat.etag) or
            (record.sidecar_etag is not None and record.sidecar_etag != side.etag)):
        return 'inspect-only-diverged'
    return {('catalog-permitted', 'parent', 'parent'): 'spent-catalog-no-replay',
            ('catalog-permitted', 'target', 'parent'): 'catalog-observed-no-replay',
            ('sidecar-permitted', 'target', 'parent'): 'spent-sidecar-no-replay',
            ('sidecar-permitted', 'target', 'target'): 'sidecar-observed-no-replay',
            ('legacy-observed', 'target', 'target'): 'legacy-observed-no-v3-admission'}.get(
                (record.state, *lanes), 'inspect-only-diverged')


def observe(reads, pointer_parent):
    parent = pin.PARENT
    cat = legacy.Version(**asdict(reads.roots.observe(legacy.CATALOG)))
    side = version(*reads.get(B, legacy.SIDECAR, catalog.MAX_SIDECAR_BYTES))
    pointer = version(*reads.get(B, v3.POINTER, promotion.LIMIT))
    snapshot, tag = reads.get(B, pin.SNAPSHOT, catalog.MAX_SIDECAR_BYTES, optional=True)
    snap = None if snapshot is None else version(snapshot, tag)
    status = ('absent' if snap is None else 'target' if (snap.sha256, snap.size) == pin.SIDE_TARGET else 'foreign')
    record = reads.journal.read(parent.sha256)
    v3_raw, _ = reads.get(B, promotion.PREFIX + pin.POINTER.sha256 + '.json', promotion.LIMIT, optional=True)
    seal = legacy.transition_seal(KIND, parent, pin.BEFORE, pin.CAT_TARGET, pin.SIDE_TARGET, pointer_parent)
    return {'state': classify(record, seal, cat, side, pointer, status, v3_raw is not None),
            'catalog': asdict(cat), 'sidecar': asdict(side), 'pointer': asdict(pointer), 'snapshot': status,
            'snapshot_version': asdict(snap) if snap else None, 'journal': asdict(record) if record else None,
            'v3_permit_sha256': sha(v3_raw) if v3_raw is not None else None}


def run(reads, *, inspect=False):
    wires, row, versions = capture(reads)
    # Reconstruct ONLY the immutable reviewed parent, never substitute a live successor on recovery.
    ref = v3.metadata(B, pin.READING, wires[pin.READING])
    original = v3.encode({'version': 1, 'kind': 'reader-reading-pointer', 'generation': pin.GEN,
                          'catalog': ref, 'resources': [ref]})
    require(sha(original) == pin.POINTER.sha256, 'reviewed pointer wire unavailable')
    observation = observe(reads, original)
    answer = {**FLAGS, 'mode': 'inspect' if inspect else 'prepare', 'key_sha256': pin.KEY,
              'observation': observation, 'input_versions': versions, 'resolver_verified': False,
              'source_bytes_verified_here': False, 'external_writers_fenced': False}
    if not inspect:
        require(observation['state'] == 'unclaimed-parents', 'not the exact unclaimed parents; inspect only')
        after, target = projection(wires, row, original)
        summary = review_legacy(reads, wires, row, after, original)
        answer.update(legacy_replay=summary, replay_timestamp=pin.NOW, projected_pointer=target,
                      processing_records_preserved=len(pin.PROCESSING), changed_routes=1)
    require(capture(reads)[2] == versions and observe(reads, original) == observation,
            'live roots/protections changed during read-only review')
    return answer


@contextmanager
def _spool(output_dir):
    # Standalone CLI only. The existing streaming planner and coordinator both allocate
    # anonymous temporary files; use private workspace disk, not /tmp.
    parent = Path(output_dir).resolve(strict=True)
    require(not parent.is_relative_to(Path('/tmp').resolve()) and
            shutil.disk_usage(parent).free > 2 * catalog.MAX_CATALOG_BYTES, 'private workspace spool space required')
    with tempfile.TemporaryDirectory(dir=parent, prefix='.chm-review-') as directory:
        prior = tempfile.tempdir
        try:
            tempfile.tempdir = directory
            yield
        finally:
            tempfile.tempdir = prior


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--resource-json', required=True)
    parser.add_argument('--output', type=Path, required=True)
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--apply', action='store_true', help='unsupported; always refused before transport')
    group.add_argument('--recover', choices=('inspect',), help='observe roots and spent permits only; never replay')
    args = parser.parse_args(argv)
    if args.apply:
        parser.error('apply unavailable: no approved live publication clock, CHM writer window or v3 permit')
    require(decode(args.resource_json) == {'key_sha256': pin.KEY}, 'only the full reviewed CHM key digest is accepted')
    require(not args.output.exists() and not args.output.is_symlink(), 'output must be a new path')
    reads = Reads(ConditionalCheckpointStore().store._client('vomebook'))
    if args.recover:
        report = run(reads, inspect=True)
    else:
        with _spool(args.output.parent):
            report = run(reads)
    with args.output.open('xb') as out:
        out.write(v3.encode(report))


if __name__ == '__main__':
    main()
