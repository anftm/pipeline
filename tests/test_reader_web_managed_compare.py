"""Offline comparison across real Pipeline producers and synthetic site responses.

The archive is intentionally not a deployment receipt: its byte proof cannot
establish that GitHub selected it. No fixture requires the other repositories.
"""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import gzip
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from scripts import publish_reader_v3 as reader, reader_route_control as control
from scripts import reader_web_batch_plan as plan, reader_web_hold_admission as admission
from scripts import reader_web_managed_compare as managed, reader_web_managed_review as schema
from scripts import reader_web_pages_artifact as artifact, reader_web_pages_operator as operator
from scripts import search_artifact_store, search_daily_journal, search_snapshot, search_transition as tx
from scripts.reader_web_exact_legacy import route
from tests.test_reader_web_managed_paths import fixture as bundle_fixture, packed as bundle_zip
from tests.test_reader_web_pages_artifact import tar_bytes, zip_bytes
from tests.test_search_snapshot import fixture as search_fixture
from tests.test_search_transition import MemoryStore, default_receipt, receipt

PAGES_SHA = '8' * 40
SPACE_SHA = '7' * 40
BUILT = datetime(2026, 1, 1, tzinfo=timezone.utc)
UPDATED = '2026-01-01T00:00:00.123456789Z'
PAGES_RUN, FULL_RUN = 401, 399
PDF = 'org/books\0book.pdf'
CHM = 'org/books\0book.chm'
FAILED = 'org/books\0failed.pdf'
SUPPRESSED = 'org/books\0hidden.mht'
LOADED = (managed.SPACE, '/api/search-data-generation')
HF_STATUS = (managed.SPACE, '/api/reader-v3-status')
HF_SIDECAR = (managed.SPACE, '/api/reader-assets')


def digest(raw):
    return sha256(raw).hexdigest()


def wire(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':')).encode()


def pack(value):
    return gzip.compress(wire(value), mtime=0)


def page_key(member):
    return managed.PAGES, '/search/' + member


def archive_proof(captures):
    contents = [(name, captures[page_key(name)]) for name in
                (artifact.RELEASE, artifact.RECEIPT, artifact.SIDECAR, artifact.MANIFEST)]
    raw = zip_bytes(tar_bytes(contents=contents))
    return artifact._proof(BytesIO(raw), len(raw), lambda: None)


def staged_search():
    with TemporaryDirectory() as scratch:
        root = Path(scratch)
        pages, space = root / 'pages', root / 'space'
        search_fixture(pages, 'pages')
        search_fixture(space, 'space')
        source = root / 'source.json'
        source.write_bytes(gzip.decompress((pages / 'search_data.json.gz').read_bytes()))
        report = search_snapshot.build_manifest(pages, space, {'VoiceOfML/Test': 'a' * 40}, source)
    manifest = search_artifact_store.make_manifest(report)
    return manifest, search_snapshot.canonical(manifest)


def terminal_search(generation):
    # An aborted, never-started candidate leaves an exact terminal parent.
    store = MemoryStore()
    store.pointer = tx.make_pointer(generation, 'a' * 64, '3' * 32)
    observations = {f'{site}{suffix}': make(site, generation) for site in ('pages', 'space')
                    for suffix, make in (('_receipt', receipt), ('_default', default_receipt))}
    current = tx.begin(store, parent_pointer=store.pointer, candidate='b' * 64, source_revisions_sha256='c' * 64,
                       transition='4' * 32, **observations)
    tx.finish_rollback(store, current, prepared_head=current.head['record'], **observations)
    return store


def seal_reader(members, review, pair):
    old, new = pair
    source = 'c' * 64
    reading_path = f'objects/cc/{source}/0123456789abcdef/reading-manifest.json'
    catalog = {'version': 3, 'kind': 'reader-reading-catalog', 'parent_generation': None,
               'suppressed_sources': [SUPPRESSED], 'files': {PDF: {
                   'resource': reader.metadata(reader.shared.READER_ASSETS_BUCKET, reading_path, b'fixture manifest'),
                   'source_sha256': source, 'reading_generation': 'e' * 64,
               }}}
    book = f'chapters/ebook/chm/{source}/0123456789abcdef/chapter-manifest.json'
    before = pack({'v': 1, 'f': {
        old['key']: route(old), SUPPRESSED: route(old),
        CHM: {'s': 2, 'm': 'e', 'b': reader.ASSETS, 'p': book, 'c': book, 'cb': reader.ASSETS,
              'f': f'native/ebook/chm/{source}/document.epub'},
        FAILED: {'s': 4, 'oe': 'fixture failed conversion'},
    }})
    parent_base, ref = control.prepare_base(catalog, before)
    parent = reader.commit_catalog(None, catalog | {'base_sidecar': ref}, None)['pointer']

    class ReaderInputs:
        def read_bytes(self, bucket, path):
            assert bucket == reader.ASSETS
            return {reader.POINTER: reader.encode(parent), ref['path']: parent_base,
                    parent['catalog']['path']: reader.encode(catalog | {
                        'base_sidecar': ref, 'generation': parent['generation']})}[path]

    _, successor, after = plan.project(ReaderInputs(), before, [pair])
    target_base, ref = control.prepare_base(catalog, after)
    target_raw = reader.encode(catalog | {'base_sidecar': ref, 'generation': successor['generation'],
                                          'parent_generation': parent['generation']})
    assert digest(target_raw) == successor['catalog']['sha256']
    review.update(parent_pointer=parent, target_pointer=successor,
                  sidecar={'before_sha256': digest(before), 'after_sha256': digest(after)})
    members.update({'pointer.json': reader.encode(parent), 'sidecar-before.gz': before, 'sidecar-after.gz': after})
    # Pages preserves failed-entry diagnostics while Space emits {"s":4}.
    projected = reader.project_sidecar(json.loads(gzip.decompress(target_base)), json.loads(target_raw))
    assert projected['f'][new['key']] == route(new)
    return target_base, target_raw, projected


def registry_for(old, new, search_generation, parent):
    failure = {k: old[k] for k in ('key', 'repo', 'path', 'extension', 'source_sha256')}
    failure.update(profile=admission.PROFILE, source_revision='1' * 40, error='parity_anchors',
                   profile_upgrade_hold=True)
    value = {'version': 1, 'scope': 'remaining_mht_parity_anchors', 'search_generation': search_generation,
             'pages_commit': PAGES_SHA, 'space_commit': SPACE_SHA, 'reader_parent': operator.identity(parent),
             'rows': [{'failure': failure, 'old_source_sha256': old['source_sha256'], 'require_clean': True,
                       'candidate': {k: new[k] for k in ('source_revision', 'source_sha256', 'sha256', 'bytes')}}]}
    value['rows'][0]['candidate']['source_revision'] = '2' * 40
    return reader.encode(value), failure


def web_bundle(search_generation, *, with_hold):
    [(old, new)], members, review = bundle_fixture(1, 'mht')
    old_raw = ('old:' + old['path']).encode()
    old['bytes'] = len(old_raw)
    old_manifest = reader.encode({'kind': 'web-document-stream', 'version': 1, 'path': 'document.html',
                                  'source_extension': 'mht',
                                  **{k: old[k] for k in ('source_sha256', 'bytes', 'sha256')}})
    row, = review['rows']
    row['old_manifest_sha256'] = digest(old_manifest)
    if with_hold:
        new['profile'] = admission.PROFILE
    base, catalog, projected = seal_reader(members, review, (old, new))
    before = json.loads(members['canonical-before.json'])
    if with_hold:
        registry_raw, failure = registry_for(old, new, search_generation, review['parent_pointer'])
        review[admission.DIGEST_FIELD] = digest(registry_raw)
        members[admission.MEMBER] = registry_raw
        before['failures'].append(failure)
    parent = reader.encode(before | {'files': [old, *before['files'][1:]]})
    successor = plan.canonical({'mht': parent}, [(old, new)], review['operation'], managed=True)['mht']
    members.update({'canonical-before.json': parent, 'canonical-after.json': successor})
    review['canonical'].update(before_sha256=digest(parent), after_sha256=digest(successor))
    parsed, data, parents, _ = schema.parse(*bundle_zip(members, review))
    held = None
    if with_hold:
        registry = admission.parse(data[admission.MEMBER], parsed[admission.DIGEST_FIELD])
        facts = {'mismatch': [], 'images': 2, 'decoded': 2, 'width': 390, 'scroll': 391,
                 'blocked_requests': 0, 'passed': True,
                 'clean': {'posts': 3, 'rendered': 3, 'exact': True, 'images': 1, 'decoded': 1,
                           'width': 390, 'scroll': 390}}
        replay = {site: {'sha': code, 'documents': {new['sha256']: facts}}
                  for site, code in (('search', PAGES_SHA), ('hf-search', SPACE_SHA))}
        pointer, routes = parsed['parent_pointer'], {old['key']: route(old)}
        proof = admission.validate_proof(registry, parsed, parents, reader_pointer=pointer, routes=routes,
                                         report=replay, search_generation=search_generation,
                                         pages_commit=PAGES_SHA, space_commit=SPACE_SHA)
        held = dict(registry_raw=registry_raw, parents=parents, pointer=pointer, routes=routes,
                    replay=replay, prior_proof=proof)
    captures = {(managed.BUCKET, old['object']): old_raw,
                (managed.BUCKET, old['manifest']): old_manifest,
                (managed.BUCKET, new['manifest']): data['0000/document-manifest.json'],
                (managed.PROXY, new['object']): data['0000/document.html']}
    return parsed, base, catalog, projected, captures, held


def compare_fixture(manifest, manifest_raw, terminal, *, with_hold=False):
    generation = manifest['generation']
    review, base, catalog, projected, captures, held = web_bundle(generation, with_hold=with_hold)
    parent, target = review['parent_pointer'], review['target_pointer']
    search_pin = search_daily_journal.inspect(terminal)
    claim = operator.make_claim(operator.identity(parent), operator.identity(target), search_pin, PAGES_SHA,
                                '777', BUILT, pipeline_sha='6' * 40, maintenance_sha256='9' * 64)
    release = {'version': 1, 'run_id': PAGES_RUN, 'run_attempt': 1, 'code_proof_run_id': FULL_RUN,
               'code_proof_run_attempt': 1, 'workflow_sha': PAGES_SHA, 'code_sha': PAGES_SHA,
               'event': 'workflow_dispatch', 'reader_refresh_id': claim['operation'],
               'search_generation': generation, 'reader_generation': target['generation'],
               'reader_catalog_sha256': target['catalog']['sha256']}
    sidecar = pack(projected)
    status = {'version': 1, 'active': True, **projected['v3']}
    hf = deepcopy(projected)
    hf['f'][FAILED] = {'s': 4}
    captures.update({page_key(artifact.RELEASE): (json.dumps(release, sort_keys=True) + '\n').encode(),
                     page_key(artifact.RECEIPT): wire(status | {'surface': 'pages',
                         'sidecar_sha256': digest(sidecar), 'reader_contract': 'pdf-reading-v3-v1'}),
                     page_key(artifact.SIDECAR): sidecar, page_key(artifact.MANIFEST): manifest_raw,
                     HF_STATUS: wire(status | {'surface': 'hf'}), HF_SIDECAR: wire(hf)})
    api_generation = 'api:' + digest(b'fixture loaded index')
    captures[LOADED] = wire({'generation': generation, 'surface': 'space', 'verified': True,
                            'files': len(manifest['files']['space']), 'records': manifest['record_count'],
                            'api_generation': api_generation})
    pin = {'version': 1, 'kind': 'reader-web-managed-space-pin', 'repo': 'VoiceOfML/Search',
           'sha': SPACE_SHA, 'generation': generation, 'updated_at': UPDATED, 'api_generation': api_generation}
    metadata = {'repo': 'VoiceOfML/Search', 'repo_sha': SPACE_SHA, 'runtime_sha': SPACE_SHA, 'stage': 'RUNNING',
                'configured_generation': generation, 'updated_at': UPDATED}
    return dict(claim=claim, now=BUILT + timedelta(minutes=20), pages_run=PAGES_RUN, full_run=FULL_RUN,
                archive_proof=archive_proof(captures), review=review, reader_pointer_raw=reader.encode(target),
                catalog_raw=catalog, base_packed=base, search_pin=search_pin,
                search_observed=search_daily_journal.inspect(terminal), search_manifest_raw=manifest_raw,
                space_pin=pin, space_metadata=metadata, captures=captures, hold_parent=held)


class ManagedComparisonTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.manifest, cls.manifest_raw = staged_search()

    def setUp(self):
        self.terminal = terminal_search(self.manifest['generation'])
        self.args = compare_fixture(self.manifest, self.manifest_raw, self.terminal)

    def check(self, **changes):
        return managed.compare(**(self.args | changes))

    def reject(self, reason, **changes):
        with self.assertRaisesRegex(ValueError, reason):
            self.check(**changes)

    def capture(self, key, raw):
        return self.args['captures'] | {key: raw}

    def test_compares_offline_without_issuing_authority(self):
        before = deepcopy(self.args)
        counts = self.terminal.writes, self.terminal.creates, self.terminal.pointer_writes
        result = self.check()
        self.assertIs(result['publication_ready'], False)
        self.assertEqual(result['remote_writes'], 0)
        self.assertEqual((result['catalog_file_count'], result['route_count'], result['web_rows']), (1, 4, 1))
        self.assertEqual(result['space_filtered_route_count'], 0)
        self.assertEqual((result['operation'], result['reader_generation'], result['search_generation']), (
            self.args['claim']['operation'], self.args['review']['target_pointer']['generation'],
            self.manifest['generation']))
        self.assertEqual(result['pages_archive_member_sha256'], {
            member: digest(self.args['captures'][page_key(member)]) for member in
            (artifact.RELEASE, artifact.RECEIPT, artifact.SIDECAR, artifact.MANIFEST)})
        self.assertEqual(self.args, before)
        self.assertEqual((self.terminal.writes, self.terminal.creates, self.terminal.pointer_writes), counts)

    def test_all_four_pages_members_require_exact_archive_bytes(self):
        for member in (artifact.RELEASE, artifact.RECEIPT, artifact.SIDECAR, artifact.MANIFEST):
            with self.subTest(member=member):
                key = page_key(member)
                raw = self.args['captures'][key]
                changed = raw + b' ' if member != artifact.SIDECAR else gzip.compress(gzip.decompress(raw), mtime=1)
                self.reject('bytes differ from archive proof', captures=self.capture(key, changed))
        raw = search_snapshot.canonical(self.manifest | {'additional_checks': {'fixture': 'changed'}})
        captures = self.capture(page_key(artifact.MANIFEST), raw)
        self.reject('not the vetted immutable manifest', captures=captures, archive_proof=archive_proof(captures))

    def test_packed_reader_receipt_still_requires_its_internal_digest(self):
        key = page_key(artifact.SIDECAR)
        captures = self.capture(key, gzip.compress(gzip.decompress(self.args['captures'][key]), mtime=1))
        proof = self.args['archive_proof'] | {'sidecar_sha256': digest(captures[key])}
        self.reject('Pages Reader receipt sidecar_sha256 mismatch', captures=captures, archive_proof=proof)

    def test_first_attempt_and_distinct_full_proof_are_not_implied_by_equal_bytes(self):
        for field, value in (('run_id', PAGES_RUN + 1), ('run_attempt', 2), ('run_attempt', True),
                             ('code_proof_run_id', PAGES_RUN), ('code_proof_run_attempt', 2),
                             ('code_proof_run_attempt', 1.0), ('workflow_sha', 'a' * 40),
                             ('reader_refresh_id', 'f' * 32), ('event', 'push')):
            with self.subTest(field=field, value=value):
                key = page_key(artifact.RELEASE)
                release = json.loads(self.args['captures'][key]) | {field: value}
                captures = self.capture(key, wire(release))
                self.reject('Pages release receipt differs', captures=captures, archive_proof=archive_proof(captures))
        self.reject('invalid admitted Pages run', full_run=PAGES_RUN)
        self.reject('invalid admitted Pages run', pages_run=True)
        self.reject('Pages release receipt differs', full_run=FULL_RUN - 1)

    def test_claim_timing_and_exact_reader_pointer(self):
        self.check(now=BUILT)
        for now in (BUILT - timedelta(seconds=1), BUILT + timedelta(seconds=operator.LEASE_SECONDS)):
            self.reject('outside its comparison interval', now=now)
        self.reject('requires a supplied UTC check time', now=BUILT.replace(tzinfo=None))
        self.reject('invalid managed Pages claim pin', claim=self.args['claim'] | {'operation': 'f' * 32})
        self.reject('promoted pointer differs', reader_pointer_raw=self.args['reader_pointer_raw'] + b'\n')
        review = deepcopy(self.args['review'])
        review['parent_pointer']['catalog']['sha256'] = 'f' * 64
        self.reject('Reader parent or promoted pointer differs', review=review)

    def test_search_requires_settled_resampled_journal_and_vetted_manifest(self):
        settled = self.args['search_observed']
        for field, value in (('state', 'prepared'), ('sequence', True), ('external_writers_verified', True),
                             ('records_audited', 1.0), ('remote_writes', False), ('version', 1.0)):
            with self.subTest(field=field):
                self.reject('invalid or nonterminal Search journal', search_observed=settled | {field: value})
        for field in ('head_sha256', 'head_etag_sha256', 'pointer_sha256'):
            with self.subTest(field=field):
                self.reject('journal or exact pointer changed', search_observed=settled | {field: 'f' * 64})
        other = settled | {'head_sha256': 'f' * 64}
        self.reject('journal differs from the claim pin', search_pin=other, search_observed=other)
        manifest = deepcopy(self.manifest)
        item = manifest['objects']['space']['search_data.json.gz']
        item['object'] = 'objects/sha256/ff/' + 'f' * 64
        self.reject('invalid immutable Search manifest', search_manifest_raw=search_snapshot.canonical(manifest))
        self.reject('invalid immutable Search manifest', search_manifest_raw=self.manifest_raw + b'\n')

        checked = self.manifest | {'additional_checks': {'fixture': 'checked'}}
        self.assertEqual(managed._search(self.args['search_pin'], settled, self.args['claim']['target'],
                                         search_snapshot.canonical(checked)), checked)

        # Change only the gzip representation of one shareable member at a time.
        with TemporaryDirectory() as scratch:
            pages = Path(scratch) / 'pages'
            search_fixture(pages, 'pages')
            changed = {name: gzip.compress(gzip.decompress((pages / name).read_bytes()), mtime=1)
                       for name in search_snapshot.SHAREABLE}
        identity = {k: v for k, v in self.manifest.items() if k not in {
            'generation', 'remote_writes', 'publication_ready', 'objects', 'object_layout'}}
        for name, raw in changed.items():
            with self.subTest(split_member=name):
                files = deepcopy(identity['files'])
                files['space'][name] = {'sha256': digest(raw), 'bytes': len(raw)}
                split = identity | {'files': files}
                generation = digest(search_snapshot.canonical(split))
                manifest = search_artifact_store.make_manifest(
                    split | {'generation': generation, 'remote_writes': 0, 'publication_ready': False})
                terminal = terminal_search(generation)
                pin = search_daily_journal.inspect(terminal)
                target = {'search_generation': generation, 'search_head': pin['head_sha256']}
                with self.assertRaisesRegex(ValueError, 'Pages and Space shared files differ'):
                    managed._search(pin, search_daily_journal.inspect(terminal), target,
                                    search_snapshot.canonical(manifest))

    def test_detached_space_pin_and_loaded_api_are_separate(self):
        self.reject('independently reviewed Space pin', space_pin=None)
        for field, value in (('repo', 'fixture/other'), ('repo_sha', 'f' * 40), ('runtime_sha', 'f' * 40),
                             ('stage', 'SLEEPING'), ('configured_generation', 'f' * 64),
                             ('updated_at', '2026-01-01T00:00:00.123456788Z')):
            with self.subTest(field=field):
                self.reject('Space .* differs', space_metadata=self.args['space_metadata'] | {field: value})
        # Same instant after truncation to microseconds is not an exact observation.
        self.reject('update timestamp differs', space_metadata=self.args['space_metadata'] | {'updated_at': UPDATED[:26] + 'Z'})
        for updated in ('2026-02-30T00:00:00Z', UPDATED[:-1] + '+00:00', '2026-01-01T00:00:00'):
            with self.subTest(updated=updated):
                self.reject('independently reviewed Space pin', space_pin=self.args['space_pin'] | {'updated_at': updated},
                            space_metadata=self.args['space_metadata'] | {'updated_at': updated})
        loaded = json.loads(self.args['captures'][LOADED])
        for field, value in (('generation', 'e' * 64), ('surface', 'pages'), ('verified', 1), ('files', 1),
                             ('records', True), ('records', 1.0), ('api_generation', 'api:' + 'f' * 64)):
            with self.subTest(field=field):
                self.reject('Space loaded Search generation', captures=self.capture(LOADED, wire(loaded | {field: value})))

    def test_exact_asset_channel_path_bytes_and_reviewed_route(self):
        row, = self.args['review']['rows']
        for key, channel in (((managed.BUCKET, row['old']['object']), managed.PROXY),
                             ((managed.PROXY, row['new']['object']), managed.BUCKET),
                             ((managed.BUCKET, row['old']['manifest']), managed.PROXY),
                             ((managed.BUCKET, row['new']['manifest']), managed.PROXY)):
            with self.subTest(path=key[1], channel=channel):
                seen = self.args['captures'].copy()
                raw = seen.pop(key)
                self.reject('channel or exact path differs', captures=seen | {(channel, key[1]): raw})
                self.reject('channel or exact path differs', captures=seen | {(key[0], key[1] + '?alias'): raw})
                self.reject('bytes differ from the review', captures=seen | {key: b'x' * len(raw)})
                self.reject('invalid reviewed Web asset', captures=seen | {key: bytearray(raw)})
        hf = json.loads(self.args['captures'][HF_SIDECAR])
        hf['f'][row['new']['key']] = route(row['old'])
        self.reject('HF Reader sidecar lacks an exact reviewed Web route', captures=self.capture(HF_SIDECAR, wire(hf)))
        status = json.loads(self.args['captures'][HF_STATUS]) | {'files': True}
        self.reject('HF Reader status files mismatch', captures=self.capture(HF_STATUS, wire(status)))

    def test_hold_requires_parent_phase_evidence_and_detached_space_pin(self):
        self.reject('no-hold review cannot carry a hold proof', hold_parent={})
        self.args = compare_fixture(self.manifest, self.manifest_raw, self.terminal, with_hold=True)
        self.assertEqual(self.check()['web_rows'], 1)
        self.reject('requires its independently sealed v1 parent proof', hold_parent=None)
        held = self.args['hold_parent']
        self.reject('Reader parent differs', hold_parent=held | {'pointer': self.args['review']['target_pointer']})
        new = self.args['review']['rows'][0]['new']
        self.reject('old route set differs', hold_parent=held | {'routes': {new['key']: route(new)}})
        self.reject('proof differs from prior proof', hold_parent=held | {
            'prior_proof': held['prior_proof'] | {'canonical_parent_sha256': 'f' * 64}})
        self.reject('admission registry digest', hold_parent=held | {'registry_raw': held['registry_raw'] + b'\n'})
        self.reject('independently reviewed Space pin', space_pin=None)
        # Even a new pin matching both Space SHAs does not re-pin the old replay.
        sha = 'a' * 40
        self.reject('observed Search, Pages, Space or Reader parent differs',
                    space_pin=self.args['space_pin'] | {'sha': sha},
                    space_metadata=self.args['space_metadata'] | {'repo_sha': sha, 'runtime_sha': sha})


if __name__ == '__main__':
    unittest.main()
