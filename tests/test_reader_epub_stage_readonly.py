"""EPUB stage observation checks exact pins and objects without remote writes."""
import copy
import hashlib
import json
import runpy
import sys
import tempfile
import unittest
import zipfile
from collections import Counter
from contextlib import redirect_stdout
from importlib import import_module
from io import BytesIO, StringIO
from pathlib import Path
from unittest.mock import Mock, call, patch

import httpx
from huggingface_hub import utils as hub_utils
from huggingface_hub.errors import HfHubHTTPError

from scripts import reader_epub_plan, reader_epub_protection, search_snapshot
from scripts import reader_epub_shadow as shadow
from scripts import reader_epub_stage_journal as journal
from scripts import reader_epub_stage_readonly as subject
from scripts.shared import READER_ASSETS_BUCKET
from tests.test_reader_epub_shadow import epub, plan
from tests.test_reader_epub_stage_journal import MemoryJournal, WHEN


BACKLOG = subject.backlog
CANON = 'chapters/ebook/epub/index.json'


def digest(value):
    return hashlib.sha256(search_snapshot.canonical(value)).hexdigest()


def fixed_epub():
    output = BytesIO()
    with zipfile.ZipFile(BytesIO(epub())) as original, zipfile.ZipFile(output, 'w') as archive:
        for name in original.namelist():
            archive.writestr(zipfile.ZipInfo(name), original.read(name))
    return output.getvalue()


class Reader:
    def __init__(self, trace):
        self.records = {}
        self.objects = {}
        self.trace = trace

    def protection(self, path):
        self.trace.append(('protection', path))
        if path not in self.records:
            raise FileNotFoundError(path)
        return self.records[path]

    def object_identity(self, root, path, expected):
        remote = root + '/' + path
        self.trace.append(('object', remote, expected['sha256'], expected['bytes']))
        if remote not in self.objects:
            raise FileNotFoundError(path)
        return self.objects[remote]


class StageFixture(unittest.TestCase):
    proof = 'current-lfs-sha256'
    selection = {}
    stage = subject
    planning = reader_epub_plan
    extra_repo = False

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / 'shadow'
        raw = fixed_epub()
        self.plan = plan(raw, proof=self.proof)
        self.plan.update(self.selection)
        self.source = source = self.plan['sources'][0]
        self.key = source['key']
        unmapped = self.proof == 'unmapped-lfs-sha256'
        if unmapped:
            source.update(reason='not_mapped', previous_revision=None,
                          previous_source_sha256=None, previous_manifest=None)
        self.previous = {'key': self.key, 'source_revision': source['previous_revision'],
                         'source_sha256': source['previous_source_sha256'],
                         'manifest': source['previous_manifest'], 'bucket': BACKLOG.READER_BUCKET}
        self.canonical = {'version': 1, 'kind': 'ebook-chapter-stream-index',
                          'files': [] if unmapped else [self.previous], 'failures': []}
        self.shard = copy.deepcopy(self.canonical)
        self.shard_path = f"chapters/ebook/epub/index-{self.plan['shard']:02d}.json"
        self.revisions = {source['repo']: source['source_revision']}
        self.corpus = {'v': 2, 'rp': [source['repo']], 'fd': [[]], 'rc': [[0, 'book', 'epub', 0, len(raw), 0]]}
        if self.extra_repo:
            repo = 'VoiceOfML/A-Other'
            self.revisions[repo] = '3' * 40
            self.corpus['rp'].append(repo)
            self.corpus['rc'].append([1, 'other', 'pdf', 0, 1, 0])
        self.plan.update(source_revisions_sha256=digest(self.revisions), canonical_index_sha256=digest(self.canonical),
                         shard_index_sha256=digest(self.shard))
        self.plan['plan_sha256'] = digest({k: v for k, v in self.plan.items() if k != 'plan_sha256'})
        report = shadow.build(self.plan, self.root, fetch=lambda _url, path, _token: path.write_bytes(raw))
        self.preview = shadow.staging_plan(self.plan, report, self.root)
        self.store = MemoryJournal()
        self.prepared = journal.begin(self.store, self.plan, self.preview, WHEN)
        self.trace = []
        self.spy(self.store, 'read_head', 'head', self.store.read_head)
        immutable_reads = patch.object(self.store, 'read_immutable', wraps=self.store.read_immutable)
        self.immutable_reads = immutable_reads.start()
        self.addCleanup(immutable_reads.stop)
        self.reader = Reader(self.trace)
        self.action = self.preview['actions'][0]
        self.reader.records[self.action['protection_path']] = search_snapshot.canonical(reader_epub_protection.make_record(
            self.plan['operation'], self.plan['plan_sha256'], self.action['root'], WHEN))
        for row in self.action['files']:
            self.reader.objects[row['remote']] = {'sha256': row['sha256'], 'bytes': row['bytes']}
        self.ptr = BACKLOG.search_publication_pointer.make_pointer(self.plan['search_generation'], None, '1' * 32)
        self.manifest_path = f"generations/{self.plan['search_generation']}/manifest.json"
        self.manifest_raw = search_snapshot.canonical({'generation': self.plan['search_generation']})
        self.search_objects = {BACKLOG.CURRENT: self.ptr, self.manifest_path: self.manifest_raw}
        self.hub = Mock(spec_set=['read_bytes'])
        self.hub.read_bytes.side_effect = self.record('search', lambda _bucket, path: self.search_objects[path])
        self.api = Mock(spec_set=['repo_info', 'get_paths_info'])
        self.heads = dict(self.revisions)
        self.api.repo_info.side_effect = self.record('dataset', lambda repo, **_kw: Mock(sha=self.heads[repo]))
        self.metadata = {source['source_revision']: [{'path': source['path'],
                          'lfs': {'sha256': source['current_source_sha256']}}]}
        if self.proof == 'exact-revision-git-blobs':
            self.metadata = {
                source['source_revision']: [{'path': source['path'], 'blob_id': source['current_git_blob']}],
                source['previous_revision']: [{'path': source['path'], 'blob_id': source['previous_git_blob']}],
            }
        self.api.get_paths_info.side_effect = self.record('metadata', lambda _repo, _paths, **kw: self.metadata[kw['revision']])
        self.fs = Mock()
        self.client = Mock()
        self.reader_pointer = {'generation': self.plan['reader_generation']}
        self.catalog = {'base_sidecar': {'sha256': 'fixture'}}
        self.route = {'s': 2, 'm': 'e', 'b': BACKLOG.READER_BUCKET, 'p': self.previous['manifest']}
        self.routes = {} if unmapped else {self.key: self.route}
        self.receipt = {'generation': self.plan['reader_generation'], 'projection_verified': True}
        # Supply remote observations and the fresh-plan service at their boundaries;
        # leave journal.load, source_records, metadata parsing and inspect's guards real.
        backlog = self.stage.backlog
        self.capture = self.spy(backlog, 'capture_search', 'capture',
                                lambda _hub: (self.ptr, self.manifest_raw, self.corpus, self.revisions, {}))
        self.planners = {name: self.spy(self.planning, name, name, lambda **_kw: self.plan)
                         for name in ('inspect', 'inspect_one', 'inspect_explicit')}
        publication = backlog.publication
        self.current = self.spy(publication, 'current', 'current', lambda _hub: (self.reader_pointer, self.catalog))
        self.pinned = self.spy(publication, 'pinned_base', 'pinned', lambda *_args: {'v': 1, 'f': self.routes})
        self.spy(publication, 'project_sidecar', 'projection', lambda base, _catalog: base)
        self.consumers = self.spy(publication, 'observe_consumer', 'consumer', lambda *_args: self.receipt)
        self.indexes = self.spy(backlog.matrix, 'read_json', 'index',
                                lambda _fs, _bucket, path: {CANON: self.canonical, self.shard_path: self.shard}[path])
        self.trace.clear()

    def record(self, name, effect):
        def wrapped(*args, **kwargs):
            self.trace.append((name, args, kwargs))
            return effect(*args, **kwargs)
        return wrapped

    def spy(self, owner, member, name, effect):
        patcher = patch.object(owner, member, side_effect=self.record(name, effect))
        result = patcher.start()
        self.addCleanup(patcher.stop)
        return result

    def inspect(self):
        return self.stage.inspect(self.store, self.plan['operation'], hub=self.hub, api=self.api,
                                  fs=self.fs, client=self.client, reader=self.reader)

    def staged(self):
        claimed = journal.claim(self.store, self.prepared)
        files = self.action['files']
        outcomes = [{'kind': 'protection', 'path': self.action['protection_path'], 'status': 'written'}]
        outcomes += [{'kind': 'object', 'path': row['remote'], 'status': 'written'} for row in files]
        receipt = {'version': 1, 'kind': 'reader-epub-protected-staging', 'operation': self.plan['operation'],
                   'plan_sha256': self.plan['plan_sha256'], 'staging_sha256': self.preview['staging_sha256'],
                   'protected_sources': 1, 'verified_objects': len(files), 'outcomes': outcomes,
                   'index_written': False, 'pointer_written': False, 'publication_ready': False,
                   'external_writers_verified': False}
        return journal.record_staged(self.store, claimed, receipt)

    def rejects(self, message, *, last=None):
        before = list(self.store.puts)
        self.trace.clear()
        with self.assertRaises(ValueError) as raised:
            self.inspect()
        self.assertEqual(str(raised.exception), message)
        self.assertEqual(self.store.puts, before)
        if last is not None:
            self.assertEqual(self.trace[-1][0], last)

    def assert_selection(self, planner, **selection):
        self.planners[planner].assert_called_once_with(hub=self.hub, api=self.api, fs=self.fs, client=self.client,
                                                      shard=self.plan['shard'], operation=self.plan['operation'], **selection)
        for name in self.planners.keys() - {planner}:
            self.planners[name].assert_not_called()

    def assert_metadata(self, *revisions):
        self.assertEqual(self.api.get_paths_info.call_args_list, [
            call(self.source['repo'], [self.source['path']], repo_type='dataset', revision=rev, expand=True)
            for rev in sorted(revisions)])


class StageReadonlyTests(StageFixture):
    def test_workflow_is_manual_and_has_no_mutating_command(self):
        import yaml
        path = Path(__file__).resolve().parents[1] / '.github/workflows/reader-epub-stage-inspect.yml'
        flow = yaml.load(path.read_text(), Loader=yaml.BaseLoader)
        self.assertEqual(set(flow['on']), {'workflow_dispatch'})
        self.assertEqual(flow['permissions'], {'contents': 'read'})
        commands = '\n'.join(x.get('run', '') for x in flow['jobs']['inspect']['steps'])
        self.assertIn('reader_epub_stage_readonly.py', commands)
        for unsafe in ('--apply', 'git push', 'workflow run', 'delete'):
            self.assertNotIn(unsafe, commands)

    def test_complete_stage_is_independently_read_and_never_written(self):
        staged = self.staged()
        before = list(self.store.puts)
        self.trace.clear()
        self.immutable_reads.reset_mock()
        self.store.read_head.reset_mock()
        n = len(self.action['files'])
        self.assertEqual(self.inspect(), {
            'version': 1, 'kind': 'reader-epub-stage-readonly-observation', 'operation': self.plan['operation'],
            'state': 'staged', 'plan_sha256': self.plan['plan_sha256'], 'search_generation': self.plan['search_generation'],
            'reader_generation': self.plan['reader_generation'], 'consumers': {'pages': self.receipt, 'hf': self.receipt},
            'expected_protections': 1, 'present_protections': 1, 'expected_objects': n, 'present_objects': n,
            'missing_objects': 0, 'candidate_complete': True, 'remote_writes': 0, 'index_written': False,
            'publication_ready': False, 'external_writers_verified': False})
        self.assertEqual(self.store.puts, before)
        op = self.plan['operation']
        immutable_paths = [journal.key(op, kind, sha) for kind, sha in (
            ('records', staged.head['record']), ('intents', staged.record['intent_sha256']),
            ('receipts', staged.record['receipt_sha256']), ('records', staged.record['prior']),
            ('records', self.prepared.head['record']))]
        self.assertEqual(self.immutable_reads.call_args_list, [call(path) for path in immutable_paths] * 2)
        self.assertEqual(self.store.read_head.call_args_list, [call(journal.key(op, 'head'))] * 2)
        self.pinned.assert_called_once_with(self.hub, self.catalog, {})
        self.assertEqual([row[0] for row in self.trace], [
            'head', 'capture', 'inspect', 'current', 'pinned', 'projection', 'index', 'index', 'metadata',
            'dataset', 'consumer', 'consumer', 'protection', *(['object'] * n), 'consumer', 'consumer',
            'search', 'search', 'current', 'index', 'index', 'head'])
        self.assertEqual(Counter(row for row in self.trace if row[0] == 'object'), Counter(
            ('object', row['remote'], row['sha256'], row['bytes']) for row in self.action['files']))
        self.assertEqual(self.hub.read_bytes.call_args_list, [call(BACKLOG.SEARCH_BUCKET, path)
                         for path in (BACKLOG.CURRENT, self.manifest_path)])
        self.assertEqual(self.indexes.call_args_list, [call(self.fs, BACKLOG.READER_BUCKET, path)
                         for path in (CANON, self.shard_path, CANON, self.shard_path)])
        self.assertEqual(self.consumers.call_args_list, [call(self.hub, surface, self.client)
                         for surface in ('pages', 'hf', 'pages', 'hf')])
        self.api.repo_info.assert_called_once_with(self.source['repo'], repo_type='dataset', timeout=30)
        self.assert_selection('inspect')
        self.assert_metadata(self.source['source_revision'])

    def test_incomplete_pending_operation_reports_missing_without_writing(self):
        journal.claim(self.store, self.prepared)
        self.reader.objects.clear()
        before = list(self.store.puts)
        for present in (1, 0):
            with self.subTest(present_protections=present):
                report = self.inspect()
                self.assertEqual((report['state'], report['candidate_complete']), ('write-intent', False))
                self.assertEqual((report['present_protections'], report['present_objects'], report['missing_objects']),
                                 (present, 0, len(self.action['files'])))
                self.assertEqual((report['remote_writes'], report['index_written'], report['publication_ready'],
                                  report['external_writers_verified']), (0, False, False, False))
                self.assertEqual(self.store.puts, before)
                self.reader.records.clear()

    def test_staged_receipt_still_requires_every_protection_and_object(self):
        self.staged()
        message = 'staged EPUB journal references missing protection or objects'
        path = self.action['protection_path']
        original = self.reader.records[path]
        self.reader.records[path] = search_snapshot.canonical(reader_epub_protection.make_record(
            self.plan['operation'], self.plan['plan_sha256'], self.action['root'], '2026-11-10T00:00:00Z'))
        self.rejects(message, last='object')
        self.assertEqual(sum(row[0] == 'object' for row in self.trace), len(self.action['files']))
        del self.reader.records[path]
        self.rejects(message, last='object')
        self.reader.records[path] = original
        del self.reader.objects[self.action['files'][0]['remote']]
        self.rejects(message, last='object')
        self.assertEqual([row[1][1] for row in self.trace if row[0] == 'consumer'], ['pages', 'hf'])

    def test_immutable_receipt_is_validated_before_and_after_member_reads(self):
        staged = self.staged()
        key = journal.key(self.plan['operation'], 'receipts', staged.record['receipt_sha256'])
        receipt = self.store.objects[key]
        self.store.objects[key] = b'changed'
        self.rejects('EPUB staging journal immutable object missing or changed', last='head')
        self.store.objects[key] = receipt

        def drift(_bucket, path):
            self.store.objects[key] = b'changed during inspection'
            return self.search_objects[path]

        with patch.object(self.hub, 'read_bytes', side_effect=self.record('search', drift)):
            self.rejects('EPUB staging journal immutable object missing or changed', last='head')
        self.assertEqual(sum(row[0] == 'head' for row in self.trace), 2)

    def test_missing_operation_and_search_pins_fail_before_planning(self):
        with patch.object(self, 'store', MemoryJournal()):
            self.rejects('EPUB stage operation is missing or not inspectable')
            self.capture.assert_not_called()
        ptr, self.ptr = self.ptr, BACKLOG.search_publication_pointer.make_pointer('8' * 64, None, '1' * 32)
        message = 'published search sources changed since EPUB staging'
        self.rejects(message, last='capture')
        self.ptr = ptr
        self.revisions[self.source['repo']] = '9' * 40
        self.rejects(message, last='capture')
        self.planners['inspect'].assert_not_called()

    def test_changed_object_or_fresh_plan_fails_closed(self):
        key = self.action['files'][0]['remote']
        self.reader.objects[key] = {'sha256': 'f' * 64, 'bytes': 1}
        with patch.object(reader_epub_plan, 'inspect', return_value={}) as proof:
            self.rejects('fresh EPUB backlog proof differs from durable plan', last='capture')
            proof.assert_called_once()
        self.rejects('EPUB staged object identity differs', last='object')
        self.assertEqual(self.consumers.call_count, 2)
        self.hub.read_bytes.assert_not_called()

    def test_generation_and_sidecar_pin_stop_before_indexes(self):
        valid = self.reader_pointer
        for pointer, catalog in ((None, self.catalog), ({'generation': 'f' * 64}, self.catalog), (valid, {})):
            with self.subTest(pointer=pointer, catalog=catalog):
                self.reader_pointer, self.catalog = pointer, catalog
                self.rejects('Reader generation changed since EPUB staging', last='current')
        self.pinned.assert_not_called()
        self.indexes.assert_not_called()

    def test_consumer_or_index_drift_never_reports_ready(self):
        self.receipt['generation'] = 'f' * 64
        for index in (self.canonical, self.shard):
            with self.subTest(index=index):
                entry = index['files'][0]
                with patch.dict(entry, {'source_sha256': 'd' * 64}):
                    self.rejects('EPUB parent indexes changed since staging', last='index')
                    self.assertEqual(self.trace[-2][1][-1], CANON)
                    self.assertEqual(self.trace[-1][1][-1], self.shard_path)
        self.consumers.assert_not_called()
        self.rejects('Reader consumer changed during EPUB stage inspection', last='consumer')

    def test_corpus_and_cross_bucket_route_checked_before_metadata(self):
        with patch.dict(self.corpus, {'rc': [[0, 'other', 'epub', 0, 1, 0]]}):
            self.rejects('EPUB source no longer matches published search corpus', last='index')
        self.route['b'] = READER_ASSETS_BUCKET  # A matching path in the wrong bucket is not the pinned route.
        self.rejects('EPUB old route or source identity changed', last='index')
        self.api.get_paths_info.assert_not_called()

    def test_pinned_sidecar_error_is_not_replaced_by_later_index_or_consumer_error(self):
        self.receipt['generation'] = 'f' * 64
        self.canonical['files'].clear()
        self.pinned.side_effect = self.record('pinned', Mock(side_effect=ValueError('sidecar snapshot checksum mismatch')))
        self.rejects('sidecar snapshot checksum mismatch', last='pinned')
        self.indexes.assert_not_called()
        self.consumers.assert_not_called()

    def test_lfs_identity_must_be_available_and_pinned_before_head_reads(self):
        rev = self.source['source_revision']
        self.metadata[rev] = []
        self.rejects('EPUB source metadata is unavailable', last='metadata')
        self.metadata[rev] = [{'path': self.source['path'], 'lfs': {'sha256': '9' * 64}}]
        self.rejects('EPUB current LFS identity changed', last='metadata')
        self.api.repo_info.assert_not_called()

    def test_immutable_intent_and_history_cannot_be_replaced_before_acceptance(self):
        staged = self.staged()
        op = self.plan['operation']
        paths = (journal.key(op, 'intents', staged.record['intent_sha256']),
                 journal.key(op, 'records', staged.record['prior']))
        message = 'EPUB staging journal immutable object missing or changed'
        for path in paths:
            with self.subTest(path=path), patch.dict(self.store.objects, {path: b'changed'}):
                self.rejects(message, last='head')
                self.assertEqual(len(self.trace), 1)

        for path in paths:
            with self.subTest(path=path):
                def drift(_bucket, key):
                    self.store.objects[path] += b' '
                    return self.search_objects[key]

                with patch.dict(self.store.objects), \
                        patch.object(self.hub, 'read_bytes', side_effect=self.record('search', drift)):
                    self.rejects(message, last='head')
                    self.assertEqual(sum(row[0] == 'head' for row in self.trace), 2)

    def test_repository_head_is_rechecked_before_consumers(self):
        self.heads[self.source['repo']] = '9' * 40
        self.receipt['generation'] = '8' * 64
        self.rejects('dataset head changed during EPUB stage inspection', last='dataset')
        self.consumers.assert_not_called()

    def test_inventory_limits_precede_protection_reads(self):
        # Exercise the same strict comparison on tiny real bundles rather than
        # allocate tens of thousands of files. Separately assert the production caps.
        self.assertEqual((subject.MAX_FILES, subject.MAX_TOTAL), (36_000, 3 * 512 * 1024 * 1024))
        objects = self.action['files']
        limits = {'MAX_FILES': len(objects), 'MAX_TOTAL': sum(row['bytes'] for row in objects)}
        with patch.multiple(subject, **limits):
            self.assertEqual(self.inspect()['present_objects'], len(objects))
            for name, limit in limits.items():
                with self.subTest(limit=name), patch.object(subject, name, limit - 1):
                    self.rejects('EPUB staged member inventory exceeds inspection limit', last='consumer')
                    self.assertEqual([row[1][1] for row in self.trace if row[0] == 'consumer'], ['pages', 'hf'])

    def test_acceptance_rechecks_each_consumer_in_order_before_root_reads(self):
        for phase, slot in (('inspection', 1), ('acceptance', 2), ('acceptance', 3)):
            with self.subTest(consumer_index=slot):
                responses = [self.receipt] * slot + [{**self.receipt, 'projection_verified': 1}]
                self.consumers.side_effect = self.record('consumer', lambda *_args: responses.pop(0))
                self.rejects(f'Reader consumer changed during EPUB stage {phase}', last='consumer')
                self.assertEqual([row[1][1] for row in self.trace if row[0] == 'consumer'], ['pages', 'hf', 'pages', 'hf'][:slot+1])
        self.hub.read_bytes.assert_not_called()

    def test_rollback_or_drift_stops_at_first_changed_root(self):
        for bad in range(5):
            with self.subTest(root=bad):
                changed = dict(self.search_objects)
                if bad == 0:
                    # Even a same-generation pointer from another transition is not the pinned bytes.
                    changed[BACKLOG.CURRENT] = BACKLOG.search_publication_pointer.make_pointer(
                        self.plan['search_generation'], '8' * 64, '2' * 32)
                if bad == 1:
                    changed[self.manifest_path] += b' '
                self.hub.read_bytes.side_effect = self.record('search', lambda _b, path: changed[path])
                pointers = iter([self.reader_pointer, {'generation': '8' * 64} if bad == 2 else self.reader_pointer])
                self.current.side_effect = self.record('current', lambda _hub: (next(pointers), self.catalog))
                indexes = iter([self.canonical, self.shard, {} if bad == 3 else self.canonical,
                                {} if bad == 4 else self.shard])
                self.indexes.side_effect = self.record('index', lambda *_args: next(indexes))
                self.rejects('Reader/search roots changed during EPUB stage inspection')
                last_consumer = max(i for i, row in enumerate(self.trace) if row[0] == 'consumer')
                self.assertEqual([row[0] for row in self.trace[last_consumer+1:]],
                                 ['search', 'search', 'current', 'index', 'index'][:bad+1])
                self.assertEqual(sum(row[0] == 'head' for row in self.trace), 1)

    def test_head_disappearance_cas_change_and_etag_only_change_fail_last(self):
        head = journal.key(self.plan['operation'], 'head')
        head_before, etag_before = self.store.read_head(head)
        journal.claim(self.store, self.prepared)  # A real alternate valid head, not a forged Current result.
        head_after, etag_after = self.store.read_head(head)
        for raw, etag in ((None, None), (head_after, etag_after), (head_before, etag_after)):
            with self.subTest(raw=raw is not None, same_bytes=raw == head_before):
                self.store.heads[head], self.store.etags[head] = head_before, etag_before

                def drift(_bucket, path):
                    self.store.heads[head], self.store.etags[head] = raw, etag
                    return self.search_objects[path]

                self.hub.read_bytes.side_effect = self.record('search', drift)
                self.rejects('EPUB staging journal changed during inspection', last='head')
                self.assertEqual(sum(row[0] == 'head' for row in self.trace), 2)

    def test_future_publication_or_failed_rollback_does_not_pass_acceptance(self):
        self.staged()
        current = self.receipt
        future = {**current, 'generation': '8' * 64}
        # A partial rollback can leave one surface on the newer generation.
        for observations in ((future,), (current, future), (current, current, future),
                             (current, current, current, future)):
            with self.subTest(consumer_reads=len(observations)):
                responses = iter(observations)
                self.consumers.side_effect = self.record('consumer', lambda *_args: next(responses))
                phase = 'inspection' if len(observations) <= 2 else 'acceptance'
                self.rejects(f'Reader consumer changed during EPUB stage {phase}', last='consumer')
                self.assertEqual(sum(row[0] == 'consumer' for row in self.trace), len(observations))
                self.assertEqual(sum(row[0] == 'head' for row in self.trace), 1)
        self.hub.read_bytes.assert_not_called()

    def test_cli_writes_only_a_new_local_observation(self):
        output = self.root.parent / 'report' / 'stage.json'
        before = list(self.store.puts)
        stdout = StringIO()
        with patch.object(subject, 'HubBucketStore', return_value=self.hub), \
                patch.object(journal, 'S3Journal', return_value=self.store), \
                patch.object(subject, 'HfApi', return_value=self.api), \
                patch.object(subject, 'HfFileSystem', return_value=self.fs), \
                patch.object(subject.httpx, 'Client') as session, \
                patch.object(subject, 'HubEpubStageReader', return_value=self.reader), redirect_stdout(stdout):
            session.return_value.__enter__.return_value = self.client
            self.assertEqual(subject.main(['--operation', self.plan['operation'], '--output', str(output)]), 0)
        receipt = json.loads(output.read_bytes())
        self.assertEqual(json.loads(stdout.getvalue()), receipt)
        self.assertEqual((receipt['state'], receipt['candidate_complete'], receipt['publication_ready']), ('prepared', False, False))
        self.assertEqual(self.store.puts, before)
        with patch.object(subject, 'HubBucketStore') as hub:
            with self.assertRaisesRegex(ValueError, '^invalid EPUB stage operation$'):
                subject.main(['--operation', 'invalid', '--output', str(output)])
            with self.assertRaisesRegex(ValueError, '^output must be a new path$'):
                subject.main(['--operation', self.plan['operation'], '--output', str(output)])
            symlink = output.with_name('dangling')
            symlink.symlink_to('absent')
            with self.assertRaisesRegex(ValueError, '^output must be a new path$'):
                subject.main(['--operation', self.plan['operation'], '--output', str(symlink)])
            hub.assert_not_called()


class StandaloneStageTests(StageFixture):
    extra_repo = True

    def setUp(self):
        scripts = str(Path(__file__).resolve().parents[1] / 'scripts')
        paths = patch.object(sys, 'path', [scripts, *sys.path])
        paths.start()
        self.addCleanup(paths.stop)
        self.stage = import_module('reader_epub_stage_readonly')
        self.planning = import_module('reader_epub_plan')
        super().setUp()

    def test_standalone_import_rechecks_all_dataset_heads_in_sorted_order(self):
        report = self.inspect()
        self.assertEqual((report['state'], report['candidate_complete'], report['remote_writes']), ('prepared', False, 0))
        self.assert_selection('inspect')
        self.assertEqual(self.api.repo_info.call_args_list,
                         [call(repo, repo_type='dataset', timeout=30) for repo in sorted(self.revisions)])
        self.assertEqual(len(self.revisions), 2)
        self.assert_metadata(self.source['source_revision'])

    def test_script_entrypoint_rejects_invalid_operation_before_constructing_readers(self):
        output = self.root.parent / 'unused.json'
        script = self.stage.__file__
        with patch.object(sys, 'argv', [script, '--operation', 'invalid', '--output', str(output)]), \
                self.assertRaisesRegex(ValueError, '^invalid EPUB stage operation$'):
            runpy.run_path(script, run_name='__main__')
        self.assertFalse(output.exists())


class GitBlobStageTests(StageFixture):
    proof = 'exact-revision-git-blobs'
    selection = {'max_attempts': 1, 'selection_offset': 4}

    def test_one_at_offset_binds_both_git_revisions(self):
        self.assertEqual(self.inspect()['state'], 'prepared')
        self.assert_selection('inspect_one', offset=4)
        self.assert_metadata(self.source['source_revision'], self.source['previous_revision'])

    def test_git_blobs_reject_lfs_or_current_and_previous_identity_changes(self):
        for rev, update in ((self.source['source_revision'], {'lfs': {'sha256': '9' * 64}}),
                            (self.source['previous_revision'], {'lfs': {'sha256': '9' * 64}}),
                            (self.source['source_revision'], {'blob_id': '9' * 40}),
                            (self.source['previous_revision'], {'blob_id': '9' * 40})):
            with self.subTest(revision=rev, update=update), patch.dict(self.metadata[rev][0], update):
                self.rejects('EPUB Git blob identity changed', last='metadata')
        self.api.repo_info.assert_not_called()


class UnmappedStageTests(StageFixture):
    proof = 'unmapped-lfs-sha256'
    selection = {'max_attempts': 1, 'selection_mode': 'explicit-source-keys-v1'}
    real_explicit = staticmethod(reader_epub_plan.inspect_explicit)

    def test_real_explicit_planner_revalidates_before_stage_member_reads(self):
        # Keep the actual backlog classifier, planner and journal validators in
        # this path. Only provide the remote observations through the fixture.
        self.capture.side_effect = self.record('capture', lambda _hub, **_kw:
                                               (self.ptr, self.manifest_raw, self.corpus, self.revisions, {}))
        self.indexes.side_effect = self.record('index', lambda _fs, _bucket, path:
                                               {CANON: self.canonical, self.shard_path: self.shard}.get(path, {}))
        self.planners['inspect_explicit'].side_effect = self.record('inspect_explicit', self.real_explicit)
        before = list(self.store.puts)
        report = self.inspect()
        self.assertEqual((report['state'], report['present_objects'], report['candidate_complete']),
                         ('prepared', len(self.action['files']), False))
        self.assertEqual(self.store.puts, before)
        self.assert_selection('inspect_explicit', source_keys=(self.key,))
        self.assert_metadata(self.source['source_revision'], self.source['source_revision'])
        self.assertEqual([row[1][1] for row in self.trace if row[0] == 'consumer'], ['pages', 'hf'] * 4)

        duplicate = {'key': self.key}
        for changed, message in (({'version': 2}, 'canonical Reader index is invalid'),
                                 ({'files': [duplicate, dict(duplicate)]}, 'duplicate canonical Reader files'),
                                 ({'checkpointed_at': WHEN}, 'fresh EPUB backlog proof differs from durable plan')):
            with self.subTest(changed=changed), patch.dict(self.canonical, changed):
                self.rejects(message)
                self.assertFalse(any(row[0] in {'protection', 'object'} for row in self.trace))
                self.assertEqual(sum(row[0] == 'head' for row in self.trace), 1)

    def test_explicit_selection_rechecks_new_lfs_identity(self):
        self.assertEqual(self.inspect()['state'], 'prepared')
        self.assert_selection('inspect_explicit', source_keys=(self.key,))
        self.assert_metadata(self.source['source_revision'])

    def test_unmapped_route_precedes_lfs_rejection(self):
        meta = self.metadata[self.source['source_revision']][0]
        self.routes[self.key] = {'b': BACKLOG.READER_BUCKET, 'p': 'chapters/ebook/epub/new/chapter-manifest.json'}
        with patch.dict(meta, {'lfs': None}):
            self.rejects('new EPUB already has a canonical route', last='index')
            self.api.get_paths_info.assert_not_called()
            self.routes.clear()
            self.rejects('new EPUB lacks independently verified LFS identity', last='metadata')
        with patch.dict(meta, {'lfs': {'sha256': '9' * 64}}):
            self.rejects('new EPUB lacks independently verified LFS identity', last='metadata')


class HubReaderTests(unittest.TestCase):
    ROOT = 'chapters/ebook/epub/' + 'a' * 64 + '/' + 'b' * 16

    def setUp(self):
        self.hub = Mock(spec_set=['read_bytes', 'pace_resolver', 'token'])
        self.hub.token.return_value = None
        self.reader = subject.HubEpubStageReader(self.hub)

    def test_protection_path_and_bytes_fail_closed(self):
        for path in (None, 'reader-index/v3/current.json'):
            with self.subTest(path=path), self.assertRaisesRegex(ValueError, '^EPUB protection key is outside the allowed namespace$'):
                self.reader.protection(path)
        self.hub.read_bytes.assert_not_called()
        op = 'f' * 32
        path = f'reader-index/processing/epub-exact-{op}-00.json'
        raw = search_snapshot.canonical(reader_epub_protection.make_record(op, 'c' * 64, self.ROOT, WHEN))
        self.hub.read_bytes.side_effect = [raw, raw + b' ']
        self.assertEqual(self.reader.protection(path), raw)
        with self.assertRaisesRegex(ValueError, '^EPUB protection must use canonical JSON$'):
            self.reader.protection(path)
        self.assertEqual(self.hub.read_bytes.call_args_list, [call(BACKLOG.READER_BUCKET, path)] * 2)

    def test_object_path_identity_stream_bounds_and_status(self):
        raw = b'synthetic member'
        expected = {'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}
        member = 'content/a b.xhtml'
        for root, path, identity, message in (
                ('wrong-root', member, expected, 'EPUB object root is outside the immutable allowlist'),
                (self.ROOT, '../outside', expected, 'invalid EPUB immutable member path'),
                (self.ROOT, 'original.epub', expected, 'invalid EPUB immutable member path'),
                (self.ROOT, member, {'bytes': 0, 'sha256': expected['sha256']}, 'invalid EPUB immutable object identity')):
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, '^' + message + '$'):
                self.reader.object_identity(root, path, identity)
        self.hub.token.assert_not_called()
        url = f"https://huggingface.co/buckets/{BACKLOG.READER_BUCKET}/resolve/{self.ROOT}/content/a%20b.xhtml"
        for status, data, error in ((200, raw, None), (404, b'', FileNotFoundError),
                                    (403, b'', HfHubHTTPError), (200, raw+b'!', ValueError),
                                    (200, raw[:-1], ValueError), (200, b'x'*len(raw), ValueError)):
            with self.subTest(status=status, data=data):
                requests = []

                def serve(request):
                    requests.append(request)
                    return httpx.Response(status, stream=httpx.ByteStream(data))

                with httpx.Client(transport=httpx.MockTransport(serve)) as session, \
                        patch.object(hub_utils, 'get_session', return_value=session):
                    if error is None:
                        self.assertEqual(self.reader.object_identity(self.ROOT, member, expected), expected)
                    else:
                        with self.assertRaises(error) as raised:
                            self.reader.object_identity(self.ROOT, member, expected)
                        if error is ValueError:
                            msg = 'EPUB staged object exceeds expected size' if len(data) > len(raw) else 'EPUB staged object differs from exact manifest'
                            self.assertEqual(str(raised.exception), msg)
                self.assertEqual([(req.method, str(req.url)) for req in requests], [('GET', url)])
                self.assertNotIn('Authorization', requests[0].headers)
        self.assertEqual(self.hub.pace_resolver.call_count, 6)
        self.assertEqual(self.hub.token.call_args_list, [call(BACKLOG.READER_BUCKET)] * 6)


if __name__ == '__main__':
    unittest.main()
