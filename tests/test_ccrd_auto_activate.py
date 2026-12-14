"""Manual CCRD activation requires exact staged bytes and never retries a write."""
import json
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import httpx

from scripts import ccrd_auto_activate as subject
from scripts import ccrd_transaction as tx
from tests.test_ccrd_auto_stage import FakeHub
from tests.test_ccrd_metadata_patch import NEW
from tests.test_ccrd_pointer_transition import PointerMemory
from tests.test_ccrd_publication_coordinator import CoordinatorTests
from tests.test_ccrd_space_activation import NEW_REV, REV
from tests.test_ccrd_stage_manifest import ManifestMemoryStore
from tests.test_ccrd_transaction import MemoryStore


class ActivationHub(FakeHub):
    def __init__(self, test):
        self.index_status, self.index_revision = 200, REV
        super().__init__(test, REV)

    def request(self, request):
        if not request.url.path.startswith('/api/resolve-cache/'):
            return super().request(request)
        self.calls.append((request.method, request.url.path))
        self.test.assertEqual(request.method, 'GET')
        self.test.assertEqual(request.url.host, 'huggingface.co')
        self.test.assertEqual(request.url.raw_path,
                              f'/api/resolve-cache/spaces/vomebook/Search/{REV}/data%2Findex-release.json'.encode())
        self.test.assertEqual(request.headers.get('Authorization'), 'Bearer fixture')
        self.test.assertEqual(request.headers.get('Cache-Control'), 'no-cache')
        return httpx.Response(self.index_status, content=self.test.parent_activation,
                              headers={'X-Repo-Commit': self.index_revision})


class AutoActivateTests(CoordinatorTests):
    def setUp(self):
        super().setUp()
        self.hub = ActivationHub(self)
        self.api.token = 'fixture'
        self.api.endpoint = 'https://huggingface.co'
        self.store.generation = self.plan_value['generation']
        self.parent_store = ManifestMemoryStore(self.pointer)
        self.parent_store.generation = self.manifest_parent_generation()
        self.parent_store.raw_manifest = self.pointer
        self.store_requests = []
        self.enterContext(patch.object(subject.stage, '_read_pointer',
                                       side_effect=AssertionError('current.json is not the immutable parent')))

    def bundle(self):
        path = self.root / 'bundle'; path.mkdir()
        (path / 'parent-pointer.json').write_bytes(self.pointer)
        (path / 'description.json').write_bytes(subject.lifecycle.canonical(self.description))
        (path / 'staging-plan.json').write_bytes(subject.lifecycle.canonical(self.plan_value))
        (path / 'stage-result.json').write_bytes(subject.lifecycle.canonical({
            'generation': self.plan_value['generation'], 'manifest_sha256': self.plan_value['manifest_sha256'],
            'candidate_description_sha256': self.description['candidate_identity']}))
        (path / 'new-source.txt').write_bytes(NEW.encode())
        return path

    def download_metadata(self, key, _entry, target):
        prefix = f"generations/{self.plan_value['generation']}/"
        if not key.startswith(prefix):
            raise AssertionError('unexpected staged metadata path')
        source = self.output / key[len(prefix):]
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(source.read_bytes())

    def store_factory(self, *, generation):
        self.store_requests.append(generation)
        return {self.store.generation: self.store, self.parent_store.generation: self.parent_store}[generation]

    def start(self, bundle, journal, pointer, *, metadata_root=None, download=None):
        return subject.start(bundle, token='fixture', api=self.api, journal=journal, pointer_store=pointer,
                             store_factory=self.store_factory, capture=lambda *_: (NEW.encode(), self.capture()),
                             get=self.get, download=download or self.download_metadata,
                             metadata_root=metadata_root or self.root / 'activation-metadata')

    def test_one_activation_persists_intent_then_commits_once(self):
        bundle = self.bundle(); journal = MemoryStore(); pointer = PointerMemory(self.pointer)
        self.store.generation = self.plan_value['generation']; self.api.create_commit.side_effect = TimeoutError('lost')
        with patch.object(subject.stage.consumer, 'observe', return_value=self.observed):
            with self.assertRaises(TimeoutError):
                self.start(bundle, journal, pointer)
            self.assertEqual(tx.load(journal).record['state'], 'space-claimed')
            with self.assertRaisesRegex(ValueError, 'unfinished work'):
                self.start(bundle, journal, pointer, metadata_root=self.root / 'second-metadata')
        self.api.create_commit.assert_called_once(); self.assertEqual(pointer.writes, 0)

    def test_pre_cutover_activation_can_read_back_the_exact_new_child(self):
        bundle = self.bundle(); journal = MemoryStore(); pointer = PointerMemory(self.pointer)
        def commit(**kwargs):
            self.assertEqual((kwargs['revision'], kwargs['parent_commit']), ('main', REV))
            self.hub.revision = NEW_REV
            self.api.space_info.return_value = SimpleNamespace(sha=NEW_REV)
            return SimpleNamespace(oid=NEW_REV)
        self.api.create_commit.side_effect = commit
        with patch.object(self.parent_store, 'read_manifest', wraps=self.parent_store.read_manifest) as read, \
                patch.object(subject.stage.consumer, 'observe', return_value=self.observed):
            self.assertEqual(self.start(bundle, journal, pointer)['space_revision'], NEW_REV)
        self.assertEqual(self.store_requests, [self.plan_value['generation'], self.manifest_parent_generation()])
        self.assertGreaterEqual(read.call_count, 3)
        self.api.create_commit.assert_called_once()
        self.assertEqual(tx.load(journal).record['state'], 'space-claimed')
        self.assertEqual(pointer.writes, 0)

    def test_cutover_blocks_activation_at_entry_intent_and_commit(self):
        bundle = self.bundle()
        for boundary in ('entry', 'intent', 'commit'):
            journal = MemoryStore(); pointer = PointerMemory(self.pointer)
            self.hub.revision, self.hub.raw = REV, False
            if boundary == 'entry':
                self.hub.cutover()
            real_plan, put_head = subject.space.plan, journal.put_head

            def plan(*args, **kwargs):
                result = real_plan(*args, **kwargs)
                if boundary == 'intent':
                    self.hub.cutover()
                return result

            def write_head(raw, expected_etag):
                put_head(raw, expected_etag)
                if boundary == 'commit' and tx.load(journal).record['state'] == 'space-claimed':
                    self.hub.cutover()

            with self.subTest(boundary=boundary), patch.object(subject.space, 'plan', side_effect=plan), \
                    patch.object(journal, 'put_head', side_effect=write_head), \
                    patch.object(subject.stage.consumer, 'observe', return_value=self.observed), \
                    self.assertRaisesRegex(RuntimeError, 'raw activation path exists'):
                self.start(bundle, journal, pointer, metadata_root=self.root / boundary)
            if boundary == 'commit':
                self.assertEqual(tx.load(journal).record['state'], 'space-claimed')
            else:
                self.assertFalse(journal.intents or journal.records or journal.head)
            self.api.create_commit.assert_not_called()
            self.assertEqual(pointer.writes, 0)

    def test_lost_journal_record_response_does_not_authorize_the_head_cas(self):
        bundle = self.bundle(); journal = MemoryStore(); pointer = PointerMemory(self.pointer)
        put_record = journal.put_record

        def lost_response(key, raw):
            put_record(key, raw)
            self.hub.cutover()
            raise TimeoutError('lost journal record response')

        with patch.object(journal, 'put_record', side_effect=lost_response) as record, \
                patch.object(journal, 'put_head', wraps=journal.put_head) as head, \
                patch.object(subject.stage.consumer, 'observe', return_value=self.observed), \
                self.assertRaisesRegex(RuntimeError, 'raw activation path exists'):
            self.start(bundle, journal, pointer)
        record.assert_called_once(); head.assert_not_called()
        self.assertEqual((len(journal.intents), len(journal.records)), (1, 1))
        self.assertIsNone(journal.head); self.api.create_commit.assert_not_called()
        self.assertEqual(pointer.writes, 0)

    def test_missing_manifest_or_foreign_pointer_cannot_create_intent(self):
        bundle = self.bundle(); journal = MemoryStore(); pointer = PointerMemory(b'foreign')
        with self.assertRaisesRegex(ValueError, 'live pointer differs'):
            self.start(bundle, journal, pointer)
        self.assertIsNone(journal.head); self.api.create_commit.assert_not_called()
        pointer.raw = self.pointer; self.store.raw_manifest = b'foreign'
        with self.assertRaisesRegex(ValueError, 'immutable manifest'):
            self.start(bundle, journal, pointer)
        self.assertIsNone(journal.head); self.api.create_commit.assert_not_called()

    def test_absent_or_changed_immutable_parent_rejects_before_any_intent(self):
        bundle = self.bundle()
        for raw in (None, self.pointer + b'\n', self.target_manifest):
            journal, pointer = MemoryStore(), PointerMemory(self.pointer)
            self.parent_store.raw_manifest = raw
            with self.subTest(raw_present=raw is not None), \
                    self.assertRaisesRegex(ValueError, 'parent immutable manifest is missing or differs'):
                self.start(bundle, journal, pointer)
            self.assertFalse(journal.intents or journal.records or journal.evidence or journal.head)
            self.assertEqual((journal.writes, pointer.writes, self.parent_store.manifest_creates), (0, 0, 0))
        self.api.create_commit.assert_not_called()

    def test_authenticated_activation_must_name_the_exact_parent_key_and_digest(self):
        bundle = self.bundle()
        original = self.parent_activation
        for changes in ({'path': 'current.json'}, {'sha256': '0' * 64}, {'bucket': 'foreign/bucket'}):
            journal, pointer = MemoryStore(), PointerMemory(self.pointer)
            self.parent_activation = subject.lifecycle.canonical({**json.loads(original), **changes})
            with self.subTest(changes=changes), \
                    patch.object(self.parent_store, 'read_manifest') as read, \
                    self.assertRaisesRegex(ValueError, 'activation differs'):
                self.start(bundle, journal, pointer)
            read.assert_not_called()
            self.assertFalse(journal.intents or journal.records or journal.head)
            self.assertEqual(pointer.writes, 0)
        self.parent_activation = original
        for status, revision in ((404, REV), (302, REV), (200, NEW_REV)):
            journal, pointer = MemoryStore(), PointerMemory(self.pointer)
            self.hub.index_status, self.hub.index_revision = status, revision
            with self.subTest(status=status, revision=revision), \
                    self.assertRaisesRegex(ValueError, 'authenticated pinned index activation read failed'):
                self.start(bundle, journal, pointer)
            self.assertFalse(journal.intents or journal.records or journal.head)
            self.assertEqual(pointer.writes, 0)
        self.api.create_commit.assert_not_called()

    def test_parent_manifest_drift_during_plan_or_after_claim_prevents_dispatch(self):
        bundle = self.bundle()
        for boundary in ('plan', 'claim'):
            journal, pointer = MemoryStore(), PointerMemory(self.pointer)
            self.parent_store.raw_manifest = self.pointer
            put_head, real_plan = journal.put_head, subject.space.plan

            def plan(*args, **kwargs):
                value = real_plan(*args, **kwargs)
                if boundary == 'plan':
                    self.parent_store.raw_manifest = None
                return value

            def write_head(raw, etag):
                put_head(raw, etag)
                if boundary == 'claim' and tx.load(journal).record['state'] == 'space-claimed':
                    self.parent_store.raw_manifest = b'drifted immutable bytes'

            with self.subTest(boundary=boundary), patch.object(subject.space, 'plan', side_effect=plan), \
                    patch.object(journal, 'put_head', side_effect=write_head), \
                    patch.object(subject.stage.consumer, 'observe', return_value=self.observed), \
                    self.assertRaisesRegex(ValueError, 'parent immutable manifest is missing or differs'):
                self.start(bundle, journal, pointer, metadata_root=self.root / boundary)
            if boundary == 'plan':
                self.assertFalse(journal.intents or journal.records or journal.head)
            else:
                self.assertEqual(tx.load(journal).record['state'], 'space-claimed')
            self.assertEqual(pointer.writes, 0)
            self.assertEqual((self.store.manifest_creates, self.parent_store.manifest_creates), (0, 0))
        self.api.create_commit.assert_not_called()

    def test_parent_drift_at_final_dispatch_prevents_commit(self):
        bundle, journal, pointer = self.bundle(), MemoryStore(), PointerMemory(self.pointer)
        before = tx.check_write_claim

        def check(*args, **kwargs):
            before(*args, **kwargs)
            self.parent_store.raw_manifest = None

        with patch.object(tx, 'check_write_claim', side_effect=check), \
                patch.object(subject.stage.consumer, 'observe', return_value=self.observed), \
                self.assertRaisesRegex(ValueError, 'parent immutable manifest is missing or differs'):
            self.start(bundle, journal, pointer)
        self.assertEqual(tx.load(journal).record['state'], 'space-claimed')
        self.api.create_commit.assert_not_called()
        self.assertEqual(pointer.writes, 0)

    def test_corrupt_staged_metadata_cannot_create_a_durable_intent(self):
        bundle = self.bundle(); journal = MemoryStore(); pointer = PointerMemory(self.pointer)
        def corrupt(_key, _entry, target):
            target.parent.mkdir(parents=True, exist_ok=True); target.write_bytes(b'corrupt')
        with patch.object(subject.stage.consumer, 'observe', return_value=self.observed):
            with self.assertRaisesRegex(ValueError, 'metadata readback differs'):
                self.start(bundle, journal, pointer, download=corrupt)
        self.assertIsNone(journal.head); self.api.create_commit.assert_not_called()

    def test_bundle_rejects_foreign_or_altered_files_before_network_writes(self):
        bundle = self.bundle()
        item = bundle / 'new-source.txt'
        original = item.read_bytes()
        item.write_bytes(b'corrupt')
        with self.assertRaisesRegex(ValueError, 'source does not match'):
            subject._bundle(bundle)
        item.write_bytes(original)
        (bundle / 'unexpected').write_text('foreign')
        with self.assertRaisesRegex(ValueError, 'too many entries|exact approved files'):
            subject._bundle(bundle)
        (bundle / 'unexpected').unlink()
        (bundle / 'foreign-dir').mkdir()
        with self.assertRaisesRegex(ValueError, 'too many entries|unexpected directory'):
            subject._bundle(bundle)
        self.api.create_commit.assert_not_called()

    def test_activation_workflow_requires_reviewed_stage_and_writer_coordination(self):
        import yaml
        flow = yaml.load((Path(__file__).resolve().parents[1] / '.github/workflows/ccrd-activate-staged.yml').read_text(),
                         Loader=yaml.BaseLoader)
        self.assertEqual(set(flow['on']), {'workflow_dispatch'})
        self.assertEqual(flow['permissions'], {'contents': 'read', 'actions': 'read'})
        self.assertEqual(flow['concurrency']['group'], 'publish-ccrd-index')
        inputs = flow['on']['workflow_dispatch']['inputs']
        self.assertEqual(inputs['known_writers_coordinated']['default'], 'false')
        commands = '\n'.join(step.get('run', '') for step in flow['jobs']['activate']['steps'])
        self.assertIn("run.get('head_sha') != os.environ['GITHUB_SHA']", commands)
        self.assertIn('scripts/ccrd_release_driver.py', commands)
        self.assertNotIn('git push', commands)

    def test_refuses_symlinked_or_oversized_bundle_input(self):
        bundle = self.bundle(); path = bundle / 'new-source.txt'
        path.unlink(); path.symlink_to(self.root / 'outside')
        with self.assertRaisesRegex(ValueError, 'symlink'):
            subject._path(bundle, 'new-source.txt', 1024)


if __name__ == '__main__':
    unittest.main()
