"""Scheduled CCRD candidate work never treats staging as publication."""
import hashlib
import json
import shutil
import unittest
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.parse import parse_qs

import httpx
import yaml

from scripts import ccrd_auto_stage as subject
from tests.test_ccrd_candidate_assembly import CandidateAssemblyTests
from tests.test_ccrd_metadata_patch import OLD, NEW


class FakeHub:
    """Only these exact authenticated Space reads are available to the guard."""

    def __init__(self, test, revision='c' * 40):
        self.test, self.revision = test, revision
        self.calls, self.raw, self.paths_status = [], False, 200
        self.auth_status, self.after_paths = 200, None
        client = test.enterContext(httpx.Client(transport=httpx.MockTransport(self.request), follow_redirects=True))
        test.enterContext(patch('huggingface_hub.utils.get_session', return_value=client))

    def cutover(self):
        self.revision, self.raw = 'b' * 40, True

    def request(self, request):
        path = request.url.path
        self.calls.append((request.method, path))
        self.test.assertEqual(request.url.host, 'huggingface.co')
        self.test.assertEqual(request.headers.get('Authorization'), 'Bearer fixture')
        self.test.assertEqual(request.headers.get('Cache-Control'), 'no-cache')
        if path == '/api/whoami-v2':
            self.test.assertEqual(request.method, 'GET')
            return httpx.Response(self.auth_status, json={'name': 'fixture'})
        if path == '/api/spaces/vomebook/Search/revision/main':
            self.test.assertEqual(request.method, 'GET')
            return httpx.Response(200, json={'id': 'vomebook/Search', 'sha': self.revision})
        self.test.assertEqual((request.method, path), ('POST', f'/api/spaces/vomebook/Search/paths-info/{self.revision}'))
        self.test.assertEqual(parse_qs(request.content.decode())['paths'],
                              ['data/search_data.json.gz', 'data/raw-release.json'])
        entries = [{'type': 'file', 'path': 'data/search_data.json.gz', 'size': 10, 'oid': 'a' * 40}]
        if self.raw:
            entries.append({'type': 'file', 'path': 'data/raw-release.json', 'size': 0})
        if self.after_paths is not None:
            self.after_paths()
        return httpx.Response(self.paths_status, json=entries)


class AutoStageTests(CandidateAssemblyTests):
    def setUp(self):
        super().setUp()
        self.hub = FakeHub(self)

    def inputs(self):
        new = NEW.encode()
        capture = lambda _token: (new, self.source_observation)
        observe = lambda *_: self.observed
        get = lambda *_: OLD.encode()
        return {'token': 'fixture', 'hf_token': 'fixture', 'read_pointer': lambda: self.pointer,
                'capture': capture, 'observe': observe, 'get': get}

    def unchanged_inputs(self):
        return {**self.inputs(), 'capture': lambda _token: (OLD.encode(), {
            'bytes': len(OLD.encode()), 'sha256': hashlib.sha256(OLD.encode()).hexdigest(), 'source_stable': True})}

    def terminal(self, state='complete'):
        record = {'state': state, 'parent_sha256': '2' * 64, 'candidate_manifest_sha256': '3' * 64}
        record['candidate_manifest_sha256' if state == 'complete' else 'parent_sha256'] = self.pointer_sha
        return SimpleNamespace(record=record, head_raw=b'terminal', etag='"fixture"')

    def test_read_only_unchanged_has_no_mutation_credentials_or_guard(self):
        self.hub.cutover()
        no_journal = Mock(side_effect=AssertionError('no journal creds needed'))
        result = subject.run(self.root / 'work', apply=False, journal_factory=no_journal,
                             **{**self.unchanged_inputs(), 'hf_token': None})
        self.assertEqual(result['status'], 'unchanged'); self.assertEqual(result['remote_writes'], 0)
        self.assertFalse((self.root / 'work').exists()); no_journal.assert_not_called()
        self.assertEqual(self.hub.calls, [])

    def test_stage_unchanged_audits_the_journal_without_building_or_writing(self):
        work = self.root / 'work'
        for state in ('complete', 'rolled-back'):
            journal, terminal, store = Mock(), self.terminal(state), Mock()
            factory = Mock(return_value=journal)
            with self.subTest(state=state), patch.object(subject.tx, 'load', return_value=terminal) as load, \
                    patch.object(subject.tx, 'audit') as audit:
                result = subject.run(work, apply=True, journal_factory=factory, store_factory=store,
                                     **self.unchanged_inputs())
                self.assertEqual(result['status'], 'unchanged'); self.assertEqual(result['remote_writes'], 0)
                audit.assert_called_once_with(journal, terminal)
                self.assertEqual(load.call_count, 2)
                factory.assert_called_once_with(); store.assert_not_called()
                self.assertFalse(work.exists())

    def test_stage_unchanged_requires_pointer_to_match_the_terminal_side(self):
        work = self.root / 'work'
        for state, field in [('complete', 'candidate_manifest_sha256'), ('rolled-back', 'parent_sha256')]:
            terminal = self.terminal(state)
            terminal.record[field] = 'e' * 64
            with self.subTest(state=state), patch.object(subject.tx, 'load', return_value=terminal), \
                    patch.object(subject.tx, 'audit') as audit, self.assertRaisesRegex(ValueError, 'audited terminal journal'):
                subject.run(work, apply=True, journal_factory=Mock, **self.unchanged_inputs())
            audit.assert_called_once()
        self.assertFalse(work.exists())

    def test_stage_unchanged_requires_positive_authenticated_absence(self):
        work = self.root / 'work'; journal = Mock()
        for token, auth, status, raw, message in [
            (None, 200, 200, False, 'HF_TOKEN is required'),
            ('fixture', 401, 200, False, 'cannot verify authenticated'),
            ('fixture', 200, 404, False, 'cannot verify CCRD raw activation path'),
            ('fixture', 200, 200, True, 'raw activation path exists'),
        ]:
            self.hub.auth_status, self.hub.paths_status, self.hub.raw = auth, status, raw
            with self.subTest(auth=auth, status=status, raw=raw), self.assertRaisesRegex(RuntimeError, message):
                subject.run(work, apply=True, journal_factory=journal, **{**self.unchanged_inputs(), 'hf_token': token})
        journal.assert_not_called()
        self.assertFalse(work.exists())

    def test_stage_rejects_a_cutover_during_the_exact_path_lookup(self):
        self.hub.after_paths = self.hub.cutover
        journal = Mock()
        with self.assertRaisesRegex(RuntimeError, 'Space main changed'):
            subject.run(self.root / 'work', apply=True, journal_factory=journal, **self.unchanged_inputs())
        journal.assert_not_called()

    def test_stage_unchanged_refuses_unfinished_or_corrupt_journal(self):
        work = self.root / 'work'; args = self.unchanged_inputs()
        with patch.object(subject.tx, 'load', return_value=SimpleNamespace(record={'state': 'space-claimed'})), \
                patch.object(subject.tx, 'audit') as audit:
            with self.assertRaisesRegex(ValueError, 'unfinished'):
                subject.run(work, apply=True, journal_factory=Mock, **args)
            audit.assert_called_once()
            audit.side_effect = ValueError('damaged history')
            with self.assertRaisesRegex(ValueError, 'damaged history'):
                subject.run(work, apply=True, journal_factory=Mock, **args)
        self.assertFalse(work.exists())

    def test_stage_unchanged_rechecks_pointer_and_audited_head_including_etag(self):
        work = self.root / 'work'; terminal = self.terminal()
        for pointers, second_head, message in [
            ([self.pointer, b'foreign'], terminal, 'parent changed'),
            ([self.pointer, self.pointer], None, 'journal changed'),
            ([self.pointer, self.pointer], SimpleNamespace(**{**vars(terminal), 'head_raw': b'different'}), 'journal changed'),
            ([self.pointer, self.pointer], SimpleNamespace(**{**vars(terminal), 'etag': '"different"'}), 'journal changed'),
        ]:
            with self.subTest(message=message), \
                    patch.object(subject.tx, 'load', side_effect=[terminal, second_head]), patch.object(subject.tx, 'audit'), \
                    self.assertRaisesRegex(ValueError, message):
                subject.run(work, apply=True, journal_factory=Mock,
                            **{**self.unchanged_inputs(), 'read_pointer': Mock(side_effect=pointers)})
        self.assertFalse(work.exists())

    def test_stage_unchanged_does_not_authorize_a_different_live_revision(self):
        def observe(*_):
            self.hub.revision = 'd' * 40  # no raw marker, but a moving Space
            return self.observed
        with patch.object(subject.tx, 'load', return_value=None), \
                self.assertRaisesRegex(RuntimeError, 'differs from the pinned index-only revision'):
            subject.run(self.root / 'work', apply=True, journal_factory=Mock,
                        **{**self.unchanged_inputs(), 'observe': observe})

    def test_changed_source_is_built_then_staged_and_never_published(self):
        work = self.root / 'work'; downloads = []
        def download(key, entry, path):
            downloads.append(key); path.parent.mkdir(parents=True, exist_ok=True); path.write_bytes(b'local fixture')
        def build(_p, _old, _new, **kwargs):
            root = kwargs['output']; root.mkdir()
            shutil.copytree(self.output, root / 'metadata')
            with patch.object(subject.planning.assembly, '_cw_database',
                              return_value=(subject.objects._identity(self.candidate), {'seconds': 0.1})):
                description = self.make()
            plan = subject.planning.make(self.pointer, description)
            (root / 'description.json').write_text(json.dumps(description))
            (root / 'staging-plan.json').write_text(json.dumps(plan))
            return {'generation': plan['generation'], 'remote_writes': 0}
        store, journal = Mock(), Mock()
        store.parent_pointer.return_value = self.pointer
        with patch.object(subject.local, 'build', side_effect=build) as built, \
                patch.object(subject.tx, 'load', return_value=None), \
                patch.object(subject.objects, 'stage', return_value={'objects_verified': 70, 'objects_created': 70}) as stage, \
                patch.object(subject.manifests, 'stage_manifest', return_value={'manifest_written': True}) as manifest:
            result = subject.run(work, apply=True, download=download, store_factory=lambda **_k: store,
                                 journal_factory=lambda: journal, **self.inputs())
        self.assertEqual(result['status'], 'staged'); self.assertFalse(result['pointer_written'])
        self.assertFalse(result['consumer_switched']); self.assertFalse(result['publication_ready'])
        self.assertEqual(len(downloads), len(self.manifest['metadata']) + len(self.manifest['archives']) + 1)
        built.assert_called_once(); stage.assert_called_once(); manifest.assert_called_once()
        self.assertTrue(manifest.call_args.kwargs['apply']); self.assertTrue((work / 'report.json').exists())
        bundle = work / 'bundle'
        self.assertEqual((bundle / 'parent-pointer.json').read_bytes(), self.pointer)
        self.assertEqual(json.loads((bundle / 'stage-result.json').read_bytes())['generation'], result['generation'])
        from scripts import ccrd_auto_activate
        parent, description, plan, new_text = ccrd_auto_activate._bundle(bundle)
        self.assertFalse((bundle / 'data').exists())
        self.assertEqual((parent, new_text), (self.pointer, NEW.encode()))
        self.assertEqual(description['candidate_identity'], plan['identity']['candidate_description_sha256'])
        self.assertTrue((work / 'bundle-ready').is_file())

    def test_stage_bundle_survives_downloaded_artifact_without_metadata_or_local_database(self):
        work = self.root / 'work'; retained = self.root / 'retained'
        def download(key, _entry, path):
            path.parent.mkdir(parents=True, exist_ok=True); path.write_bytes(b'local fixture')
        def build(_p, _old, _new, **kwargs):
            root = kwargs['output']; root.mkdir(); shutil.copytree(self.output, root / 'metadata')
            with patch.object(subject.planning.assembly, '_cw_database',
                              return_value=(subject.objects._identity(self.candidate), {'seconds': 0.1})):
                description = self.make()
            plan = subject.planning.make(self.pointer, description)
            (root / 'description.json').write_text(json.dumps(description))
            (root / 'staging-plan.json').write_text(json.dumps(plan))
            return {'generation': plan['generation'], 'remote_writes': 0}
        store = Mock(); store.parent_pointer.return_value = self.pointer
        with patch.object(subject.local, 'build', side_effect=build), patch.object(subject.tx, 'load', return_value=None), \
                patch.object(subject.objects, 'stage', return_value={'objects_verified': 70, 'objects_created': 70}), \
                patch.object(subject.manifests, 'stage_manifest', return_value={'manifest_written': True}):
            subject.run(work, apply=True, download=download, store_factory=lambda **_k: store,
                        journal_factory=Mock, **self.inputs())
        shutil.copytree(work / 'bundle', retained)
        shutil.rmtree(work)
        from scripts import ccrd_auto_activate
        parent, _description, plan, new_text = ccrd_auto_activate._bundle(retained)
        self.assertEqual(parent, self.pointer); self.assertEqual(new_text, NEW.encode())
        self.assertEqual(len(list(retained.rglob('*'))), 5)
        def download_candidate(key, _entry, target):
            relative = key.removeprefix(f"generations/{plan['generation']}/")
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes((self.output / relative).read_bytes())
        ccrd_auto_activate._materialize_metadata(self.root / 'metadata-recovered', plan, _description,
                                                download=download_candidate)
        self.assertEqual(len(list((self.root / 'metadata-recovered').rglob('*.json'))), 2)

    def test_stage_rechecks_every_object_and_manifest_create(self):
        def download(_key, _entry, path):
            path.parent.mkdir(parents=True, exist_ok=True); path.write_bytes(b'fixture')
        def build(_p, _old, _new, **kwargs):
            root = kwargs['output']; root.mkdir()
            with patch.object(subject.planning.assembly, '_cw_database',
                              return_value=(subject.objects._identity(self.candidate), {'seconds': 0.1})):
                description = self.make()
            plan = subject.planning.make(self.pointer, description)
            (root / 'description.json').write_text(json.dumps(description))
            (root / 'staging-plan.json').write_text(json.dumps(plan))
            return {'generation': plan['generation'], 'remote_writes': 0}

        for drift, error, message in [
            ('source', ValueError, 'source changed during staging'),
            ('pointer', ValueError, 'parent pointer changed during staging'),
            ('journal', ValueError, 'journal changed during staging'),
            ('object-cutover', RuntimeError, 'raw activation path exists'),
            ('manifest-cutover', RuntimeError, 'raw activation path exists'),
            ('package-cutover', RuntimeError, 'raw activation path exists'),
        ]:
            work = self.root / drift; journal, store = Mock(), Mock()
            store.parent_pointer.return_value = self.pointer
            args = self.inputs(); capture = Mock(side_effect=args['capture'])
            with self.subTest(drift=drift), patch.object(subject.tx, 'load', return_value=None) as load:
                self.hub.revision, self.hub.raw = 'c' * 40, False

                def staged(_plan, *, before_create, **_kwargs):
                    before_create(); store.create('first')
                    if drift == 'source':
                        capture.side_effect = None
                        capture.return_value = (NEW.encode(), {**self.source_observation, 'revision': 'f' * 40})
                    elif drift == 'pointer':
                        store.parent_pointer.return_value = b'foreign'
                    elif drift == 'journal':
                        load.return_value = self.terminal()
                    elif drift == 'object-cutover':
                        self.hub.cutover()
                    before_create(); store.create('second')
                    return {'objects_verified': 2, 'objects_created': 2}

                def manifest(_plan, *, before_create, **_kwargs):
                    if drift == 'manifest-cutover':
                        self.hub.cutover()
                    before_create(); store.create_manifest(b'fixture')
                    if drift == 'package-cutover':
                        self.hub.cutover()
                    return {'manifest_written': True}

                with patch.object(subject.local, 'build', side_effect=build), \
                        patch.object(subject.objects, 'stage', side_effect=staged), \
                        patch.object(subject.manifests, 'stage_manifest', side_effect=manifest) as publish_manifest, \
                        self.assertRaisesRegex(error, message):
                    subject.run(work, apply=True, download=download, store_factory=lambda **_k: store,
                                journal_factory=lambda: journal, **{**args, 'capture': capture})
                self.assertEqual([call.args[0] for call in store.create.call_args_list],
                                 ['first', 'second'] if drift.endswith('cutover') and drift != 'object-cutover' else ['first'])
                self.assertEqual(publish_manifest.call_count, int(drift in {'manifest-cutover', 'package-cutover'}))
                self.assertEqual(store.create_manifest.call_count, int(drift == 'package-cutover'))
                self.assertFalse((work / 'bundle-ready').exists())

    def test_changed_source_drift_or_active_transaction_stops_before_stage(self):
        work = self.root / 'work'; args = self.inputs()
        with patch.object(subject.tx, 'load', return_value=SimpleNamespace(record={'state': 'space-intent'})), \
                patch.object(subject.tx, 'audit'), patch.object(subject.local, 'build') as build:
            with self.assertRaisesRegex(ValueError, 'unfinished'):
                subject.run(work, apply=True, journal_factory=lambda: Mock(), **args)
        build.assert_not_called(); self.assertFalse(work.exists())
        broken = {**self.source_observation, 'sha256': '0' * 64}
        with self.assertRaisesRegex(ValueError, 'capture identity'):
            subject.run(work, apply=False, **{**args, 'capture': lambda *_: (NEW.encode(), broken)})
        self.assertFalse(work.exists())

    def test_download_enforces_length_hash_and_never_overwrites(self):
        path = self.root / 'download'; raw = b'good'
        response = BytesIO(raw); response.status = 200
        identity = {'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}
        with patch.object(subject, 'urlopen', return_value=response):
            subject._download('generations/test/file', identity, path)
        self.assertEqual(path.read_bytes(), raw)
        with self.assertRaisesRegex(ValueError, 'already exists'):
            subject._download('generations/test/file', identity, path)
        with self.assertRaises(ValueError):
            subject._download('../outside', identity, self.root / 'other')
        bad = BytesIO(raw + b'!'); bad.status = 200
        with patch.object(subject, 'urlopen', return_value=bad), self.assertRaisesRegex(ValueError, 'exceeds'):
            subject._download('generations/test/file', identity, self.root / 'bad')

    def test_workflow_stages_only_on_change_and_never_activates(self):
        path = Path(__file__).resolve().parents[1] / '.github/workflows/publish-ccrd-index.yml'
        flow = yaml.load(path.read_text(), Loader=yaml.BaseLoader)
        self.assertEqual(flow['concurrency']['group'], 'publish-ccrd-index')
        self.assertIn('schedule', flow['on'])
        jobs = flow['jobs']; commands = '\n'.join(step.get('run', '') for job in jobs.values() for step in job['steps'])
        self.assertIn('scripts/ccrd_auto_stage.py', commands)
        self.assertNotIn('update_ccrd_source_txt.py', commands)
        self.assertNotIn('ccrd_publication_coordinator', commands)
        self.assertNotIn('git push', commands)
        self.assertNotIn('ccrd_rollback', commands)


if __name__ == '__main__':
    unittest.main()
