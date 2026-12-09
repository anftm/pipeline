"""The real standalone Pages gate cannot be bypassed by another Web entry point."""
from contextlib import ExitStack
from functools import partial
from hashlib import sha256
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

from scripts import reader_pages_release as pages
from scripts import reader_web_batch_cli as batch, reader_web_batch_publish as publisher
from scripts import reader_web_hold_cleanup as cleanup, reader_web_hold_finish as hold_finish
from scripts import reader_web_index_guard as index, reader_web_managed_review as managed
from scripts import reader_web_profile_readback as profile
from scripts.publish_reader_v3 import encode
from tests import test_reader_web_index_guard as index_fixtures

BLOCKED = 'authenticated Pages selected-artifact ID unavailable'
WRONG_LANE = 'requires a non-standalone publication'
GENERATION = 'e' * 64
CENTRAL_DISPATCH = {
    'GITHUB_REPOSITORY': 'anftm/pipeline', 'GITHUB_EVENT_NAME': 'workflow_dispatch',
    'GITHUB_REF': 'refs/heads/main', 'GITHUB_RUN_ID': '74', 'GITHUB_RUN_ATTEMPT': '1',
    'GITHUB_WORKFLOW_REF': 'anftm/pipeline/.github/workflows/reader-v3-publish.yml@refs/heads/main',
    'READER_PAGES_EXACT_ENABLED': 'true', 'APPLY': 'true',
}
MARKERS = {'pages_operator_run': 73, 'pages_prepare_job': 75,
           'pages_claim_sha256': '1' * 64, 'pages_maintenance_sha256': '2' * 64}


def cli(main, *args):
    with patch.object(sys, 'argv', [main.__module__, *map(str, args)]):
        main()


class StandaloneWriteTests(TestCase):
    def test_publisher_rejects_standalone_phases_and_authorization_callbacks_before_parse(self):
        allow = Mock(return_value=True)
        authorize = Mock(return_value=allow)
        standalone = {'managed': True, 'external_writers_stopped': True}
        controller = {'controller_guard': allow, 'immutable_payload_guard': allow, 'external_writers_stopped': False}
        with (patch.dict(os.environ, CENTRAL_DISPATCH, clear=True),
              patch.object(managed, 'parse') as managed_parse,
              patch.object(publisher.review_module, 'parse') as ordinary_parse,
              patch.object(publisher.v3, 'CentralHubStore') as hub,
              patch.object(publisher, 'TemporaryFile') as scratch):
            cases = [(phase, standalone) for phase in ('apply', 'resume-index', 'resume-legacy', 'observe-v3')]
            cases += [('apply', params | {'authorize_pages': authorize}) for params in (
                standalone, standalone | controller, standalone | {'managed': False})]
            for phase, params in cases:
                with self.subTest(phase=phase, params=tuple(params)), self.assertRaisesRegex(RuntimeError, BLOCKED):
                    publisher.run(b'', '1' * 64, '2' * 64, {}, phase=phase, **params)
        for mock in (allow, authorize, managed_parse, ordinary_parse, hub, scratch):
            mock.assert_not_called()

    def test_managed_apply_cli_rejects_enabled_dispatch_before_io(self):
        options = {'bundle_sha256': '1' * 64, 'review_sha256': '2' * 64, 'authority_sha256': '3' * 64,
                   'phase': 'apply', 'external_writers_stopped': True}
        with TemporaryDirectory() as d:
            output, claim = Path(d) / 'publication.json', Path(d) / 'claim.json'
            unexpected = AssertionError('managed apply reached I/O')
            with (patch.dict(os.environ, CENTRAL_DISPATCH, clear=True),
                  patch.object(Path, 'stat', side_effect=unexpected),
                  patch.object(Path, 'open', side_effect=unexpected),
                  patch.object(batch, 'ConditionalCheckpointStore', side_effect=unexpected),
                  self.assertRaisesRegex(RuntimeError, BLOCKED)):
                cli(batch.main, 'apply', '--managed', '--resource-json', encode(options).decode(),
                    '--pages-claim', claim, '--output', output)
            self.assertFalse(output.exists() or claim.exists())


class LegacyTerminalTests(TestCase):
    def test_any_publication_marker_blocks_all_legacy_and_daily_terminal_paths(self):
        # Presence, not value validity, identifies the lane.
        variants = [(key, {key: value}) for key, example in MARKERS.items() for value in (example, None)]
        variants.append(('full', MARKERS))
        resource = {'hold_approval_sha256': '3' * 64, 'search_generation': 'b' * 64,
                    'parent_run_id': 41, 'extension': 'mht'}
        base = {'applied': True, 'confirmed': True, 'generation': GENERATION, 'changed_rows': 0,
                'hold_approval_sha256': resource['hold_approval_sha256'],
                'profile': {'extension': 'mht', 'converted': 0, 'rows': []}}
        review = {'target_pointer': {'generation': GENERATION}, 'rows': []}
        consumers = {'generation': GENERATION, 'complete': True, 'consumers': {
            surface: {'generation': GENERATION, 'projection_verified': True} for surface in ('pages', 'hf')}}
        readback = {'generation': GENERATION, 'both_projections_verified': True, 'old_and_new_verified': 0,
                    'deleted_objects': 0}
        options = encode({'bundle_sha256': '1' * 64, 'review_sha256': '2' * 64}).decode()
        io = Mock()
        guard = Mock(return_value=True)
        unexpected = AssertionError('marked publication reached terminal I/O')
        with TemporaryDirectory() as d, ExitStack() as stack:
            root = Path(d)
            saved, verified, output = (root / name for name in (
                'publication.json', 'format-automation-verification.json', 'new-output.json'))
            consumer_raw = encode(consumers)
            verified.write_bytes(consumer_raw)
            stack.enter_context(patch.dict(os.environ, CENTRAL_DISPATCH, clear=True))
            for module, name in ((pages, 'session_for_pages'), (publisher.v3, 'CentralHubStore'), (batch.httpx, 'Client'),
                                 (batch, 'ConditionalCheckpointStore'), (hold_finish, 'ConditionalCheckpointStore')):
                stack.enter_context(patch.object(module, name, side_effect=unexpected))
            for label, markers in variants:
                publication = base | markers
                raw = encode(publication)
                saved.write_bytes(raw)
                calls = {
                    'legacy Pages CLI': partial(pages.main, ['--publication', str(saved), '--output', str(output)]),
                    'ordinary batch live': partial(batch.live, review, consumers, publication, io),
                    'ordinary batch CLI': partial(cli, batch.main, 'live', '--resource-json', options, '--publication',
                                                  saved, '--consumers', verified, '--output', output),
                    'Daily finish': partial(hold_finish.finish, resource, root),
                    'profile hint': partial(profile.record_hint, publication, [], guard=guard, hub=io, claims=io),
                    'profile readback CLI': partial(cli, profile.main, '--publication', saved, '--consumers',
                                                    verified, '--output', output),
                    'profile retention': partial(profile.retention_evidence, readback, publication_raw=raw,
                                                 consumer_raw=consumer_raw),
                    'Daily cleanup': partial(cleanup.cleanup, review, {}, publication, readback, io, io, io, guard=guard),
                }
                for name, call in calls.items():
                    with self.subTest(marker=label, value=markers.get(label), entry=name), self.assertRaisesRegex(ValueError, WRONG_LANE):
                        call()
            self.assertEqual(set(root.iterdir()), {saved, verified})
        self.assertEqual(io.mock_calls, [])
        guard.assert_not_called()

    def test_daily_cleanup_rejects_standalone_release_pin_even_without_publication_markers(self):
        store = Mock()
        guard = Mock(return_value=True)
        message = 'Daily hold cleanup cannot use standalone Pages readback'
        for pin in (None, '', False, {}, '1' * 64):
            with self.subTest(saved_pin=pin), self.assertRaisesRegex(ValueError, message):
                cleanup.cleanup({}, {}, {}, {'pages_release_sha256': pin}, store, store, store, guard=guard)
            if pin is not None:
                with self.subTest(argument=pin), self.assertRaisesRegex(ValueError, message):
                    cleanup.cleanup({}, {}, {}, {}, store, store, store, guard=guard, pages_release_sha256=pin)
        self.assertEqual(store.mock_calls, [])
        guard.assert_not_called()


class ArchivedPermitTests(TestCase):
    PINS = {'hold_admission': 'a' * 64, 'public_readback': 'b' * 64}

    def setUp(self):
        self.fixture = index_fixtures.ExactWebIndexTest()
        self.fixture.setUp()
        self.target = index_fixtures.encode(self.fixture.target)

    def archived_seal(self, pins):
        return index_fixtures.encode({
            'version': 1, 'kind': 'reader-web-exact-index-permit', 'state': 'spent',
            'bucket': index_fixtures.BUCKET, 'path': index_fixtures.ROOT, 'parent_sha256': self.fixture.parent_sha,
            'target_sha256': sha256(self.target).hexdigest(), 'prerequisites': pins,
        })

    def test_archived_standalone_seal_cannot_be_claimed_or_used_for_new_index_apply(self):
        f = self.fixture
        journal = index.S3Journal(f.client)
        before = f.client.objects.copy()
        for key in ('pages_release', 'managed_live_evidence', *MARKERS):
            pins = self.PINS | {key: '3' * 64}
            with self.subTest(key=key):
                with self.assertRaisesRegex(RuntimeError, BLOCKED):
                    journal.claim(f.parent_sha, self.archived_seal(pins), guard=f.guard)
                for managed_write in (False, True):
                    with self.subTest(managed=managed_write), self.assertRaisesRegex(RuntimeError, BLOCKED):
                        f.apply(prerequisites=pins, managed=managed_write)
                self.assertEqual(f.events, [])
                self.assertEqual(f.client.objects, before)

    def test_matching_archived_permit_allows_only_guarded_exact_target_observation(self):
        f = self.fixture
        root = index_fixtures.ROOT
        pins = self.PINS | {'pages_release': '3' * 64}
        target = (self.target, '"target"')
        f.client.objects[root] = target
        with self.assertRaisesRegex(RuntimeError, 'no matching spent'):
            f.apply(prerequisites=pins, resume=True)
        f.client.objects[f.claim_key] = (self.archived_seal(pins), '"spent"')
        for incomplete in (self.PINS, pins | {'pages_release': '4' * 64}, {'pages_release': pins['pages_release']}):
            with self.assertRaisesRegex(RuntimeError, 'no matching spent'):
                f.apply(prerequisites=incomplete, resume=True)
        f.client.objects[root] = (f.parent_raw, '"parent"')
        with self.assertRaisesRegex(RuntimeError, 'already spent'):
            f.apply(prerequisites=self.PINS)
        with self.assertRaisesRegex(RuntimeError, 'target bytes not observed'):
            f.apply(prerequisites=pins, resume=True)
        f.client.objects[root] = target
        for phase in ('permit-read', 'resume-readback'):
            f.denied_phase = phase
            with self.assertRaisesRegex(RuntimeError, 'window not verified: ' + phase):
                f.apply(prerequisites=pins, resume=True)
        f.denied_phase = None
        reads = len(f.events)
        self.assertEqual(f.apply(prerequisites=pins, resume=True), 'observed')
        self.assertEqual(f.events[reads:], [('guard', 'permit-read'), ('get', f.claim_key),
                                            ('guard', 'resume-readback'), ('get', root)])
        self.assertEqual(f.puts(), [])
