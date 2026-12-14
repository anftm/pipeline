"""Offline tests for the pre-raw CCRD rebuild check and its refusal paths."""

from __future__ import annotations

import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import parse_qs

import httpx
from huggingface_hub import HfApi
from huggingface_hub.errors import EntryNotFoundError

from scripts import check_ccrd_source_changed as checker


AUTH = '/api/whoami-v2'
HEAD = '/api/spaces/vomebook/Search/revision/main'
SHA = 'a' * 40
SPACE_PATHS = f'/api/spaces/vomebook/Search/paths-info/{SHA}'
BUCKET_PATHS = '/api/buckets/vomebook/ccrd-index/paths-info'


class CheckCCRDSourceChangedTests(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.output = Path(directory) / 'output.txt'
        self.output.write_text('unrelated=value\n')
        self.enterContext(patch.dict(os.environ, {'HF_TOKEN': 'fixture', 'GITHUB_OUTPUT': str(self.output)}, clear=True))
        self.stdout = self.enterContext(redirect_stdout(io.StringIO()))
        self.api = Mock(spec=HfApi)
        self.enterContext(patch.object(checker, 'HfApi', return_value=self.api))
        self.override = self.enterContext(patch.object(checker, 'download_override', return_value={'sha256': 'c' * 64}))
        self.manifest = {
            'format': 1, 'databases': {'CCRD': {}, 'CW': {}},
            'builder': {'sha256': checker.BUILDER_SHA256},
            'source_archive': {'sha256': checker.SOURCE_ARCHIVE_SHA256},
            'corpus_migration': checker.CORPUS_MIGRATION_VERSION,
            'source_overrides': {str(checker.CORPUS_PATH): {'sha256': 'c' * 64}},
        }
        self.raw_pointer = None
        self.api.download_bucket_files.side_effect = self.download_current
        self.calls, self.responses = [], {}
        self.witness = {'type': 'file', 'path': 'data/search_data.json.gz', 'size': 10, 'oid': 'b' * 40}
        client = self.enterContext(httpx.Client(transport=httpx.MockTransport(self.hub), follow_redirects=True))
        self.enterContext(patch.object(checker, 'get_session', return_value=client))

    def pointer_bytes(self):
        return json.dumps(self.manifest).encode() if self.raw_pointer is None else self.raw_pointer

    def download_current(self, bucket, *, files, token, raise_on_missing_files):
        self.assertEqual(bucket, 'vomebook/ccrd-index')
        self.assertEqual(token, 'fixture')
        self.assertTrue(raise_on_missing_files)
        [(entry, local)] = files
        self.assertEqual(entry.path, 'current.json')
        self.assertEqual(entry.xet_hash, 'f' * 64)
        local.write_bytes(self.pointer_bytes())

    def hub(self, request):
        self.assertEqual(request.url.host, 'huggingface.co')
        self.assertEqual(request.headers.get('Authorization'), 'Bearer fixture')
        self.assertEqual(request.headers.get('Cache-Control'), 'no-cache')
        path = request.url.path
        self.calls.append((request.method, path))
        if path in self.responses:
            response = self.responses[path]
            if isinstance(response, Exception):
                raise response
            return response
        if path == AUTH:
            return httpx.Response(200, json={'name': 'fixture'})
        if path == HEAD:
            return httpx.Response(200, json={'id': 'vomebook/Search', 'sha': SHA})
        if path == SPACE_PATHS:
            self.assertEqual(parse_qs(request.content.decode())['paths'],
                             ['data/search_data.json.gz', 'data/raw-release.json'])
            return httpx.Response(200, json=[self.witness])
        self.assertEqual(path, BUCKET_PATHS)
        self.assertEqual(json.loads(request.content), {'paths': ['current.json']})
        return httpx.Response(200, json=[{'type': 'file', 'path': 'current.json',
                                          'size': len(self.pointer_bytes()), 'xetHash': 'f' * 64}])

    def assert_result(self, changed):
        self.output.write_text('unrelated=value\n')
        self.assertEqual(checker.main(), 0)
        self.assertEqual(self.output.read_text(), f'unrelated=value\nchanged={str(changed).lower()}\n')

    def assert_refusal(self, error, message):
        with self.assertRaisesRegex(error, message):
            checker.main()
        self.assertEqual(self.output.read_text(), 'unrelated=value\n')
        self.assertNotIn('CCRD source changed', self.stdout.getvalue())

    def assert_no_legacy_reads(self):
        self.assertNotIn(('POST', BUCKET_PATHS), self.calls)
        self.api.download_bucket_files.assert_not_called()
        self.override.assert_not_called()

    def test_pre_raw_builder_archive_layout_or_source_change(self):
        self.assert_result(False)
        self.override.assert_called_once()
        self.assertEqual(self.calls, [('GET', AUTH), ('GET', HEAD), ('POST', SPACE_PATHS),
                                      ('POST', BUCKET_PATHS), ('GET', AUTH), ('GET', HEAD)])
        for key, previous in [('builder', {'sha256': 'old-builder'}), ('source_archive', {'sha256': 'old-archive'}),
                              ('corpus_migration', 'old-layout'), ('source_overrides', {})]:
            with self.subTest(key=key), patch.dict(self.manifest, {key: previous}):
                self.assert_result(True)

    def test_pre_raw_upstream_change_triggers_rebuild_but_unavailable_upstream_does_not(self):
        self.override.return_value = {'sha256': 'd' * 64}
        self.assert_result(True)
        self.output.write_text('unrelated=value\n')
        self.stdout.truncate(0)
        self.stdout.seek(0)
        self.override.side_effect = TimeoutError('fixture upstream unavailable')
        self.assert_refusal(TimeoutError, 'upstream unavailable')

    def test_confirmed_missing_manifest_triggers_legacy_rebuild(self):
        self.responses[BUCKET_PATHS] = httpx.Response(200, json=[])
        self.assert_result(True)
        self.api.download_bucket_files.assert_not_called()
        self.override.assert_not_called()

    def test_additive_or_four_source_manifest_is_not_marked_for_legacy_rebuild(self):
        for manifest in [{'format': 2, 'databases': self.manifest['databases']},
                         {'format': 1, 'databases': {**self.manifest['databases'], 'RMRB': {}}}]:
            with self.subTest(manifest=manifest), patch.dict(self.manifest, manifest):
                self.assert_refusal(ValueError, 'cannot replace')
        self.override.assert_not_called()

    def test_marker_refuses_before_reading_pointer_or_upstream(self):
        for kind in ('file', 'directory', 'unknown'):
            with self.subTest(kind=kind):
                self.responses[SPACE_PATHS] = httpx.Response(200, json=[self.witness, {
                    'type': kind, 'path': 'data/raw-release.json', 'size': 0,
                }])
                self.assert_refusal(RuntimeError, 'raw activation path exists')
        self.assert_no_legacy_reads()

    def test_http_errors_redirect_partial_and_timeout_are_never_absence(self):
        for status, headers in [(401, {}), (403, {}), (404, {}), (500, {}), (206, {}),
                                (307, {'Location': f'{SPACE_PATHS}?redirected=1'}),
                                (200, {'Link': f'<{SPACE_PATHS}?page=2>; rel="next"'}),
                                (200, {'Content-Range': '0-99/101'})]:
            with self.subTest(status=status, headers=headers):
                self.calls.clear()
                self.responses[SPACE_PATHS] = httpx.Response(status, headers=headers, json=[self.witness])
                self.assert_refusal(RuntimeError, 'cannot verify CCRD raw activation path')
                self.assertEqual(self.calls, [('GET', AUTH), ('GET', HEAD), ('POST', SPACE_PATHS)])
        for response in (httpx.ReadTimeout('fixture timeout'), httpx.Response(200, content=b'{invalid JSON')):
            with self.subTest(response=response):
                self.responses[SPACE_PATHS] = response
                self.assert_refusal(RuntimeError, 'cannot verify CCRD raw activation path')
        self.assert_no_legacy_reads()

    def test_path_lookup_requires_positive_readback_of_the_exact_tree(self):
        for entries in (None, [], [self.witness, self.witness], [{'path': 'other'}],
                        [{**self.witness, 'oid': None}], [{**self.witness, 'type': 'directory'}]):
            with self.subTest(entries=entries):
                self.responses[SPACE_PATHS] = httpx.Response(200, json=entries)
                self.assert_refusal(RuntimeError, 'cannot verify CCRD raw activation path')
        self.assert_no_legacy_reads()

    def test_auth_and_space_revision_must_be_unambiguous(self):
        with patch.dict(os.environ, {'HF_TOKEN': ''}):
            self.assert_refusal(RuntimeError, 'HF_TOKEN is required')
        self.assertEqual(self.calls, [])
        for response in (httpx.Response(401), httpx.Response(200, json={'name': None})):
            self.calls.clear()
            self.responses[AUTH] = response
            self.assert_refusal(RuntimeError, 'cannot verify authenticated CCRD Space main')
            self.assertEqual(self.calls, [('GET', AUTH)])
        self.responses.pop(AUTH)
        for info in ({'id': 'other/Search', 'sha': SHA}, {'id': 'vomebook/Search', 'sha': 'main'}, None):
            with self.subTest(info=info):
                self.responses[HEAD] = httpx.Response(200, json=info)
                self.assert_refusal(RuntimeError, 'cannot verify authenticated CCRD Space main')
        self.assertNotIn(('POST', SPACE_PATHS), self.calls)
        self.assert_no_legacy_reads()

    def test_space_head_movement_or_lost_auth_withholds_rebuild_signal(self):
        for path, response, message in [
            (HEAD, httpx.Response(200, json={'id': 'vomebook/Search', 'sha': 'd' * 40}), 'Space main changed'),
            (AUTH, httpx.Response(403), 'cannot verify authenticated CCRD Space main'),
        ]:
            def changed_after_probe(_target):
                self.responses[path] = response
                return {'sha256': 'e' * 64}
            with self.subTest(path=path):
                self.override.side_effect = changed_after_probe
                self.assert_refusal(RuntimeError, message)
                self.responses.clear()
        self.assertEqual(self.api.download_bucket_files.call_count, 2)

    def test_unreadable_bucket_pointer_does_not_trigger_rebuild(self):
        for response in (httpx.Response(403), httpx.Response(404), httpx.Response(200, json={}),
                         httpx.Response(200, json=[{'path': 'other'}])):
            self.responses[BUCKET_PATHS] = response
            self.assert_refusal(RuntimeError, 'cannot verify CCRD current manifest')
        self.responses.clear()
        self.api.download_bucket_files.assert_not_called()
        for error in (FileNotFoundError('fixture download missing'), EntryNotFoundError('fixture disappeared')):
            self.api.download_bucket_files.side_effect = error
            self.assert_refusal(RuntimeError, 'cannot verify CCRD current manifest')
        self.api.download_bucket_files.side_effect = None  # no file despite successful return
        self.assert_refusal(RuntimeError, 'manifest is unreadable')
        self.api.download_bucket_files.side_effect = self.download_current
        for raw in (b'not JSON', b'\xff', b'{"format":2,"format":1}', b'{"format":NaN}'):
            with self.subTest(raw=raw):
                self.raw_pointer = raw
                self.assert_refusal(RuntimeError, 'manifest is unreadable')
        self.raw_pointer = b'null'
        self.assert_refusal(ValueError, 'manifest is not an object')
        self.override.assert_not_called()


if __name__ == '__main__':
    unittest.main()
