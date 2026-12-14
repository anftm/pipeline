"""Offline wire-contract tests; no requests to the actual Hub."""
import hashlib
import http.client
import json
import unittest
from contextlib import AbstractContextManager
from unittest.mock import Mock, patch
from urllib.parse import parse_qs

from scripts import ccrd_raw_bootstrap_hub as wire


REV, OTHER = 'a' * 40, 'b' * 40
PIN = b'{"manifest":"exact"}\n'
OID = hashlib.sha1(f'blob {len(PIN)}\0'.encode() + PIN).hexdigest()
ROOT = '/api/spaces/vomebook/Search'
RESOLVE = f'/api/resolve-cache/spaces/vomebook/Search/{REV}/data%2Findex-release.json'


class Response(AbstractContextManager):
    def __init__(self, payload, status=200, **headers):
        self.raw = payload if type(payload) is bytes else json.dumps(payload).encode()
        self.headers = {'Content-Length': str(len(self.raw)), **headers}
        self.status = status

    def __exit__(self, *_):
        return False

    def getheader(self, name, default=None):
        return self.headers.get(name, default)

    def read(self, count):
        return self.raw[:count]


class HubTests(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.calls = []
        self.responses = {}
        self.client.request.side_effect = lambda method, path, **kwargs: self.calls.append((method, path, kwargs))
        self.client.getresponse.side_effect = self.respond
        self.connect = patch.object(http.client, 'HTTPSConnection', return_value=self.client).start()
        self.addCleanup(patch.stopall)
        self.git = Mock()
        self.hub = wire.HubRead(token='local-test-token', expected_actor='authorized', git=self.git)
        self.witness = dict(type='file', path=wire._INDEX, size=len(PIN), oid=OID)
        self.responses.update({
            '/api/whoami-v2': Response({'name': 'authorized'}),
            f'{ROOT}/revision/{REV}?expand=sha': Response({'id': wire.SPACE, 'sha': REV}),
            f'{ROOT}/revision/main?expand=sha': Response({'id': wire.SPACE, 'sha': REV}),
            f'{ROOT}/runtime': Response({'stage': 'RUNNING', 'sha': REV, 'devMode': False}),
            f'{ROOT}/paths-info/{REV}': Response([self.witness]),
            f'{ROOT}/secrets': Response({}),
            f'{ROOT}/variables': Response({}),
            RESOLVE: Response(PIN, **{'X-Repo-Commit': REV}),
        })

    def respond(self):
        return self.responses[self.calls[-1][1]]

    def test_exact_paths_and_blob_identity_no_redirect(self):
        self.assertEqual(self.hub.head(), REV)
        self.assertEqual(self.hub.runtime(), ('RUNNING', REV))
        self.assertTrue(self.hub.raw_absent(REV))
        self.assertTrue(self.hub.ocr_disabled(REV))
        self.assertEqual(self.hub.read_exact(REV, wire._INDEX, len(PIN)), PIN)
        self.assertEqual(self.hub.tree_identity(REV), self.git.tree_identity.return_value)
        self.assertEqual(self.hub.changed_paths(REV), self.git.changed_paths.return_value)
        self.git.tree_identity.assert_called_once_with(REV)
        self.git.changed_paths.assert_called_once_with(REV)
        self.assertTrue(all(c.args == ('huggingface.co',) and c.kwargs == {'timeout': 20} for c in self.connect.call_args_list))
        self.assertEqual(self.calls[0][1], '/api/whoami-v2')
        posts = [(p, parse_qs(kw['body'].decode('ascii'))) for m, p, kw in self.calls if m == 'POST']
        self.assertEqual(posts, [(f'{ROOT}/paths-info/{REV}', {'paths': sorted(wire._PINS), 'expand': ['false']})] * 3)
        self.assertTrue(all(c[2]['headers']['Authorization'] == 'Bearer local-test-token' for c in self.calls))

    def test_raw_absence_requires_exact_auth_and_same_query_witness(self):
        result = f'{ROOT}/paths-info/{REV}'
        for response in (Response([], 404), Response([]), Response([self.witness] * 2),
                         Response([{**self.witness, 'size': 0}]), Response([{**self.witness, 'lfs': {}}]),
                         Response([self.witness], Link='next')):
            with self.subTest(response=response):
                self.responses[result] = response
                with self.assertRaises(ValueError):
                    self.hub.raw_absent(REV)
        self.responses[result] = Response([self.witness, {**self.witness, 'path': wire.RAW_ACTIVATION}])
        self.assertFalse(self.hub.raw_absent(REV))
        self.responses['/api/whoami-v2'] = Response({'name': 'someone-else'})
        before = len(self.calls)
        with self.assertRaisesRegex(ValueError, 'wrong authenticated identity'):
            self.hub.head()
        self.assertEqual(self.calls[before:][0][1], '/api/whoami-v2')
        self.assertEqual(len(self.calls), before + 1)

    def test_foreign_revision_or_ocr_configuration_refused(self):
        self.responses[f'{ROOT}/revision/{REV}?expand=sha'] = Response({'id': wire.SPACE, 'sha': OTHER})
        with self.assertRaisesRegex(ValueError, 'exact CCRD revision'):
            self.hub.tree_identity(REV)
        self.git.tree_identity.assert_not_called()
        self.responses[f'{ROOT}/revision/{REV}?expand=sha'] = Response({'id': wire.SPACE, 'sha': REV})
        self.responses[f'{ROOT}/secrets'] = Response({'CCRD_OCR_RELEASE_SHA256': {}})
        self.assertFalse(self.hub.ocr_disabled(REV))
        self.responses[f'{ROOT}/secrets'] = Response({}, 403)
        with self.assertRaisesRegex(ValueError, 'not confirmed'):
            self.hub.ocr_disabled(REV)
        self.responses[f'{ROOT}/paths-info/{REV}'] = Response([self.witness, {**self.witness, 'path': wire._OCR}])
        self.assertFalse(self.hub.ocr_disabled(REV))

    def test_refuse_partial_encoded_mismatched_or_redirected_pin(self):
        for fake in (Response(PIN), Response(PIN, 206), Response(PIN, 302, Location='https://example.invalid/secret'),
                     Response(PIN, **{'X-Repo-Commit': OTHER}),
                     Response(PIN, **{'X-Repo-Commit': REV, 'Content-Encoding': 'gzip'}),
                     Response(PIN + b'!', **{'X-Repo-Commit': REV}),
                     Response(b'x' * len(PIN), **{'X-Repo-Commit': REV}),
                     Response(PIN, **{'X-Repo-Commit': REV, 'Content-Length': 'bad'})):
            self.responses[RESOLVE] = fake
            before = len(self.calls)
            with self.assertRaisesRegex(ValueError, 'not confirmed|Git blob identity'):
                self.hub.read_exact(REV, wire._INDEX, len(PIN))
            self.assertEqual(len(self.calls), before + 3)  # exact revision, path lookup, one content read
        for revision, path, limit in (('main', wire._INDEX, 512), (REV, '../other', 512), (REV, wire._INDEX, 1)):
            with self.assertRaises(ValueError):
                self.hub.read_exact(revision, path, limit)

    def test_duplicate_json_and_dev_mode_refused(self):
        self.responses[f'{ROOT}/runtime'] = Response({'stage': 'RUNNING', 'sha': REV, 'devMode': True})
        with self.assertRaisesRegex(ValueError, 'development mode'):
            self.hub.runtime()
        self.responses[f'{ROOT}/runtime'] = Response(b'{"stage":"RUNNING","stage":"BUILDING"}')
        with self.assertRaisesRegex(ValueError, 'invalid CCRD Hub JSON'):
            self.hub.runtime()


if __name__ == '__main__':
    unittest.main()
