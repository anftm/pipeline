import hashlib
from http.client import HTTPSConnection
import io
import json
import os
import unittest
from unittest.mock import patch

from scripts import reader_web_history_hub as hub


WIRE = b'\x1f\x8bimmutable wire'
CONTROL = b'control wire'
ENTRY = [('X-Error-Code', 'EntryNotFound')]
SIGNED = 'https://' + hub.CDN + '/object?signature=private-fixture'
ROW = dict(type='file', path=hub.CONTROL, size=len(CONTROL), xetHash=hub.CONTROL_XET)


def response(status, raw=b'', headers=()):
    head = ''.join(f'{k}: {v}\r\n' for k, v in headers)
    return f'HTTP/1.1 {status} test\r\n{head}\r\n'.encode() + raw


def metadata(rows):
    return response(200, json.dumps(rows).encode(), [('Content-Type', 'application/json; charset=utf-8')])


MISSING = response(404, headers=ENTRY)
REDIRECT = response(302, headers=[('Location', SIGNED)])


class Socket:
    """Replace TLS establishment only. Real HTTPConnection requests & HTTPResponse framing."""
    def __init__(self, incoming):
        self.incoming = incoming
        self.sent = bytearray()

    def sendall(self, data):
        self.sent.extend(data)

    def makefile(self, mode):
        return io.BytesIO(self.incoming)

    def close(self):
        pass


class HubTransport(unittest.TestCase):
    def setUp(self):
        self.queue = []
        self.exchanges = []
        self.start_patch(patch.dict(os.environ, {'HF_TOKEN': 'fixture-only'}, clear=True))
        self.start_patch(patch.multiple(hub, TARGET_SHA=hashlib.sha256(WIRE).hexdigest(), TARGET_SIZE=len(WIRE),
                                       CONTROL_SHA=hashlib.sha256(CONTROL).hexdigest(), CONTROL_SIZE=len(CONTROL)))

        def connect(conn):
            self.exchanges.append((conn.host, sock := Socket(self.queue.pop(0))))
            self.assertGreater(conn.timeout, 0)
            self.assertLessEqual(conn.timeout, 15)
            if isinstance(sock.incoming, Exception):
                raise sock.incoming
            conn.sock = sock
        self.start_patch(patch.object(HTTPSConnection, 'connect', connect))
        self.reader = hub.HubSnapshot()

    def start_patch(self, p):
        p.start()
        self.addCleanup(p.stop)

    def read(self):
        return self.reader.read_bytes(hub.BUCKET, hub.TARGET)

    def denied(self, *responses):
        self.queue[:] = responses
        start = len(self.exchanges)
        with self.assertRaises(hub.HubReadError) as ctx:
            self.read()
        self.assertNotIn('private-fixture', str(ctx.exception))
        self.assertNotIn('fixture-only', str(ctx.exception))
        self.assertEqual(len(self.exchanges) - start, len(responses), 'unexpected request or retry')

    def test_present_direct_and_via_cdn_return_wire(self):
        for before in ([], [REDIRECT]):
            self.queue[:] = before + [response(200, WIRE)]
            self.assertEqual(self.read(), WIRE)
            self.assertFalse(self.queue)
        self.assertEqual(len(self.exchanges), 3)
        self.assertNotIn(b'fixture-only', self.exchanges[-1][1].sent)

    def test_each_missing_decision_requires_both_controls(self):
        for _ in range(2):
            self.exchanges.clear()
            self.queue[:] = [MISSING, REDIRECT, response(200, CONTROL), metadata([ROW])]
            with self.assertRaises(FileNotFoundError):
                self.read()
            expected = [(hub.HUB, 'GET ' + hub.RESOLVE + hub.TARGET),
                        (hub.HUB, 'GET ' + hub.RESOLVE + hub.CONTROL),
                        (hub.CDN, 'GET /object?signature=private-fixture'),
                        (hub.HUB, 'POST ' + hub.PATHS_INFO)]
            self.assertEqual(len(self.exchanges), len(expected))
            for (host, sock), (site, line) in zip(self.exchanges, expected):
                request = bytes(sock.sent)
                self.assertEqual(host, site)
                self.assertTrue(request.startswith((line + ' HTTP/1.1\r\n').encode()))
                self.assertEqual(b'Authorization: Bearer fixture-only\r\n' in request, host == hub.HUB)
                self.assertEqual(b'Authorization:' in request, host == hub.HUB)
                self.assertNotIn(b'Cookie:', request)
            self.assertEqual(json.loads(request.split(b'\r\n\r\n')[1]), {'paths': [hub.TARGET, hub.CONTROL]})
        self.denied(MISSING, MISSING)  # a prior success cannot authorize a later miss

    def test_generic_wrong_origin_and_ambiguous_errors_never_missing(self):
        for status in (401, 403, 404, 429, 500):
            self.denied(response(status))
        self.denied(response(404, headers=[('X-Error-Code', 'RepoNotFound')]))
        self.denied(REDIRECT, MISSING)
        self.denied(MISSING, response(200, b'wrong'))
        self.denied(MISSING, REDIRECT, REDIRECT)
        self.denied(MISSING, response(200, CONTROL), response(404, headers=ENTRY))
        for exc in (FileNotFoundError(), TimeoutError(SIGNED)):
            self.denied(exc)

    def test_reject_redirect_substitution_and_excess_hops(self):
        for location in ('/relative', '//evil.test/x', 'http://' + hub.CDN + '/x', 'https://evil.test/x',
                         'https://huggingface.co/x', SIGNED.replace(hub.CDN, 'user@' + hub.CDN),
                         SIGNED.replace(hub.CDN, hub.CDN + ':444'), SIGNED + '#fragment'):
            self.denied(response(302, headers=[('Location', location)]))
        self.denied(response(302, headers=[('Location', SIGNED)] * 2))
        self.denied(REDIRECT, REDIRECT)

    def test_bounded_complete_wire_only(self):
        for r in (response(200, WIRE + b'x'), response(200, WIRE[:-1]), response(200, bytes(len(WIRE))),
                  response(206, WIRE), response(200, WIRE, [('Content-Encoding', 'gzip')]),
                  response(200, WIRE, [('Content-Length', len(WIRE) + 1)]),
                  response(200, WIRE, [('Content-Range', 'bytes 0-1/2')])):
            self.denied(r)

    def test_metadata_requires_unambiguous_full_control_only(self):
        for rows in ([], {}, [ROW, ROW], [ROW, {'path': hub.TARGET}], [dict(ROW, size=True)],
                     [dict(ROW, type='directory')], [dict(ROW, path='other')], [dict(ROW, xetHash='bad')]):
            self.denied(MISSING, response(200, CONTROL), metadata(rows))
        hdr = [('Content-Type', 'application/json')]
        for r in (response(200, b'{' + b' ' * 16384, hdr), response(200, b'?', hdr), REDIRECT,
                  response(200, json.dumps([ROW]).encode(), hdr + [('Link', '<next>; rel="next"')]),
                  response(200, json.dumps([ROW]).replace('"size":', '"size":0,"size":').encode(), hdr)):
            self.denied(MISSING, response(200, CONTROL), r)

    def test_scope_identity_and_time_checked_before_request(self):
        for bucket, path in [('other', hub.TARGET), (hub.BUCKET, hub.CONTROL)]:
            with self.assertRaises(hub.HubReadError):
                self.reader.read_bytes(bucket, path)
        with patch.object(hub, 'monotonic', side_effect=[0, 61]):
            self.denied()
        del os.environ['HF_TOKEN']
        self.denied()
        self.assertEqual(self.exchanges, [])


if __name__ == '__main__':
    unittest.main()
