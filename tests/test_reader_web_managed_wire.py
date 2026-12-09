"""Offline raw HTTP responses; replace the TLS connect step, never use DNS."""

from http.client import HTTPSConnection
import io
import os
import ssl
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlencode, urlsplit

from scripts import reader_web_managed_wire as wire

PAGES = 'https://vomebook.github.io'
SPACE = 'https://voiceofml-search.hf.space'
RECEIPT = PAGES + '/search/data/pages_release_receipt.json'
DOC = 'documents/web/mht/' + 'a' * 64 + '/document.html'
MANIFEST = DOC.removesuffix('document.html') + 'document-manifest.json'
TERMINAL = 'reader-index/gc/web-managed-live-evidence/v1/' + 'b' * 32 + '.json'
RESOLVE = '/buckets/vomebook/reader-assets-v2/resolve/'
HUB_API = '/api/spaces/VoiceOfML/Search/'
RESOURCE = SPACE + '/api/reader-bucket-resource?path='
SIGNED = ('/mock/object?X-Amz-Signature=fixture%2Bsign%2F&response-content-type=text%2Fhtml'
          '&response-content-disposition=inline%3B+filename%3D%22document.html%22')
CDN_URL = ('https://us.aws.cdn.hf.co' + SIGNED).encode()


def response(body=b'abc', *, status=b'200 OK', fields=b'', framing=None):
    if framing is None:
        framing = b'Content-Length: %d\r\n' % len(body)
    return b'HTTP/1.1 ' + status + b'\r\n' + framing + fields + b'\r\n' + body


def redirect(body=b'', *, location=CDN_URL, fields=b'', framing=None):
    return response(body, status=b'302 Found', fields=b'Location: ' + location + b'\r\n' + fields,
                    framing=framing)


class Peer(io.BytesIO):
    def __init__(self, raw, events):
        super().__init__(raw)
        self.events = events
        self.sent = bytearray()

    def makefile(self, mode):
        assert mode == 'rb'
        return self

    def sendall(self, data):
        self.events.append('send')
        self.sent.extend(data)

    def readline(self, size):
        self.events.append('line')
        return super().readline(size)

    def read1(self, size):
        self.events.append('body')
        return super().read1(size)

    def close(self):
        self.events.append('close')
        return super().close()


class DelayedEOF(Peer):
    """The peer sends all fixture bytes but stays open past the socket timeout."""

    def read1(self, size):
        raw = super().read1(size)
        if not raw:
            self.eof_probe_size = size
            raise TimeoutError('fixture private close timeout')
        return raw


class LeaseLost(ValueError):
    pass


class OfflineWire(unittest.TestCase):
    def setUp(self):
        self.events, self.attempts, self.peers = [], [], []
        env = {key: os.environ[key] for key in ('HOME', 'TMPDIR') if key in os.environ}
        self.enterContext(patch.dict(os.environ, env | {'HTTPS_PROXY': 'http://unused.invalid:1234',
                                                        'SSLKEYLOGFILE': '/'}, clear=True))
        self.no_network = self.enterContext(patch('socket.create_connection',
                                                  side_effect=AssertionError('network forbidden')))
        self.before = Mock(side_effect=lambda: self.events.append('check'))
        self.wire = wire.Wire(self.before)

    def tearDown(self):
        self.no_network.assert_not_called()
        self.assertTrue(all(peer.closed for peer in self.peers))

    def feed(self, *raw, peer_type=Peer):
        fixtures = iter(raw)

        def connect(conn):
            self.attempts.append(conn.host)
            self.events.append('connect')
            self.assertEqual(conn.port, 443)
            self.assertIsNone(conn._tunnel_host)
            self.assertEqual(conn.debuglevel, 0)
            self.assertGreater(conn.timeout, 0)
            self.assertTrue(conn._context.check_hostname)
            self.assertEqual(conn._context.verify_mode, ssl.CERT_REQUIRED)
            self.assertIsNone(conn._context.keylog_filename)
            self.assertGreater(conn._context.cert_store_stats()['x509_ca'], 0)
            peer = peer_type(next(fixtures), self.events)
            self.peers.append(peer)
            conn.sock = peer

        return patch.object(HTTPSConnection, 'connect', connect)

    def request(self, index=-1):
        request, *fields, empty, tail = bytes(self.peers[index].sent).decode('ascii').split('\r\n')
        method, target, version = request.split(' ')
        self.assertEqual((method, version, empty, tail), ('GET', 'HTTP/1.1', '', ''))
        headers = {name.lower(): value for name, value in (field.split(': ', 1) for field in fields)}
        self.assertEqual(headers['host'], self.attempts[index])
        self.assertEqual(headers['accept-encoding'], 'identity')
        self.assertEqual(headers['cache-control'], 'no-cache')
        self.assertEqual(headers['pragma'], 'no-cache')
        self.assertEqual(headers['connection'], 'close')
        self.assertFalse({'cookie', 'proxy-authorization', 'range', 'referer'} & headers.keys())
        return target, headers

    def test_public_exact_paths_are_fresh_and_anonymous(self):
        urls = [PAGES + '/search/data/' + name for name in (
            'pages_release_receipt.json', 'reader_v3_receipt.json', 'reader_assets.json.gz',
            'generation-manifest.json')] + [SPACE + '/api/' + name for name in (
                'search-data-generation', 'reader-v3-status', 'reader-assets')]
        docs = [DOC.replace('/mht/', '/' + ext + '/') for ext in ('html', 'htm', 'mht', 'mhtml')]
        encoded = urlencode({'path': DOC})[len('path='):]
        urls += [RESOURCE + doc for doc in docs] + [RESOURCE + encoded, RESOURCE + encoded.replace('%2F', '%2f'), RECEIPT]
        seen = set()
        with patch.dict(os.environ, {'HF_TOKEN': 'invalid even for HF'}), self.feed(*(response(),) * len(urls)):
            for url in urls:
                with self.subTest(url=url):
                    self.assertEqual(self.wire.public(url, 3), b'abc')
                    target, headers = self.request()
                    split = urlsplit(target)
                    expected = urlsplit(url)
                    self.assertEqual((headers['host'], split.path), (expected.netloc, expected.path))
                    query = parse_qs(split.query, strict_parsing=True)
                    nonce, = query.pop('reader_check')
                    self.assertRegex(nonce, r'^[0-9a-f]{32}$')
                    self.assertNotIn(nonce, seen)
                    seen.add(nonce)
                    self.assertEqual(query, parse_qs(expected.query))
                    self.assertNotIn('authorization', headers)

    def test_no_connection_for_unapproved_targets_or_bounds(self):
        invalid_urls = (None, RECEIPT + '#', RECEIPT + '?', RECEIPT + '?reader_check=x',
                        RECEIPT.replace('https:', 'http:'), RECEIPT.replace('.io', '.io:443'),
                        RECEIPT.replace('.io', '.io.invalid'), RECEIPT.replace('.io', '.io@wrong.invalid'),
                        RECEIPT.replace('/search/', '/search//'), '\t' + RECEIPT,
                        RECEIPT.replace('pages_release', '%70ages_release'), SPACE + '/api/reader-assets/',
                        RESOURCE + MANIFEST, RESOURCE + DOC + '&path=' + DOC,
                        RESOURCE + DOC + '&x=', RESOURCE + DOC.replace('/', '%252F'),
                        RESOURCE + DOC.replace('a' * 64, 'A' * 64), RESOURCE + '/./' + DOC)
        with self.feed():
            for url in invalid_urls:
                with self.subTest(url=url), self.assertRaises(wire.WireError):
                    self.wire.public(url, 10)
            for path in ('/' + DOC, DOC + '?', DOC + '\n', DOC.replace('mht', 'pdf'),
                         TERMINAL.replace('/v1/', '/v2/'), TERMINAL.replace('b' * 32, 'b' * 31),
                         'reader-index/gc/maintenance/current.json', 'documents/web/html/index.json',
                         RESOLVE + DOC, DOC.replace('/', '%2f'), '../' + DOC):
                with self.subTest(path=path), self.assertRaises(wire.WireError):
                    self.wire.bucket(path, 10)
            for suffix in ('/revision/main', 'revision/dev', 'runtime?', 'variables#', '', None, []):
                with self.subTest(suffix=suffix), self.assertRaises(wire.WireError):
                    self.wire.space(suffix)
            for bad_max in (0, -1, True, 2.0, '2', None):
                with self.subTest(maximum=bad_max):
                    with self.assertRaises(wire.WireError):
                        self.wire.public(RECEIPT, bad_max)
                    with self.assertRaises(wire.WireError):
                        self.wire.bucket(DOC, bad_max)
        self.assertEqual(self.attempts, [])

    def test_space_exact_suffixes_optional_bearer_and_strict_json(self):
        payload = response(br'{"n":1.5,"x":{"v":true},"\ud83d\ude00":["\u00e9","\ud83d\ude00"]}')
        expected = {'n': 1.5, 'x': {'v': True}, '😀': ['é', '😀']}
        with self.feed(*(payload,) * 4):
            for suffix in ('revision/main', 'runtime', 'variables'):
                with patch.dict(os.environ, {'HF_TOKEN': 'fixture-only-token'}):
                    self.assertEqual(self.wire.space(suffix), expected)
                target, headers = self.request()
                self.assertEqual(target, HUB_API + suffix)
                self.assertEqual(headers['host'], 'huggingface.co')
                self.assertEqual(headers['authorization'], 'Bearer fixture-only-token')
            self.wire.space('runtime')
            self.assertNotIn('authorization', self.request()[1])
        bad = (b'[]', b'null', b'{"outer":{"x":1,"x":2}}', b'{"x":NaN}', b'{"x":1e999}',
               b'{"x":"\xff"}', '{"x":1}'.encode('utf-16'), b'{}{}', b'{"x": "fixture-private',
               br'{"outer":[{"\ud800":"fixture-private"}]}', br'{"outer":[["fixture-private \udfff"]]}')
        with self.feed(*(response(raw) for raw in bad)):
            for case in range(len(bad)):
                with self.subTest(case=case), self.assertRaises(wire.WireError) as err:
                    self.wire.space('variables')
                self.assertNotIn('fixture-private', str(err.exception))
                self.assertIsNone(err.exception.__context__)

    def test_space_json_parse_is_lease_checked(self):
        parser = wire._json

        def parse(raw):
            self.events.append('parse')
            return parser(raw)

        with patch.object(self.wire, '_get', return_value=(b'{}', None)) as get, patch.object(wire, '_json', parse):
            self.assertEqual(self.wire.space('runtime'), {})
            self.assertEqual(self.events, ['check', 'parse', 'check'])
            get.return_value = b'[]', None
            self.events.clear()
            with self.assertRaises(wire.WireError):
                self.wire.space('runtime')
            self.assertEqual(self.events, ['check', 'parse', 'check'])

            get.return_value = b'{}', None
            for checks_before_failure in (0, 1):
                with self.subTest(checks_before_failure=checks_before_failure):
                    expired = LeaseLost()
                    self.events.clear()
                    self.before.side_effect = [None] * checks_before_failure + [expired]
                    with self.assertRaises(LeaseLost) as err:
                        self.wire.space('runtime')
                    self.assertIs(err.exception, expired)
                    self.assertEqual(self.events, ['parse'] * checks_before_failure)

    def test_bad_bearer_never_sent_or_echoed(self):
        with self.feed():
            for token in ('', 'fixture secret', 'fixture-secret\r\nX: Y', '测试', '^', 'x' * 4097):
                with patch.dict(os.environ, {'HF_TOKEN': token}), self.assertRaises(wire.WireError) as err:
                    self.wire.space('runtime')
                self.assertEqual(str(err.exception), 'invalid HF_TOKEN')
        self.assertEqual(self.attempts, [])

    def test_bucket_direct_and_one_resolver_hop_are_anonymous(self):
        ignored = (b'Set-Cookie: relay=fixture-value\r\nset-cookie: other=fixture-value\r\n'
                   b'Vary: Origin\r\nvary: Accept-Encoding\r\n')
        with patch.dict(os.environ, {'HF_TOKEN': 'fixture-only-token'}), self.feed(
                response(), redirect(b'found', fields=ignored), response(),
                redirect(b'0\r\n\r\n', framing=b'Transfer-Encoding: chunked\r\n'), response()):
            self.assertEqual(self.wire.bucket(DOC, 5), b'abc')
            self.assertEqual(self.wire.bucket(MANIFEST, 5), b'abc')
            self.assertEqual(self.wire.bucket(TERMINAL, 5), b'abc')
        self.assertEqual(self.attempts, ['huggingface.co', 'huggingface.co', 'us.aws.cdn.hf.co',
                                         'huggingface.co', 'us.aws.cdn.hf.co'])
        self.assertEqual([self.request(i)[0] for i in range(5)],
                         [RESOLVE + DOC, RESOLVE + MANIFEST, SIGNED, RESOLVE + TERMINAL, SIGNED])
        for i in range(5):
            self.assertNotIn('authorization', self.request(i)[1])

    def test_reject_location_confusion_before_dialing_cdn(self):
        invalid = (b'/relative', b'//us.aws.cdn.hf.co/object', b'https://us.aws.cdn.hf.co',
                   b'https://us.aws.cdn.hf.co:443/object', b'https://us.aws.cdn.hf.co@evil.invalid/a',
                   b'https://us.aws.cdn.hf.co.evil.invalid/a', b'http://us.aws.cdn.hf.co/a',
                   b'https://huggingface.co' + HUB_API.encode() + b'variables', CDN_URL + b'#',
                   CDN_URL + b'%0d', CDN_URL + b'%Q9', CDN_URL + b'\\', CDN_URL + b'%5C',
                   CDN_URL + b' https://us.aws.cdn.hf.co/a', CDN_URL + b',https://us.aws.cdn.hf.co/a',
                   b'https://us.aws.cdn.hf.co//other', b'https://us.aws.cdn.hf.co/%2fother',
                   b'https://us.aws.cdn.hf.co/a/%2e%2e/other', CDN_URL + b'x' * 16384)
        for ix, location in enumerate(invalid):
            with self.subTest(case=ix), self.feed(redirect(location=location)):
                with self.assertRaises(wire.WireError):
                    self.wire.bucket(DOC, 20)
        self.assertEqual(self.attempts, ['huggingface.co'] * len(invalid))

    def test_redirect_body_bound_is_independent_of_terminal_bound(self):
        body = b'x' * (16 * 1024)

        def chunked_redirect(raw):
            return redirect(b'%x\r\n%s\r\n0\r\n\r\n' % (len(raw), raw), framing=b'Transfer-Encoding: chunked\r\n')

        for make_redirect in (redirect, chunked_redirect):
            with self.feed(make_redirect(body), response()):
                self.assertEqual(self.wire.bucket(DOC, 3), b'abc')
            with self.feed(make_redirect(body + b'x')), self.assertRaisesRegex(wire.WireError, 'body exceeds bound'):
                self.wire.bucket(DOC, 32 * 1024)
        with self.feed(redirect(body), response()), self.assertRaisesRegex(wire.WireError, 'body exceeds bound'):
            self.wire.bucket(DOC, 2)
        self.assertEqual(self.attempts, ['huggingface.co', 'us.aws.cdn.hf.co', 'huggingface.co'] * 2
                         + ['huggingface.co', 'us.aws.cdn.hf.co'])

    def test_redirect_needs_complete_bounded_response_and_no_second_hop(self):
        invalid = (response(b'', status=b'302 Found'), redirect(framing=b''),
                   redirect(b'ab', framing=b'Content-Length: 3\r\n'),
                   redirect(b'ab', framing=b'Content-Length: 1\r\n'),
                   redirect(b'0\r\n', framing=b'Transfer-Encoding: chunked\r\n'),
                   redirect(fields=b'location: ' + CDN_URL + b'\r\n'),
                   redirect(fields=b'Content-Encoding: gzip\r\n'))
        for ix, raw in enumerate(invalid):
            with self.subTest(case=ix), self.feed(raw), self.assertRaises(wire.WireError):
                self.wire.bucket(DOC, 4)
        self.assertEqual(self.attempts, ['huggingface.co'] * len(invalid))
        with self.feed(redirect(), redirect()), self.assertRaises(wire.WireError):
            self.wire.bucket(DOC, 4)
        self.assertEqual(self.attempts[-2:], ['huggingface.co', 'us.aws.cdn.hf.co'])
        with self.feed(redirect(), redirect()), self.assertRaises(wire.WireError):
            self.wire.public(RECEIPT, 4)
        self.assertEqual(self.attempts[-1], 'vomebook.github.io')
        with self.feed(redirect(), redirect()), self.assertRaises(wire.WireError):
            self.wire.space('runtime')
        self.assertEqual(self.attempts[-1], 'huggingface.co')
        for status in (b'301 Moved Permanently', b'307 Temporary Redirect'):
            raw = response(b'', status=status, fields=b'Location: ' + CDN_URL + b'\r\n')
            with self.feed(raw), self.assertRaises(wire.WireError):
                self.wire.bucket(DOC, 4)
        self.assertEqual(self.attempts[-2:], ['huggingface.co', 'huggingface.co'])
        self.assertEqual(len(self.attempts), len(invalid) + 6)

    def test_malformed_headers_and_framing_fail_before_body(self):
        chunked = b'Transfer-Encoding: chunked\r\n'
        invalid = (
            response(status=b'206 Partial Content'), response(status=b'404 Not Found'),
            response(status=b'103 Early Hints') + response(), response(status=b'200OK'),
            response().replace(b'1.1', b'1.2', 1), b'HTTP/1.1 200 OK\nContent-Length: 3\n\nabc',
            b'HTTP/1.1 200 OK\r\nContent-Length: 3\r\n', response(framing=b''),
            response(fields=b'content-LENGTH: 3\r\n'), response(framing=b'Content-Length: 3, 3\r\n'),
            response(framing=b'Content-Length: +3\r\n'), response(framing=b'Content-Length: 5\r\n'),
            response(fields=chunked), response(framing=chunked, fields=chunked),
            response(framing=b'Transfer-Encoding: gzip, chunked\r\n'),
            response(framing=chunked).replace(b'1.1', b'1.0', 1),
            response(fields=b'Content-Encoding: gzip\r\n'),
            response(fields=b'Content-Encoding: identity, identity\r\n'),
            response(fields=b'Content-Encoding: identity\r\ncontent-encoding: identity\r\n'),
            response(fields=b'Content-Range: bytes 0-2/3\r\n'),
            response(fields=b'Content-Type: Multipart/ByteRanges; boundary=x\r\n'),
            response(fields=b'Content-Type: text/html\r\ncontent-type: text/html\r\n'),
            response(fields=b'Trailer: Digest\r\n'), response(fields=b'X-Fold: y\r\n z\r\n'),
            response(fields=b'X-Space : y\r\n'), response(fields=b'X-Control: x\x00x\r\n'),
            response(fields=b'X-Long: ' + b'x' * (17 * 1024) + b'\r\n'),
            response(fields=b''.join(b'X-%d: x\r\n' % n for n in range(101))),
            response(fields=(b'Vary: ' + b'x' * 16384 + b'\r\n') * 5),
            response(b''),
        )
        for ix, raw in enumerate(invalid):
            self.events.clear()
            with self.subTest(case=ix), self.feed(raw), self.assertRaises(wire.WireError):
                self.wire.public(RECEIPT, 4)
            self.assertNotIn('body', self.events)

    def test_header_count_includes_every_physical_field_line(self):
        field = b'Vary: Origin\r\n'
        fields = field * (wire._HEADER_COUNT_MAX - 1)  # plus Content-Length
        with self.feed(response(fields=fields), response(fields=fields + field)):
            self.assertEqual(self.wire.public(RECEIPT, 3), b'abc')
            self.events.clear()
            with self.assertRaisesRegex(wire.WireError, '^HTTP headers exceed bound$'):
                self.wire.public(RECEIPT, 3)
            self.assertNotIn('body', self.events)

    def test_exact_body_and_strict_chunked(self):
        chunked = b'Transfer-Encoding: ChUnKeD\r\n'
        with self.feed(response(b'x' * 65537), response(b'1\r\na\r\n2\r\nbc\r\n0\r\n\r\n', framing=chunked)):
            self.assertEqual(self.wire.public(RECEIPT, 65537), b'x' * 65537)
            self.assertEqual(self.wire.public(RECEIPT, 3), b'abc')
        invalid_chunks = (b'3\r\nab', b'3\r\nabc', b'3\r\nabc\r\n0\r\n', b'3;extra=1\r\nabc\r\n0\r\n\r\n',
                          b'3\nabc\n0\n\n', b'3\r\nabc\r\n0\r\nDigest: x\r\n\r\n', b'0\r\n\r\n',
                          b'3\r\nabc\r\n1\r\nd\r\n0\r\n\r\n', b'3\r\nabc\r\n0\r\n\r\nextra')
        invalid = [response(body, framing=chunked) for body in invalid_chunks] + [
            response(b'ab', framing=b'Content-Length: 3\r\n'), response(b'abcd', framing=b'Content-Length: 3\r\n')]
        for ix, raw in enumerate(invalid):
            with self.subTest(case=ix), self.feed(raw), self.assertRaises(wire.WireError):
                self.wire.public(RECEIPT, 3)

    def test_chunk_count_bound_is_independent_of_decoded_bound(self):
        framing = b'Transfer-Encoding: chunked\r\n'
        chunk, end = b'1\r\nx\r\n', b'0\r\n\r\n'
        with patch.object(wire, '_CHUNK_COUNT_MAX', 3), self.feed(
                response(chunk * 3 + end, framing=framing), response(chunk * 4 + end, framing=framing)):
            self.assertEqual(self.wire.public(RECEIPT, 3), b'xxx')
            with self.assertRaisesRegex(wire.WireError, '^too many HTTP chunks$'):
                self.wire.public(RECEIPT, 32)

    def test_delayed_peer_eof_is_not_complete_framing(self):
        raw = (response(), response(b'3\r\nabc\r\n0\r\n\r\n', framing=b'Transfer-Encoding: chunked\r\n'),
               redirect())
        for ix, payload in enumerate(raw):
            with self.subTest(case=ix), self.feed(payload, peer_type=DelayedEOF):
                with self.assertRaisesRegex(wire.WireError, '^HTTPS transport failed$') as err:
                    self.wire.bucket(TERMINAL, 4)
                self.assertIsNone(err.exception.__context__)
                self.assertEqual(self.peers[-1].eof_probe_size, 1)
        self.assertEqual(self.attempts, ['huggingface.co'] * len(raw))

    def test_lease_checks_around_connect_send_headers_body_and_cleanup(self):
        raw = response(b'1\r\nx\r\n0\r\n\r\n', framing=b'Transfer-Encoding: chunked\r\n')
        with self.feed(raw):
            self.assertEqual(self.wire.public(RECEIPT, 1), b'x')
        self.assertEqual([e for e in self.events if e != 'check'],
                         ['connect', 'send'] + ['line'] * 4 + ['body', 'line', 'line', 'line', 'body', 'close', 'close'])
        for i, event in enumerate(self.events):
            if event != 'check':
                self.assertEqual((self.events[i - 1], self.events[i + 1]), ('check', 'check'))

        error = LeaseLost()
        self.before.side_effect = error
        with self.feed(), self.assertRaises(LeaseLost):
            self.wire.bucket(DOC, 4)
        for revoked_at in ('connect', 'send', 'line', 'body', 'close'):
            self.events.clear()

            def check():
                if revoked_at in self.events:
                    raise error

            self.before.side_effect = check
            with self.subTest(stage=revoked_at), self.feed(redirect()), self.assertRaises(LeaseLost) as err:
                self.wire.bucket(DOC, 4)
            self.assertIs(err.exception, error)
            self.assertTrue(self.peers[-1].closed)
            steps = [e for e in self.events if e != 'close']
            self.assertEqual(steps[-1], 'body' if revoked_at == 'close' else revoked_at)
        self.assertEqual(self.attempts, ['vomebook.github.io'] + ['huggingface.co'] * 5)

    def test_cleanup_redacts_close_failures_and_preserves_a_failed_check(self):
        class CloseFault(Peer):
            def close(self):
                super().close()
                raise OSError('fixture private close failure')

        with self.feed(redirect(), peer_type=CloseFault):
            with self.assertRaisesRegex(wire.WireError, '^HTTPS transport failed$') as err:
                self.wire.bucket(DOC, 4)
        self.assertIsNone(err.exception.__context__)

        error = LeaseLost()
        self.events.clear()

        def check():
            # Empty redirect: one checked read for EOF, then the pre-close check.
            expire = self.events[-2:] == ['body', 'check']
            self.events.append('check')
            if expire:
                raise error

        self.before.side_effect = check
        with self.feed(redirect(), peer_type=CloseFault), self.assertRaises(LeaseLost) as err:
            self.wire.bucket(DOC, 4)
        self.assertIs(err.exception, error)
        self.assertEqual(self.events[-6:], ['check', 'close', 'check', 'check', 'close', 'check'])
        self.assertEqual(self.attempts, ['huggingface.co'] * 2)

    def test_transport_errors_are_redacted_and_never_retried(self):
        with self.feed(redirect(), response()), patch.object(Peer, 'read1', autospec=True,
                side_effect=[b'', OSError('fixture private signed URL data')]):
            with self.assertRaises(wire.WireError) as err:
                self.wire.bucket(DOC, 8)
        self.assertEqual(str(err.exception), 'HTTPS transport failed')
        self.assertIsNone(err.exception.__cause__)
        self.assertIsNone(err.exception.__context__)
        self.assertEqual(self.attempts, ['huggingface.co', 'us.aws.cdn.hf.co'])


if __name__ == '__main__':
    unittest.main()
