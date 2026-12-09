"""Synthetic REST, transport and archive fixtures; no clock or network required."""
from copy import deepcopy
import gzip
from hashlib import sha256
from http.client import HTTPSConnection as StdHTTPSConnection
from io import BytesIO
import json
import os
from pathlib import Path
from random import Random
import ssl
import stat
import struct
from subprocess import run
import tarfile
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import ANY, Mock, call, patch
from zipfile import ZIP_DEFLATED, ZIP_STORED, ZipFile, ZipInfo
from zlib import crc32

from requests import Request, Session

from scripts import reader_web_pages_artifact as proof

RUN, ID, REPO = 7, 42, 1262238802
CODE, DIGEST = 'a' * 40, 'b' * 64
START, CREATED, END = ('2026-12-07T17:01:00Z', '2026-12-07T17:01:01Z', '2026-12-07T17:01:02Z')
STEP = dict(name='Upload artifact', status='completed', conclusion='success', started_at=START, completed_at=END)
LIST, DETAIL = f'/actions/runs/{RUN}/artifacts', f'/actions/artifacts/{ID}'
API_HOST = 'api.github.com'
API_ROOT = '/repos/vomebook/search'
API = 'https://' + API_HOST + API_ROOT
ZIP_PATH = API_ROOT + DETAIL + '/zip'
HOST = 'fixture.blob.core.windows.net'
ALTERNATE_HOST = 'fixture.actions.githubusercontent.com'
AUTH = 'Bearer synthetic-api-test-only'
PRIVATE = 'synthetic-query-marker'
RESOURCE = '/path?proof=' + PRIVATE
LOCATION = 'https://' + HOST + ':443' + RESOURCE
ORIGIN = dict(id=RUN, repository_id=REPO, head_repository_id=REPO, head_branch='main', head_sha=CODE)
META = dict(id=ID, name=f'github-pages-{RUN}-1', expired=False, created_at=CREATED,
            size_in_bytes=65536, digest='sha256:' + DIGEST)


def response_head(headers, status=200, version='1.1'):
    fields = ''.join(f'{key}: {value}\r\n' for key, value in headers)
    return f'HTTP/{version} {status} Synthetic\r\n{fields}\r\n'.encode('ascii')


def wire_response(body, headers, status=200, *, version='1.1', head=None):
    if head is None:
        head = response_head(headers, status, version)
    return Mock(spec=BytesIO, wraps=BytesIO(head + body))


def chunks(*parts):
    return b''.join(f'{len(part):x}\r\n'.encode() + part + b'\r\n' for part in parts) + b'0\r\n\r\n'


class MetadataTests(TestCase):
    def setUp(self):
        self.session, self.before = object(), Mock()
        self.detail_row = META | {'workflow_run': ORIGIN.copy()}
        self.rows = [META.copy(), {'id': ID + 1, 'name': 'diagnostics'}]
        self.list_body = {'total_count': 2, 'artifacts': self.rows}
        self.more = {LIST: False, DETAIL: False}

        def get(session, path, before, *, params=None):
            self.assertIs(session, self.session)
            self.assertIs(before, self.before)
            self.assertEqual(params, {'per_page': 100} if path == LIST else None)
            return deepcopy({LIST: self.list_body, DETAIL: self.detail_row}[path]), self.more[path]

        self.get = self.enterContext(patch.object(proof, '_get_json', side_effect=get))

    def select(self, *, run_id=RUN, code_sha=CODE, step=STEP):
        return proof.select(self.session, run_id, code_sha, step, before=self.before)

    def detail(self, artifact_id=ID):
        return proof.detail(self.session, RUN, CODE, STEP, artifact_id, before=self.before)

    def test_select_and_detail_return_same_typed_seal(self):
        value = {'id': ID, 'bytes': 65536, 'sha256': DIGEST, 'created_at': CREATED}
        self.assertEqual(self.select(), value)
        self.assertEqual([c.args[1] for c in self.get.call_args_list], [LIST, DETAIL])
        self.get.reset_mock()
        self.assertEqual(self.detail(), value)
        self.assertEqual([c.args[1] for c in self.get.call_args_list], [DETAIL])
        self.rows[0]['workflow_run'] = ORIGIN.copy()
        self.assertEqual(self.select(), value)

    def test_upload_must_be_exact_completed_step_with_ordered_utc_seconds(self):
        for change in ({'name': 'Download exact uploaded Pages artifact'}, {'status': 'in_progress'},
                       {'conclusion': 'skipped'}, {'completed_at': None}, {'started_at': END, 'completed_at': START},
                       {'started_at': START.replace('Z', '.000Z')}, {'started_at': START.replace('Z', '+00:00')},
                       {'started_at': START.replace('12-07', '11-31')}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.select(step=STEP | change)
        for opts in ({'run_id': True}, {'run_id': '7'}, {'run_id': 0}, {'code_sha': CODE[:-1]}, {'code_sha': '0' * 40}):
            with self.subTest(opts=opts), self.assertRaises(ValueError):
                self.select(**opts)
        self.get.assert_not_called()
        for created in (START, END):
            with patch.dict(self.rows[0], created_at=created), patch.dict(self.detail_row, created_at=created):
                self.assertEqual(self.select()['created_at'], created)
        with patch.dict(self.rows[0], created_at=START), patch.dict(self.detail_row, created_at=START):
            self.assertEqual(self.select(step=STEP | {'completed_at': START})['created_at'], START)

    def test_detail_rejects_mismatched_metadata_or_origin(self):
        for change in ({'id': ID + 1}, {'id': float(ID)}, {'id': True}, {'name': f'github-pages-{RUN}-2'},
                       {'name': 'github-pages'}, {'expired': True}, {'expired': 0}, {'expired': None},
                       {'size_in_bytes': True}, {'size_in_bytes': '65536'}, {'size_in_bytes': 0},
                       {'size_in_bytes': 1024**3 + 1}, {'digest': None}, {'digest': DIGEST},
                       {'digest': 'sha256:' + '0' * 64}, {'digest': 'sha256:' + DIGEST.upper()},
                       {'created_at': '2026-12-07T17:00:59Z'}, {'created_at': '2026-12-07T17:01:03Z'},
                       {'created_at': '2026-12-07T17:01:01.000Z'}, {'workflow_run': None}, {'workflow_run': '7'}):
            with self.subTest(change=change), patch.dict(self.detail_row, change), self.assertRaises(ValueError):
                self.detail()
        for change in ({'id': RUN + 1}, {'id': float(RUN)}, {'repository_id': REPO + 1},
                       {'head_repository_id': REPO + 1}, {'repository_id': str(REPO)},
                       {'head_repository_id': float(REPO)}, {'head_branch': 'other'},
                       {'head_sha': CODE[:7]}, {'head_sha': 'c' * 40}):
            with self.subTest(change=change), patch.dict(self.detail_row['workflow_run'], change):
                with self.assertRaises(ValueError):
                    self.detail()
        with patch.dict(self.detail_row, size_in_bytes=1024**3):
            self.assertEqual(self.detail()['bytes'], 1024**3)
        self.get.reset_mock()
        for artifact_id in (True, '42', 0, -1):
            with self.assertRaises(ValueError):
                self.detail(artifact_id)
        self.get.assert_not_called()

    def test_complete_typed_unambiguous_inventory(self):
        for rows in ([], [META, META | {'id': ID + 1}], [META, {'id': ID, 'name': 'another'}],
                     [META, {'id': True, 'name': 'another'}], [META, {'id': ID + 1}], [META, None],
                     [META | {'name': f'github-pages-{RUN}-2'}], [META | {'workflow_run': ORIGIN | {'id': 8}}],
                     [META] + [{'id': i + 100, 'name': 'other'} for i in range(100)]):
            with self.subTest(length=len(rows)), patch.dict(self.list_body, artifacts=rows, total_count=len(rows)):
                self.get.reset_mock()
                with self.assertRaises(ValueError):
                    self.select()
                self.get.assert_called_once()
        for change in ({'total_count': '2'}, {'total_count': 2.0}, {'total_count': True},
                       {'total_count': 3}, {'artifacts': {}}, {'artifacts': None}):
            with self.subTest(change=change), patch.dict(self.list_body, change), self.assertRaises(ValueError):
                self.select()
        for path in (LIST, DETAIL):
            for ambiguous in (True, None, 0, '', 'false'):
                with self.subTest(path=path, more=ambiguous), patch.dict(self.more, {path: ambiguous}):
                    with self.assertRaises(ValueError):
                        self.select()

    def test_listing_and_detail_must_not_drift(self):
        for change in ({'size_in_bytes': 65535}, {'digest': 'sha256:' + 'c' * 64}, {'created_at': END}):
            with self.subTest(change=change), patch.dict(self.detail_row, change), self.assertRaisesRegex(ValueError, 'differ'):
                self.select()


class MetadataTransportTests(TestCase):
    def setUp(self):
        self.session = self.enterContext(Session())
        self.session.trust_env = False
        self.session.headers['Authorization'] = AUTH
        self.prepare = self.enterContext(patch.object(self.session, 'prepare_request', wraps=self.session.prepare_request))
        self.send = self.enterContext(patch.object(self.session, 'send', side_effect=AssertionError('session send')))
        self.client = self.enterContext(patch.object(proof, 'HTTPSConnection'))
        self.conn = self.client.return_value
        self.before = Mock()
        self.row = META | {'workflow_run': ORIGIN}
        self.body = json.dumps(self.row).encode()

    def respond(self, body=None, headers=None, status=200, *, version='1.1'):
        body = self.body if body is None else body
        headers = [('Content-Length', str(len(body)))] if headers is None else headers
        wire = wire_response(body, headers, status, version=version)
        self.conn.sock.makefile.return_value = wire
        return wire

    def detail(self):
        return proof.detail(self.session, RUN, CODE, STEP, ID, before=self.before)

    def select(self):
        return proof.select(self.session, RUN, CODE, STEP, before=self.before)

    def test_fixed_prepared_urls_and_complete_length_or_chunk_framing(self):
        listing = json.dumps({'total_count': 1, 'artifacts': [META]}).encode()
        listed = self.respond(chunks(listing[:8], listing[8:]),
                              [('Transfer-Encoding', '\tChUnKeD \t'), ('Content-Encoding', 'identity')])
        detailed = self.respond()
        self.conn.sock.makefile.side_effect = [listed, detailed]
        self.assertEqual(self.select(), {'id': ID, 'bytes': 65536, 'sha256': DIGEST, 'created_at': CREATED})
        paths = [LIST + '?per_page=100', DETAIL]
        self.assertEqual([c.args[0].url for c in self.prepare.call_args_list], [API + path for path in paths])
        self.assertEqual(self.client.call_args_list, [call(API_HOST, timeout=20, context=ANY)] * 2)
        self.assertEqual(self.conn.request.call_count, 2)
        for request, path in zip(self.conn.request.call_args_list, paths):
            self.assertEqual(request.args, ('GET', API_ROOT + path))
            headers = request.kwargs['headers']
            self.assertEqual(headers['Accept-Encoding'], 'identity')
            self.assertEqual(headers['Connection'], 'close')
            self.assertEqual(headers['Authorization'], AUTH)
        self.send.assert_not_called()
        listed.close.assert_called_once_with()
        detailed.close.assert_called_once_with()
        self.assertEqual(self.conn.close.call_count, 2)

    def test_rejects_rewritten_url_or_environment_enabled_session_before_connect(self):
        with patch.object(self.session, 'trust_env', True), self.assertRaisesRegex(RuntimeError, 'metadata read failed'):
            self.detail()
        wrong = Request('GET', 'https://fixture.invalid' + DETAIL).prepare()
        with patch.object(self.session, 'prepare_request', return_value=wrong):
            with self.assertRaisesRegex(RuntimeError, 'metadata read failed'):
                self.detail()
        self.client.assert_not_called()
        self.send.assert_not_called()

    def test_redirect_and_error_bodies_are_not_drained_or_followed(self):
        for status in (301, 302, 307, 404, 503):
            with self.subTest(status=status):
                wire = self.respond(headers=[('Location', LOCATION)], status=status)
                self.conn.request.reset_mock()
                with self.assertRaises(RuntimeError) as error:
                    self.detail()
                self.assertNotIn(PRIVATE, str(error.exception))
                wire.read.assert_not_called()
                wire.read1.assert_not_called()
                wire.close.assert_called_once_with()
                self.conn.request.assert_called_once()

    def test_metadata_transport_exceptions_discard_message_and_context(self):
        def redacted():
            with self.assertRaisesRegex(RuntimeError, 'metadata read failed') as error:
                self.detail()
            self.assertIsNone(error.exception.__context__)
            self.assertIsNone(error.exception.__cause__)
            self.assertNotIn(PRIVATE, str(error.exception))

        self.conn.request.side_effect = RuntimeError(LOCATION)
        redacted()
        self.conn.request.assert_called_once()
        self.conn.request.side_effect = None
        wire = self.respond()
        wire.read1.side_effect = OSError(LOCATION)
        redacted()
        wire.read1.assert_called_once()
        wire.close.assert_called_once_with()

    def test_metadata_json_is_strict_including_duplicate_nested_members(self):
        bad = (b'{"id":1,"id":2}', self.body[:-1] + b', "unknown": {"x":1,"x":2}}',
               self.body[:-1] + b', "unknown": NaN}', self.body[:-1] + b', "unknown": 1e400}',
               self.body[:-1] + b', "unknown": "\xff"}', self.body.decode().encode('utf-16'), self.body + b'{}',
               self.body[:-1] + rb', "\ud800": 1}', self.body[:-1] + rb', "unknown": [{"x": "\udfff"}]}')
        for i, body in enumerate(bad):
            with self.subTest(case=i), self.assertRaisesRegex(ValueError, 'metadata JSON'):
                self.respond(body)
                self.detail()
        self.respond(self.body[:-1] + rb', "\ud83d\ude00": ["\ud83d\ude00"]}')
        self.assertEqual(self.detail()['id'], ID)

    def test_link_is_never_ignored_or_followed(self):
        for link in ('<https://fixture.invalid/>; rel="next"', '<https://fixture.invalid/>; rel="prev"', 'malformed', ''):
            with self.subTest(link=link):
                self.conn.request.reset_mock()
                body = json.dumps({'total_count': 1, 'artifacts': [META]}).encode()
                self.respond(body, [('Content-Length', str(len(body))), ('Link', link)])
                with self.assertRaisesRegex(ValueError, 'incomplete Pages artifact inventory'):
                    self.select()
                self.conn.request.assert_called_once()
                self.respond(headers=[('Content-Length', str(len(self.body))), ('Link', link)])
                with self.assertRaisesRegex(ValueError, 'detail pagination'):
                    self.detail()

    def test_metadata_rejects_missing_conflicting_or_non_identity_framing_before_body(self):
        length = ('Content-Length', str(len(self.body)))
        for headers in ([], [length, length], [length, ('Transfer-Encoding', 'chunked')],
                        [('Content-Length', '+1')], [('Content-Length', length[1] + ',' + length[1])],
                        [length, ('Content-Encoding', 'gzip')], [length, ('Content-Range', 'bytes 0-8/9')],
                        [('Transfer-Encoding', 'chunk ed')], [('Transfer-Encoding', 'chunked \t')] * 2,
                        [('Transfer-Encoding', 'gzip, chunked')], [length, ('Trailer', 'X-Fixture')]):
            with self.subTest(headers=headers):
                wire = self.respond(headers=headers)
                with self.assertRaisesRegex(ValueError, 'framing'):
                    self.detail()
                wire.read1.assert_not_called()
                wire.read.assert_not_called()
                wire.close.assert_called_once_with()

    def test_metadata_rejects_truncated_frames_even_if_json_prefix_is_valid(self):
        self.respond(headers=[('Content-Length', str(len(self.body) + 5))])
        with self.assertRaisesRegex(ValueError, 'incomplete'):
            self.detail()
        prefix = f'{len(self.body):x}\r\n'.encode() + self.body
        for tail in (b'', b'\r\n', b'\r\n0\r\n', b'\r\n0\r\nX-Fixture: trailer\r\n\r\n', b'\r\n+0\r\n\r\n'):
            with self.subTest(tail=tail), self.assertRaisesRegex(ValueError, 'chunk'):
                self.respond(prefix + tail, [('Transfer-Encoding', 'chunked')])
                self.detail()

    def test_metadata_checks_declared_size_before_allocating_and_bounds_each_read(self):
        wire = self.respond()
        with patch.object(proof, 'MAX_METADATA', len(self.body) - 1), self.assertRaisesRegex(ValueError, 'size'):
            self.detail()
        wire.read1.assert_not_called()
        wire = self.respond(b'1000000000000000\r\n', [('Transfer-Encoding', 'chunked')])
        with self.assertRaisesRegex(ValueError, 'oversized'):
            self.detail()
        wire.read1.assert_not_called()
        wire.read.assert_not_called()
        wire = self.respond()
        with patch.object(proof, 'CHUNK', 17):
            self.assertEqual(self.detail()['id'], ID)
        self.assertGreater(wire.read1.call_count, 1)
        self.assertTrue(all(0 < c.args[0] <= 17 for c in wire.read1.call_args_list))

    def test_lease_checks_before_send_after_headers_and_between_body_reads(self):
        lease = TimeoutError('lease ended')
        self.before.side_effect = lease
        with self.assertRaisesRegex(TimeoutError, 'lease ended'):
            self.detail()
        self.conn.request.assert_not_called()

        wire = self.respond()
        head = BytesIO(response_head([('Content-Length', str(len(self.body)))]))

        def last_line(n):
            line = head.readline(n)
            if line == b'\r\n':
                self.before.side_effect = lease
            return line

        self.before.side_effect = None
        wire.readline.side_effect = last_line
        with self.assertRaisesRegex(TimeoutError, 'lease ended'):
            self.detail()
        wire.read1.assert_not_called()
        wire.close.assert_called_once_with()

        wire = self.respond()

        def last_read(n):
            self.before.side_effect = lease
            return self.body[:n]

        self.before.side_effect = None
        wire.read1.side_effect = last_read
        with patch.object(proof, '_json') as parse, self.assertRaisesRegex(TimeoutError, 'lease ended'):
            self.detail()
        wire.read1.assert_called_once()
        parse.assert_not_called()
        wire.close.assert_called_once_with()


PACKED = gzip.compress(b'{"synthetic":true}', mtime=0)
READER_RAW = b'{"sidecar_sha256": "' + sha256(PACKED).hexdigest().encode() + b'", "active": true}\n'
RELEASE_OBJECT = {'version': 1, 'run_id': RUN, 'run_attempt': 1, 'code_sha': CODE, 'workflow_sha': CODE,
                  'event': 'workflow_dispatch', 'reader_refresh_id': 'c' * 32, 'search_generation': 'd' * 64,
                  'reader_generation': 'e' * 64, 'reader_catalog_sha256': 'f' * 64,
                  'code_proof_run_id': RUN - 1, 'code_proof_run_attempt': 1}
RELEASE_RAW = (json.dumps(RELEASE_OBJECT, indent=1) + '\n').encode()
MANIFEST_RAW = b'{ "version": 1, "kind": "search-snapshot-local", "generation": "' + b'd' * 64 + b'" }\n'
REQUIRED = [(proof.RELEASE, RELEASE_RAW), (proof.RECEIPT, READER_RAW), (proof.SIDECAR, PACKED),
            (proof.MANIFEST, MANIFEST_RAW)]


def tar_bytes(*, contents=REQUIRED, extra=(), fmt=tarfile.GNU_FORMAT, prefix='./'):
    stream = BytesIO()
    with tarfile.open(fileobj=stream, mode='w', format=fmt) as tar:
        for name in ('./', './data/'):
            directory = tarfile.TarInfo(name)
            directory.type = tarfile.DIRTYPE
            tar.addfile(directory)
        for name, body in [*((prefix + name, data) for name, data in contents), *extra]:
            info = name if isinstance(name, tarfile.TarInfo) else tarfile.TarInfo(name)
            info.size = len(body)
            tar.addfile(info, BytesIO(body))
    return stream.getvalue()


def zip_bytes(tar=None, *, name='artifact.tar', extra=(), method=ZIP_DEFLATED, comment=b''):
    stream = BytesIO()
    with ZipFile(stream, mode='w') as archive:
        for entry, payload in [(name, tar_bytes() if tar is None else tar), *extra]:
            info = ZipInfo(entry) if isinstance(entry, str) else entry
            archive.writestr(info, payload, compress_type=method)
        archive.comment = comment
    return stream.getvalue()


def stream_zip(zip64):
    class NonSeekable(BytesIO):
        def seek(self, *_):
            raise OSError('not seekable')

    stream = NonSeekable()
    member = ZipInfo('artifact.tar')
    member.compress_type = ZIP_DEFLATED
    with ZipFile(stream, 'w') as archive, archive.open(member, 'w', force_zip64=zip64) as entry:
        entry.write(tar_bytes())
    return stream.getvalue()


def full_zip64(comment=b''):
    # Lower the writer threshold, not the proof bound: ZipFile emits genuine
    # ZIP64 local sizes, central sizes, directory record and locator.
    with patch('zipfile.ZIP64_LIMIT', 100):
        return zip_bytes(comment=comment)


def zip_field(raw, fmt, offset, *values):
    altered = bytearray(raw)
    struct.pack_into('<' + fmt, altered, offset, *values)
    return bytes(altered)


def replace_descriptor(raw, descriptor):
    start, central, end = (raw.rindex(sig) for sig in (b'PK\x07\x08', b'PK\x01\x02', b'PK\x05\x06'))
    altered = raw[:start] + descriptor + raw[central:]
    return zip_field(altered, 'I', end + len(descriptor) - (central - start) + 16, start + len(descriptor))


class DownloadTests(TestCase):
    def setUp(self):
        self.session = self.enterContext(Session())
        self.session.trust_env = False
        self.session.headers['Authorization'] = AUTH
        self.api_conn, self.conn, self.before = Mock(), Mock(), Mock()
        hosts = {API_HOST: self.api_conn, HOST: self.conn, ALTERNATE_HOST: self.conn}
        self.client = self.enterContext(patch.object(proof, 'HTTPSConnection', side_effect=lambda host, **_: hosts[host]))
        self.redirect()
        self.bind(zip_bytes())

    def redirect(self, *, headers=None, status=302, body=b'', head=None):
        headers = [('Location', LOCATION)] if headers is None else headers

        def open_stream(_):
            self.api = wire_response(body, headers, status, head=head)
            return self.api

        self.api_conn.sock.makefile.side_effect = open_stream

    def bind(self, raw, *, headers=None, status=200, body=None, version='1.1'):
        self.raw = raw
        self.artifact = {'id': ID, 'sha256': sha256(raw).hexdigest(), 'bytes': len(raw), 'created_at': CREATED}
        headers = [('Content-Length', str(len(raw)))] if headers is None else headers
        self.response = wire_response(raw if body is None else body, headers, status, version=version)
        self.conn.sock.makefile.return_value = self.response

    def download(self):
        return proof.download(self.session, self.artifact, before=self.before)

    def assert_proof(self):
        self.assertEqual(self.download(), {'release': RELEASE_OBJECT, 'release_sha256': sha256(RELEASE_RAW).hexdigest(),
                                           'receipt_sha256': sha256(READER_RAW).hexdigest(),
                                           'sidecar_sha256': sha256(PACKED).hexdigest(),
                                           'manifest_sha256': sha256(MANIFEST_RAW).hexdigest()})

    def test_fixed_api_and_single_unauthenticated_cdn_read_of_exact_receipts(self):
        payload = Random(7).randbytes(2 * proof.CHUNK)
        raw = zip_bytes(tar_bytes(extra=[('./static/' + '文' * 40, payload)]))
        self.bind(raw)
        # A complete head is enough; do not consume even a known redirect body.
        self.redirect(headers=[('Location', LOCATION), ('Content-Length', '999999999')], body=b'unread')
        with patch.object(proof, 'SPOOL', 100):  # Rollover in the private synthetic TMPDIR.
            self.assert_proof()
        self.assertEqual(self.client.call_args_list, [call(API_HOST, timeout=30, context=ANY),
                                                      call(HOST, timeout=30, context=ANY)])
        self.api_conn.request.assert_called_once()
        self.assertEqual(self.api_conn.request.call_args.args, ('GET', ZIP_PATH))
        headers = self.api_conn.request.call_args.kwargs['headers']
        self.assertEqual(headers['Authorization'], AUTH)
        self.assertEqual(headers['Accept-Encoding'], 'identity')
        self.assertEqual(headers['Connection'], 'close')
        self.api.read.assert_not_called()
        self.api.read1.assert_not_called()
        self.assertEqual(self.api.readline.call_count, 4)
        self.api.close.assert_called_once_with()
        self.api_conn.close.assert_called_once_with()
        self.conn.request.assert_called_once_with('GET', RESOURCE,
                                                  headers={'Accept-Encoding': 'identity', 'Connection': 'close'})
        self.response.close.assert_called_once_with()
        self.conn.close.assert_called_once_with()
        self.assertGreaterEqual(self.response.read1.call_count, 3)
        self.assertGreater(self.before.call_count, 20)

    def test_storage_host_alternative_and_explicit_identity_body(self):
        self.redirect(headers=[('Location', 'https://' + ALTERNATE_HOST + RESOURCE)])
        raw = zip_bytes(tar_bytes(fmt=tarfile.USTAR_FORMAT), method=ZIP_STORED)
        self.bind(raw, headers=[('Content-Length', str(len(raw))), ('Content-Encoding', 'identity')], version='1.0')
        self.assert_proof()
        self.client.assert_called_with(ALTERNATE_HOST, timeout=30, context=ANY)
        self.response.close.assert_called_once_with()

    def test_uses_verified_explicit_tls_without_environment_key_logging(self):
        with TemporaryDirectory() as temp:
            keylog = Path(temp) / 'synthetic-keylog'
            with patch.dict(os.environ, SSLKEYLOGFILE=str(keylog), SSL_CERT_FILE=str(keylog)):
                self.assert_proof()
            self.assertFalse(keylog.exists())
        self.assertEqual(self.client.call_count, 2)
        for request in self.client.call_args_list:
            context = request.kwargs['context']
            self.assertIsInstance(context, ssl.SSLContext)
            self.assertEqual(context.protocol, ssl.PROTOCOL_TLS_CLIENT)
            self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
            self.assertTrue(context.check_hostname)
            self.assertTrue(context.get_ca_certs())
            self.assertIsNone(context.keylog_filename)

    def test_bad_seal_is_rejected_before_fetch(self):
        for change in ({'id': True}, {'id': -1}, {'bytes': True}, {'bytes': 1024**3 + 1}, {'sha256': '0' * 64},
                       {'created_at': CREATED[:-1]}, {'url': LOCATION}):
            with self.subTest(change=set(change)), patch.dict(self.artifact, change), self.assertRaises(ValueError):
                self.download()
        self.client.assert_not_called()

    def test_redirect_must_go_to_an_unambiguous_actions_storage_url(self):
        for i, url in enumerate(('', 'http://' + HOST + RESOURCE, 'https://blob.core.windows.net' + RESOURCE,
                                 'https://fixture.blob.core.windows.net.other.test' + RESOURCE,
                                 'https://user@' + HOST + RESOURCE, 'https://@' + HOST + RESOURCE,
                                 'https://' + HOST + ':444' + RESOURCE, 'https://' + HOST + ':' + RESOURCE,
                                 'https://' + HOST + '/\\other' + RESOURCE, '\n' + LOCATION, LOCATION + '#fragment',
                                 LOCATION + ', ' + LOCATION, 'https://[broken' + RESOURCE,
                                 'https://fixture..blob.core.windows.net' + RESOURCE, LOCATION + ' ',
                                 LOCATION.ljust(proof.MAX_LOCATION + 1, 'a'))):
            with self.subTest(case=i):
                self.redirect(headers=[('Location', url)])
                with self.assertRaises(ValueError) as error:
                    self.download()
                self.assertNotIn(PRIVATE, str(error.exception))
        for headers in ([], [('Location', LOCATION), ('lOcAtIoN', LOCATION)]):
            self.redirect(headers=headers)
            with self.assertRaisesRegex(RuntimeError, 'redirect unavailable'):
                self.download()
        for status in (200, 301, 307, 400, 503):
            self.redirect(status=status)
            with self.assertRaisesRegex(RuntimeError, 'redirect unavailable'):
                self.download()
        self.conn.request.assert_not_called()

    def test_redirect_and_cdn_use_stdlib_http11_serialization_without_forwarding_auth(self):
        class Socket:
            def __init__(self, reply):
                self.reply = reply
                self.sent = bytearray()
                self.closed = False

            def sendall(self, data):
                self.sent.extend(data)

            def makefile(self, mode):
                return BytesIO(self.reply)

            def close(self):
                self.closed = True

        api = Socket(response_head([('Location', LOCATION)], 302))
        cdn = Socket(response_head([('Transfer-Encoding', 'chunked')]) + chunks(self.raw))
        sockets = {API_HOST: api, HOST: cdn}

        def connect(conn):
            conn.sock = sockets[conn.host]

        with (patch.object(proof, 'HTTPSConnection', StdHTTPSConnection),
              patch.object(StdHTTPSConnection, 'connect', connect)):
            self.assert_proof()
        self.assertTrue(api.sent.startswith(f'GET {ZIP_PATH} HTTP/1.1\r\nHost: {API_HOST}\r\n'.encode()))
        self.assertIn(f'\r\nAuthorization: {AUTH}\r\n'.encode(), api.sent)
        self.assertEqual(cdn.sent, (f'GET {RESOURCE} HTTP/1.1\r\nHost: {HOST}\r\n'
                                    'Accept-Encoding: identity\r\nConnection: close\r\n\r\n').encode())
        self.assertTrue(api.closed and cdn.closed)

    def test_redirect_requires_explicit_crlf_end_and_bounded_head(self):
        fields = [('Location', LOCATION)]
        head = response_head(fields, 302)
        for name, bad in (
                ('eof after field', head[:-2]), ('eof within field', head[:-4]), ('partial blank', head[:-1]),
                ('bare LF', head.replace(b'\r\n', b'\n')), ('folded field', head[:-2] + b' folded\r\n\r\n'),
                ('nul', head[:-2] + b'X-Fixture: \x00\r\n\r\n'),
                ('line', response_head(fields + [('Large', 'a' * proof.MAX_HEADER_LINE)], 302)),
                ('bytes', response_head(fields + [('Large', 'a' * proof.MAX_LOCATION)] * 4, 302)),
                ('count', response_head(fields + [('Too-Many', '')] * proof.MAX_FIELDS, 302))):
            with self.subTest(case=name), self.assertRaisesRegex(ValueError, 'HTTP (head|header)') as error:
                self.redirect(head=bad)
                try:
                    self.download()
                finally:
                    self.api.read.assert_not_called()
                    self.api.read1.assert_not_called()
                    self.api.close.assert_called_once_with()
            self.assertNotIn(PRIVATE, str(error.exception))
        self.conn.request.assert_not_called()
        # A head exactly at its byte and field limits still has room for CRLF.
        self.redirect(head=head)
        with patch.object(proof, 'MAX_HEAD', len(head)), patch.object(proof, 'MAX_FIELDS', 1):
            self.assert_proof()
        self.assertEqual(self.api.readline.call_args_list, [call(len(head) + 1),
                                                           call(len(head.split(b'\r\n', 1)[1]) + 1), call(3)])

    def test_transport_exceptions_are_redacted_and_not_retried(self):
        for name, get_call in (('api', lambda: self.api_conn.request), ('request', lambda: self.conn.request),
                               ('headers', lambda: self.response.readline), ('body', lambda: self.response.read1)):
            with self.subTest(name=name):
                self.bind(self.raw)
                request = get_call()
                request.reset_mock()
                prior, request.side_effect = request.side_effect, RuntimeError('failed ' + LOCATION)
                try:
                    with self.assertRaises(RuntimeError) as error:
                        self.download()
                finally:
                    request.side_effect = prior
                self.assertNotIn(PRIVATE, str(error.exception))
                self.assertIsNone(error.exception.__cause__)
                self.assertIsNone(error.exception.__context__)
                request.assert_called_once()

    def test_rejects_non_identity_partial_ambiguous_or_redirected_responses(self):
        raw = self.raw
        length = ('Content-Length', str(len(raw)))
        for status, headers in ((206, [length]), (302, [('Location', LOCATION)]), (503, []),
                                (200, [length, ('Content-Encoding', 'gzip')]),
                                (200, [length, ('Content-Encoding', 'identity, identity')]),
                                (200, [length, ('Content-Range', 'bytes 0-5/*')]),
                                (200, []), (200, [('Content-Encoding', 'identity')]),
                                (200, [length, length]), (200, [('Content-Length', '+1')]),
                                (200, [('Content-Length', str(len(raw) + 1))]),
                                (200, [length, ('Transfer-Encoding', 'chunked')]),
                                (200, [length, ('Transfer-Encoding', 'identity')]),
                                (200, [('Transfer-Encoding', 'chunked')] * 2),
                                (200, [('Transfer-Encoding', 'gzip, chunked')]),
                                (200, [('Transfer-Encoding', 'chunk\ted')]),
                                (200, [('Transfer-Encoding', 'chunked \t,')]),
                                (200, [('Transfer-Encoding', 'chunked'), ('Trailer', 'X-Fixture')])):
            with self.subTest(status=status, headers=headers):
                self.bind(raw, headers=headers, status=status)
                with self.assertRaisesRegex(ValueError, 'framing'):
                    self.download()
                self.response.read1.assert_not_called()
                self.response.read.assert_not_called()
        self.bind(raw, headers=[('Transfer-Encoding', 'chunked')], body=chunks(raw), version='1.0')
        with self.assertRaisesRegex(ValueError, 'framing'):
            self.download()
        self.response.read1.assert_not_called()

    def test_complete_bare_chunked_zip_is_bounded_and_matches_the_same_proof(self):
        raw = zip_bytes(method=ZIP_STORED)
        self.bind(raw, headers=[('Transfer-Encoding', '\tChUnKeD\t ')], body=chunks(raw[:9], raw[9:]))
        zip_read_chunk = 1024  # Larger than any ZIP metadata read in this fixture.
        with patch.object(proof, 'CHUNK', zip_read_chunk):
            self.assert_proof()
        self.assertGreater(self.response.read1.call_count, 2)
        self.assertTrue(all(0 < c.args[0] <= zip_read_chunk for c in self.response.read1.call_args_list))
        self.assertEqual(self.response.read.call_args_list, [call(2)] * 3)

    def test_chunked_zip_rejects_bad_framing_and_wrong_size_or_digest_before_parsing(self):
        headers = [('Transfer-Encoding', 'chunked')]
        raw = self.raw
        size = f'{len(raw):x}'.encode()
        prefix = size + b'\r\n' + raw
        cases = (
            (b'', 'chunk size line'), (b'0\r\n\r\n', 'body size'), (b'1' * 17 + b'\r\n', 'chunk size line'),
            (size + b';extension=yes\r\n' + raw, 'chunk size line'), (size + b' \r\n' + raw, 'chunk size line'),
            (prefix[:-1], 'incomplete'), (prefix, 'chunk framing'), (prefix + b'\n\n0\r\n\r\n', 'chunk framing'),
            (prefix + b'\r\n', 'chunk size line'), (prefix + b'\r\n0\r\n', 'chunk framing'),
            (prefix + b'\r\n0\r\nX-Fixture: trailer\r\n\r\n', 'chunk framing'),
            (chunks(raw[:-1]), 'body size'), (chunks(raw + b'x'), 'oversized'),
            (prefix + b'\r\n1\r\nx\r\n0\r\n\r\n', 'oversized'), (chunks(b'0' + raw[1:]), 'SHA-256'),
        )
        for i, (body, reason) in enumerate(cases):
            with self.subTest(case=i), patch.object(proof, '_proof') as parse:
                self.bind(raw, headers=headers, body=body)
                with self.assertRaisesRegex(ValueError, reason):
                    self.download()
                parse.assert_not_called()
                self.response.close.assert_called_once_with()

    def test_nonzero_chunks_consume_work_budget_before_their_payload(self):
        raw = self.raw
        headers = [('Transfer-Encoding', 'chunked')]
        with patch.object(proof, 'CHUNK_ALLOWANCE', 2):
            self.bind(raw, headers=headers, body=chunks(raw[:1], raw[1:]))
            self.assert_proof()
            self.bind(raw, headers=headers, body=chunks(raw[:1], raw[1:2], raw[2:]))
            with patch.object(proof, '_proof') as parse, self.assertRaisesRegex(ValueError, 'too many.*chunks'):
                self.download()
            parse.assert_not_called()
            self.assertEqual(self.response.read1.call_args_list, [call(1), call(1)])

    def test_size_and_sha256_are_verified_before_zip_parse(self):
        for data in (self.raw[:-1], b'0' + self.raw[1:]):
            with self.subTest(size=len(data)), patch.object(proof, '_proof') as parse:
                self.bind(self.raw, body=data)
                with self.assertRaisesRegex(ValueError, 'incomplete|SHA-256'):
                    self.download()
                parse.assert_not_called()

    def test_only_one_bounded_regular_tar_is_allowed_in_the_zip(self):
        link = ZipInfo('artifact.tar')
        link.external_attr = (stat.S_IFLNK | 0o777) << 16
        directory = ZipInfo('artifact.tar')
        directory.external_attr = 0x10
        with self.assertWarns(UserWarning):
            duplicate = zip_bytes(extra=[('artifact.tar', b'other')])
        for raw in (b'not a zip', zip_bytes(name='../artifact.tar'), zip_bytes(name=link),
                    zip_bytes(name=directory), zip_bytes(extra=[('another', b'x')]), duplicate):
            with self.subTest(size=len(raw)):
                self.bind(raw)
                with self.assertRaises(ValueError):
                    self.download()
        self.bind(zip_bytes())
        with patch.object(proof, 'MAX_ARCHIVE', len(tar_bytes()) - 1), self.assertRaisesRegex(ValueError, 'size'):
            self.download()
        raw = bytearray(zip_bytes(method=ZIP_STORED))
        # Valid JSON with different whitespace; the ZIP CRC must still fail.
        raw[raw.index(READER_RAW) + READER_RAW.index(b' ')] = ord('\t')
        self.bind(bytes(raw))
        with self.assertRaisesRegex(ValueError, 'CRC'):
            self.download()

    def test_streaming_zip_descriptors_must_match_the_signalled_width_and_metadata(self):
        for zip64 in (False, True):
            raw = stream_zip(zip64)
            at = raw.rindex(b'PK\x07\x08')
            correct, wrong = ('IQQ', 'III') if zip64 else ('III', 'IQQ')
            values = struct.unpack_from('<' + correct, raw, at + 4)
            descriptor = struct.pack('<' + correct, *values)
            for good in (raw, replace_descriptor(raw, descriptor)):
                with self.subTest(zip64=zip64, signed=good == raw):
                    self.bind(good)
                    self.assert_proof()
            for bad in (zip_field(raw, 'I', at + 4, values[0] ^ 1),
                        replace_descriptor(raw, struct.pack('<' + wrong, *values)),
                        replace_descriptor(raw, b'PK\x07\x08' + struct.pack('<' + wrong, *values))):
                with self.subTest(zip64=zip64, bytes=len(bad)):
                    self.bind(bad)
                    with self.assertRaisesRegex(ValueError, 'data descriptor'):
                        self.download()
            self.bind(zip_field(raw, 'H', 8, ZIP_STORED))
            with self.assertRaisesRegex(ValueError, 'local header'):
                self.download()

    def test_small_but_well_formed_zip64_directory_and_eocd(self):
        raw = full_zip64(b'declared archive comment')
        end = raw.rindex(b'PK\x05\x06')
        self.assertIn(b'PK\x06\x06', raw)
        self.assertIn(b'PK\x06\x07', raw)
        with patch('zipfile.ZIP64_LIMIT', 100):
            streaming64 = stream_zip(True)
        # Different writers leave the legacy values exact or use sentinels.
        for i, good in enumerate((raw, streaming64, zip_field(raw, 'HHII', end + 8, 0xffff, 0xffff, 0xffffffff, 0xffffffff))):
            with self.subTest(case=i):
                with ZipFile(BytesIO(good)) as archive:
                    self.assertEqual(archive.read('artifact.tar'), tar_bytes())
                self.bind(good)
                self.assert_proof()

    def test_zip64_directory_alone_keeps_a_32_bit_descriptor(self):
        raw = stream_zip(False)
        end = raw.rindex(b'PK\x05\x06')
        length, start = struct.unpack_from('<II', raw, end + 12)
        records = (struct.pack('<4sQ2H2I4Q', b'PK\x06\x06', 44, 45, 45, 0, 0, 1, 1, length, start)
                   + struct.pack('<4sIQI', b'PK\x06\x07', 0, end, 1))
        self.bind(raw[:end] + records + raw[end:])
        self.assert_proof()

    def test_zip64_local_extra_must_agree_even_with_a_correct_data_descriptor(self):
        raw = stream_zip(True)
        extra = 30 + len(b'artifact.tar')
        self.assertEqual(struct.unpack_from('<HHQQ', raw, extra), (1, 16, 0, 0))
        for bad, message in (
                (zip_field(raw, 'Q', extra + 4, 3), 'streaming Pages ZIP local header'),
                (zip_field(raw, 'H', extra, 2), 'missing Pages ZIP64 extra'),
                (zip_field(raw, 'H', extra + 2, 8), 'ambiguous Pages ZIP64 extra'),
                (zip_field(raw, 'H', extra + 2, 17), 'truncated Pages ZIP extra'),
                (zip_field(raw, 'I', 18, 0), 'both sizes'),
                (zip_field(raw, 'H', 4, 20), 'ZIP64 local version')):
            with self.subTest(message=message):
                self.bind(bad)
                with self.assertRaisesRegex(ValueError, message):
                    self.download()
        raw = full_zip64()
        self.bind(zip_field(raw, 'Q', extra + 4, 512))
        with self.assertRaisesRegex(ValueError, 'local sizes'):
            self.download()

    def test_zip64_end_records_must_be_coherent_single_disk_and_exactly_positioned(self):
        raw = full_zip64()
        z64, locator, end = (raw.rindex(sig) for sig in (b'PK\x06\x06', b'PK\x06\x07', b'PK\x05\x06'))
        faults = ((end + 4, 'H', 1), (end + 8, 'H', 2), (end + 10, 'H', 0), (end + 12, 'I', 1),
                  (end + 16, 'I', 0), (locator + 4, 'I', 1), (locator + 8, 'Q', z64 - 1),
                  (locator + 16, 'I', 0), (locator + 16, 'I', 2), (z64 + 4, 'Q', 43),
                  (z64 + 14, 'H', 20), (z64 + 16, 'I', 1), (z64 + 20, 'I', 1),
                  (z64 + 24, 'Q', 2), (z64 + 32, 'Q', 0), (z64 + 40, 'Q', 1), (z64 + 48, 'Q', 0))
        for offset, fmt, value in faults:
            with self.subTest(offset=offset):
                self.bind(zip_field(raw, fmt, offset, value))
                with self.assertRaises(ValueError):
                    self.download()

    def test_zip_central_record_must_fill_its_declared_extent(self):
        for raw in (zip_bytes(), full_zip64()):
            central = raw.rindex(b'PK\x01\x02')
            for field, value in ((28, 13), (30, 1), (32, 1), (34, 1)):
                with self.subTest(field=field):
                    self.bind(zip_field(raw, 'H', central + field, value))
                    with self.assertRaises(ValueError):
                        self.download()
        raw = zip_bytes()
        end = raw.rindex(b'PK\x05\x06')
        for field, fmt, value in ((4, 'H', 1), (8, 'H', 2), (10, 'H', 0), (16, 'I', 0)):
            with self.subTest(field=field):
                self.bind(zip_field(raw, fmt, end + field, value))
                with self.assertRaises(ValueError):
                    self.download()

    def test_zip64_central_extra_rejects_missing_duplicate_overlong_or_unmarked_values(self):
        raw = full_zip64()
        central = raw.rindex(b'PK\x01\x02')
        extra = central + 46 + len(b'artifact.tar')
        self.assertEqual(struct.unpack_from('<HH', raw, extra), (1, 16))
        for bad in (zip_field(raw, 'H', extra, 2), zip_field(raw, 'I', central + 20, 10),
                    zip_field(raw, 'H', extra + 2, 15)):
            self.bind(bad)
            with self.assertRaises(ValueError):
                self.download()
        # Properly move the end records when appending bytes to the extra
        # area, so a well-formed ZIP64 fixture tests the extra parser itself.
        z64 = raw.rindex(b'PK\x06\x06')
        self.assertEqual(extra + 20, z64)
        for suffix, message in ((raw[extra:z64], 'ambiguous Pages ZIP64 extra'),
                                (b'\x05\x00\x04', 'truncated Pages ZIP extra')):
            with self.subTest(message=message):
                bad = raw[:z64] + suffix + raw[z64:]
                new_z64 = z64 + len(suffix)
                bad = zip_field(bad, 'H', central + 30, new_z64 - extra)
                bad = zip_field(bad, 'Q', new_z64 + 40, new_z64 - central)
                bad = zip_field(bad, 'Q', new_z64 + 56 + 8, new_z64)
                bad = zip_field(bad, 'I', new_z64 + 56 + 20 + 12, new_z64 - central)
                self.bind(bad)
                with self.assertRaisesRegex(ValueError, message):
                    self.download()

    def test_zip_eocd_allows_a_declared_comment_but_not_prefix_suffix_or_truncated_comment(self):
        for raw in (zip_bytes(comment=b'comment'), full_zip64(b'comment')):
            self.bind(raw)
            self.assert_proof()
            for bad in (raw + b'unclaimed suffix', b'unclaimed prefix' + raw, raw[:-1]):
                with self.subTest(bytes=len(bad)):
                    self.bind(bad)
                    with self.assertRaises(ValueError):
                        self.download()

    def test_deflate_must_end_at_its_declared_uncompressed_size(self):
        tar = tar_bytes()
        raw = bytearray(zip_bytes(tar + bytes(512)))
        central = raw.rindex(b'PK\x01\x02')
        for crc_offset, size_offset in ((14, 22), (central + 16, central + 24)):
            struct.pack_into('<I', raw, crc_offset, crc32(tar))
            struct.pack_into('<I', raw, size_offset, len(tar))
        self.bind(bytes(raw))
        with self.assertRaisesRegex(ValueError, 'exceeds its declared ZIP size'):
            self.download()

    def test_tar_rejects_unsafe_duplicate_link_and_special_entries_anywhere(self):
        special = []
        for kind in (tarfile.SYMTYPE, tarfile.LNKTYPE, tarfile.FIFOTYPE, tarfile.XHDTYPE, tarfile.DIRTYPE):
            entry = tarfile.TarInfo('data' if kind == tarfile.DIRTYPE else 'bad-entry')
            entry.type = kind
            special.append(entry)
        for name in [proof.RELEASE, '.', './data/', '../outside', '/absolute', './data/../bad',
                     './data//bad', './data/./bad', 'C:/unsafe', 'data\\unsafe', 'data/control\n',
                     './' + proof.RECEIPT + '/child', *special]:
            with self.subTest(entry=str(name)):
                self.bind(zip_bytes(tar_bytes(extra=[(name, b'')])))
                with self.assertRaises(ValueError):
                    self.download()

    def test_tar_ancestry_detects_file_parents_in_either_record_order_among_nearby_names(self):
        root = './' + 'a/' * 800 + 'file'
        child = root + '/deep/item'
        siblings = [(root + suffix, b'') for suffix in ('-', '.', '0', 'b/other')]
        for names in ((root, child), (child, root)):
            with self.subTest(parent_first=names[0] == root):
                self.bind(zip_bytes(tar_bytes(extra=siblings + [(name, b'') for name in names])))
                with self.assertRaisesRegex(ValueError, 'file is also a parent directory'):
                    self.download()
        directory = tarfile.TarInfo(root)
        directory.type = tarfile.DIRTYPE
        for parent in ([], [(directory, b'')]):
            self.bind(zip_bytes(tar_bytes(extra=siblings + [(child, b'')] + parent)))
            self.assert_proof()

    def test_gnu_tar_from_dot_has_the_four_exact_paths_readable_by_search_export(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'data').mkdir()
            for path, raw in REQUIRED:
                (root / path).write_bytes(raw)
            (root / ('文' * 40)).write_bytes(b'GNU LongLink fixture')
            result = run(['tar', '--format=gnu', '--dereference', '--hard-dereference', '-C', temp, '-cf', '-', '.'],
                         check=True, capture_output=True, timeout=10)
        with tarfile.open(fileobj=BytesIO(result.stdout), mode='r:') as tar:
            for path, raw in REQUIRED:
                # Search pages_release export uses this exact spelling.
                with tar.extractfile(tar.getmember('./' + path)) as stream:
                    self.assertEqual(stream.read(), raw)
        self.bind(zip_bytes(result.stdout))
        self.assert_proof()

    def test_only_proof_members_need_exact_dot_slash_prefix(self):
        for name, raw in REQUIRED:
            with self.subTest(name=name):
                rest = [(path, data) for path, data in REQUIRED if path != name]
                tar = tar_bytes(contents=rest, extra=[(name, raw)])
                with tarfile.open(fileobj=BytesIO(tar), mode='r:') as archive:
                    with self.assertRaises(KeyError):
                        archive.getmember('./' + name)
                self.bind(zip_bytes(tar))
                with self.assertRaisesRegex(ValueError, 'proof member name'):
                    self.download()
        self.bind(zip_bytes(tar_bytes(extra=[('unrelated.txt', b'not an exported member')])))
        self.assert_proof()

    def test_manifest_must_be_a_nonempty_regular_file_with_bounded_exact_bytes(self):
        for name, _ in REQUIRED:
            with self.subTest(missing=name):
                self.bind(zip_bytes(tar_bytes(contents=[(n, data) for n, data in REQUIRED if n != name])))
                with self.assertRaisesRegex(ValueError, 'missing'):
                    self.download()
        rest = [(n, data) for n, data in REQUIRED if n != proof.MANIFEST]
        directory = tarfile.TarInfo('./' + proof.MANIFEST)
        directory.type = tarfile.DIRTYPE
        for extra in ([(directory, b'')], [('./' + proof.MANIFEST, b'')],
                      [('./' + proof.MANIFEST, MANIFEST_RAW.ljust(1024**2 + 1, b' '))]):
            with self.subTest(size=len(extra[0][1])):
                self.bind(zip_bytes(tar_bytes(contents=rest, extra=extra)))
                with self.assertRaisesRegex(ValueError, 'manifest size or type'):
                    self.download()
        padded = MANIFEST_RAW.ljust(1024**2, b' ')
        self.bind(zip_bytes(tar_bytes(contents=rest + [(proof.MANIFEST, padded)])))
        self.assertEqual(self.download()['manifest_sha256'], sha256(padded).hexdigest())
        self.assertNotEqual(sha256(padded).digest(), sha256(MANIFEST_RAW).digest())

    def test_tar_rejects_truncation_bad_headers_and_hidden_trailing_records(self):
        raw = tar_bytes()
        last_record = ((raw.index(MANIFEST_RAW) + len(MANIFEST_RAW) + 511) // 512) * 512
        for tar in (raw[:last_record], raw[:last_record + 512], raw[:-1],
                    raw[:last_record] + b'x' * 512 + raw[last_record + 512:], raw + raw):
            with self.subTest(size=len(tar)):
                self.bind(zip_bytes(tar))
                with self.assertRaises(ValueError):
                    self.download()

    def test_receipts_are_strict_objects_and_packed_sidecar_hash_matches(self):
        for name, value in ((proof.RELEASE, b'[]'), (proof.RELEASE, b'{"x":1,"x":2}'),
                            (proof.RELEASE, b'{"x":{"v":NaN}}'), (proof.RELEASE, b'{"x":1e999}'),
                            (proof.RELEASE, b'{"x":"\xff"}'), (proof.RELEASE, '{"x":1}'.encode('utf-16')),
                            (proof.RELEASE, rb'{"x":["\udc00"]}'), (proof.RELEASE, rb'{"\ud800":1}'),
                            (proof.RECEIPT, READER_RAW.rstrip()[:-1] + rb', "x":"\ud800"}'),
                            (proof.RECEIPT, b'{"sidecar_sha256":true}'),
                            (proof.RECEIPT, b'{"sidecar_sha256":"' + b'0' * 64 + b'"}'),
                            (proof.RECEIPT, b' ' * (16 * 1024 + 1)), (proof.SIDECAR, PACKED + b'x'), (proof.SIDECAR, b'')):
            with self.subTest(name=name, length=len(value)):
                self.bind(zip_bytes(tar_bytes(contents=(dict(REQUIRED) | {name: value}).items())))
                with self.assertRaises(ValueError):
                    self.download()
        # The cap is inclusive, and whitespace in the receipt contributes to its digest.
        padded = RELEASE_RAW.ljust(16 * 1024, b' ')
        self.bind(zip_bytes(tar_bytes(contents=(dict(REQUIRED) | {proof.RELEASE: padded}).items())))
        result = self.download()
        self.assertEqual(result['release'], RELEASE_OBJECT)
        self.assertEqual(result['release_sha256'], sha256(padded).hexdigest())
        self.bind(zip_bytes())
        with patch.object(proof, 'MAX_SIDECAR', len(PACKED) - 1), self.assertRaisesRegex(ValueError, 'sidecar size'):
            self.download()

    def test_lease_can_end_after_redirect_during_body_or_during_tar_scan(self):
        lease = TimeoutError('lease ended')

        def close_api():
            self.before.side_effect = lease

        with patch.object(self.api_conn, 'close', side_effect=close_api), self.assertRaisesRegex(TimeoutError, 'lease ended'):
            self.download()
        self.conn.request.assert_not_called()

        def last_block(n):
            self.before.side_effect = lease
            return self.raw[:n]

        self.before.side_effect = None
        self.response.read1.side_effect = last_block
        with patch.object(proof, '_proof') as parse, self.assertRaisesRegex(TimeoutError, 'lease ended'):
            self.download()
        parse.assert_not_called()
        self.response.read1.assert_called_once()

        self.before.side_effect = None
        self.bind(self.raw)
        parse_header = tarfile.TarInfo.frombuf

        def last_header(*args):
            self.before.side_effect = lease
            return parse_header(*args)

        with patch.object(tarfile.TarInfo, 'frombuf', side_effect=last_header), self.assertRaisesRegex(TimeoutError, 'lease ended'):
            self.download()

    def test_lease_can_end_after_tar_proof_before_return(self):
        parse = proof._proof

        def expire_after_parse(*args):
            result = parse(*args)
            self.before.side_effect = TimeoutError('lease ended')
            return result

        with patch.object(proof, '_proof', side_effect=expire_after_parse), self.assertRaisesRegex(TimeoutError, 'lease ended'):
            self.download()
