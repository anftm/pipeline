"""Read back the immutable ZIP from an admitted Search Pages first attempt.

The caller binds run_id and the unique prepare upload step to its admitted
job, rechecks the run attempt, and compares the returned receipts with its
release pins. This module neither discovers runs nor falls back to live Pages;
its proof is of artifact bytes, not the ancestry of a Pages deployment.
"""
from contextlib import contextmanager
from datetime import datetime
from hashlib import sha256
from http.client import HTTPSConnection
from itertools import pairwise
import re
import ssl
import stat
import struct
import tarfile
from tempfile import SpooledTemporaryFile
from urllib.parse import urlencode, urlsplit
from zipfile import BadZipFile, ZIP_DEFLATED, ZIP_STORED, ZipFile
import zlib

from requests import Request

from . import reader_pages_release as pages
from .reader_web_exact_plan import _json as _strict_json

UPLOAD_STEP = 'Upload artifact'  # prepare / upload in Search's static.yml
REPO_ID = 1262238802
MAX_ARCHIVE = 1024**3  # Same ZIP and expanded TAR bound as Search.
MAX_METADATA = 2 * 1024**2
MAX_MANIFEST = 1024**2
MAX_RECEIPT = 16 * 1024
MAX_SIDECAR = 64 * 1024**2
CHUNK = 256 * 1024
SPOOL = 4 * 1024**2
MAX_LOCATION = 16 * 1024
MAX_HEADER_LINE = MAX_LOCATION + 32
MAX_HEAD = 64 * 1024
MAX_FIELDS = 100
CHUNK_ALLOWANCE = 4096
API_HOST = 'api.github.com'
API_ROOT = '/repos/' + pages.REPO
GET_HEADERS = {'Accept-Encoding': 'identity', 'Connection': 'close'}
CA_FILE = '/etc/ssl/certs/ca-certificates.crt'
HTTP_STATUS = re.compile(rb'HTTP/1\.([01]) ([1-5][0-9]{2}) [\t -~\x80-\xff]*')
HTTP_FIELD = re.compile(rb"([!#$%&'*+.^_`|~0-9A-Za-z-]+):([\t -~\x80-\xff]*)")
CHUNK_LINE = re.compile(rb'[0-9a-fA-F]{1,16}\r\n')
SURROGATE = re.compile(r'[\ud800-\udfff]')
# Same Actions storage suffixes as reader_format_daily.GitHub.download_artifact.
CDN_SUFFIXES = ('.blob.core.windows.net', '.actions.githubusercontent.com')
RELEASE = 'data/pages_release_receipt.json'
RECEIPT = 'data/reader_v3_receipt.json'
SIDECAR = 'data/reader_assets.json.gz'
MANIFEST = 'data/generation-manifest.json'
TAR_NAME = b'artifact.tar'
LOCAL_HEADER = struct.Struct('<4s5H3I2H')
CENTRAL_HEADER = struct.Struct('<4s6H3I5H2I')
EOCD = struct.Struct('<4s4H2IH')
EOCD64 = struct.Struct('<4sQ2H2I4Q')
LOCATOR64 = struct.Struct('<4sIQI')
U16, U32 = 0xffff, 0xffffffff
METADATA_FAILURE = 'Pages artifact metadata read failed'
REDIRECT_FAILURE = 'Pages artifact ZIP redirect unavailable'
CDN_FAILURE = 'Pages artifact CDN read failed'


def _positive(value):
    return type(value) is int and value > 0


def _utc(value):
    if not isinstance(value, str) or not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z', value):
        raise ValueError('Pages artifact times must be UTC at second precision')
    datetime.fromisoformat(value)  # Reject impossible dates; canonical strings sort chronologically.
    return value


def _upload(run_id, code_sha, step):
    if not _positive(run_id) or not isinstance(step, dict) or (
            step.get('name'), step.get('status'), step.get('conclusion')) != (UPLOAD_STEP, 'completed', 'success'):
        raise ValueError('Pages artifact requires the admitted successful prepare upload step')
    pages.hex_id(code_sha, 40)
    start, end = (_utc(step.get(key)) for key in ('started_at', 'completed_at'))
    if start > end:
        raise ValueError('inverted Pages artifact upload interval')
    return start, end


def _checked(before, read, *args, **kwargs):
    before()
    try:
        return read(*args, **kwargs)
    finally:
        before()


def _redacted(read, *args, failure, **kwargs):
    try:
        return read(*args, **kwargs)
    except Exception:
        pass
    # Some transport errors contain the signed URL; discard even their context.
    raise RuntimeError(failure)


def _api_headers(session, target):
    if session.trust_env is not False:
        raise ValueError('Pages artifact requires the no-environment API session')
    url = f'https://{API_HOST}{target}'
    # Retain the caller's prepared API credentials, not its transport stack.
    request = session.prepare_request(Request('GET', url, headers=GET_HEADERS.copy()))
    if (request.url != url or request.method != 'GET' or request.body is not None
            or any(name in request.headers for name in ('Host', 'Content-Length', 'Transfer-Encoding'))
            or any(request.headers.get(name) != value for name, value in GET_HEADERS.items())):
        raise ValueError('unexpected Pages artifact request')
    return request.headers


def _tls():
    # Use the operator Linux CA bundle directly, without SSLKEYLOGFILE
    # or CA bundle overrides from the environment.
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_verify_locations(cafile=CA_FILE)
    context.set_alpn_protocols(['http/1.1'])
    return context


def _head(readline):
    remaining = MAX_HEAD

    def line():
        nonlocal remaining
        limit = min(MAX_HEADER_LINE, remaining)
        raw = readline(limit + 1)
        if len(raw) > limit:
            raise ValueError('Pages artifact HTTP head exceeds bound')
        if not raw.endswith(b'\r\n'):
            raise ValueError('incomplete Pages artifact HTTP head')
        remaining -= len(raw)
        return raw[:-2]

    status = HTTP_STATUS.fullmatch(line())
    if status is None:
        raise ValueError('invalid Pages artifact HTTP status line')
    headers = {}
    for i in range(MAX_FIELDS + 1):
        raw = line()
        if not raw:  # The explicit CRLF, never EOF.
            return status[1], int(status[2]), headers
        if i == MAX_FIELDS:
            raise ValueError('Pages artifact HTTP head exceeds field bound')
        field = HTTP_FIELD.fullmatch(raw)
        if field is None:
            raise ValueError('invalid Pages artifact HTTP header field')
        name, value = field.groups()
        headers.setdefault(name.lower(), []).append(value.lstrip(b' \t'))


@contextmanager
def _response(host, target, headers, timeout, before, *, failure):
    def checked(call, *args, **kwargs):
        return _checked(before, _redacted, call, *args, failure=failure, **kwargs)

    context = checked(_tls)
    conn = _redacted(HTTPSConnection, host, timeout=timeout, context=context, failure=failure)
    try:
        conn.set_debuglevel(0)
        checked(conn.request, 'GET', target, headers=headers)
        # Do not let an HTTP parser accept EOF for the final blank line,
        # normalize framing fields, or drain a redirect to build a next request.
        stream = _redacted(conn.sock.makefile, 'rb', failure=failure)
        try:
            yield stream, *_head(lambda n: checked(stream.readline, n))
        finally:
            _redacted(stream.close, failure=failure)
    finally:
        _redacted(conn.close, failure=failure)


def _api_get(session, path, timeout, before, *, failure):
    target = API_ROOT + path
    headers = _checked(before, _redacted, _api_headers, session, target, failure=failure)
    return _response(API_HOST, target, headers, timeout, before, failure=failure)


def _body(stream, version, headers, limit, before, *, label, failure, exact=False):
    encoding = [v.strip(b' \t').lower() for v in headers.get(b'content-encoding', [])]
    lengths = headers.get(b'content-length', [])
    transfer = [v.rstrip(b' \t').lower() for v in headers.get(b'transfer-encoding', [])]
    invalid = f'invalid Pages artifact {label} framing or size'
    if encoding not in ([], [b'identity']) or b'content-range' in headers or b'trailer' in headers:
        raise ValueError(invalid)

    def read(call, n):
        return _checked(before, _redacted, call, n, failure=failure)

    def blocks(size):
        while size:
            n = min(CHUNK, size)
            block = read(stream.read1, n)
            if not block:
                raise ValueError(f'incomplete Pages artifact {label} body or chunk')
            if len(block) > n:
                raise ValueError(f'oversized Pages artifact {label} body read')
            size -= len(block)
            yield block

    if not transfer:
        if len(lengths) != 1 or not re.fullmatch(rb'[0-9]{1,10}', length := lengths[0].rstrip(b' \t')):
            raise ValueError(invalid)
        size = int(length)
        if not 0 < size <= limit or (exact and size != limit):
            raise ValueError(invalid)
        yield from blocks(size)
        return

    if version != b'1' or transfer != [b'chunked'] or lengths:
        raise ValueError(invalid)
    # Bound framing work as well as payload bytes. Allow 8 KiB chunks
    # throughout the bound, plus slack for smaller chunks.
    max_chunks = CHUNK_ALLOWANCE + limit // (8 * 1024)
    received = 0
    for i in range(max_chunks + 1):
        line = read(stream.readline, 18)
        if not CHUNK_LINE.fullmatch(line):
            raise ValueError(f'invalid Pages artifact {label} chunk size line')
        size = int(line, 16)
        if size > limit - received:
            raise ValueError(f'oversized Pages artifact {label} chunk')
        if size and i == max_chunks:
            raise ValueError(f'too many Pages artifact {label} chunks')
        yield from blocks(size)
        if read(stream.read, 2) != b'\r\n':
            raise ValueError(f'incomplete Pages artifact {label} chunk framing')
        if size == 0:
            if not received or (exact and received != limit):
                raise ValueError(f'Pages artifact {label} chunked body size differs from expected size')
            return
        received += size


def _json(raw, label):
    obj = _strict_json(raw, label)
    pending = [obj]
    while pending:
        value = pending.pop()
        if isinstance(value, str) and SURROGATE.search(value):
            raise ValueError(f'invalid {label} JSON')
        if isinstance(value, list):
            pending.extend(value)
        elif isinstance(value, dict):
            pending.extend(value)
            pending.extend(value.values())
    return obj


def _get_json(session, path, before, *, params=None):
    path += '?' + urlencode(params) if params else ''
    raw = bytearray()
    with _api_get(session, path, 20, before, failure=METADATA_FAILURE) as (stream, version, status, headers):
        if status != 200:
            raise RuntimeError('Pages artifact metadata response unavailable')
        for block in _body(stream, version, headers, MAX_METADATA, before, label='metadata', failure=METADATA_FAILURE):
            raw.extend(block)
        # Any Link makes the one-page inventory unconfirmed.
        more = b'link' in headers
    return _checked(before, _json, raw, 'artifact metadata'), more


def _size(value):
    if not _positive(value) or value > MAX_ARCHIVE:
        raise ValueError('invalid Pages artifact size')
    return value


def _seal(row, run_id, code_sha, interval, artifact_id, *, listing=False):
    if (not isinstance(row, dict) or not _positive(row.get('id')) or row['id'] != artifact_id
            or row.get('name') != f'github-pages-{run_id}-1' or row.get('expired') is not False):
        raise ValueError('Pages artifact identity, name or expiration differs from the admitted upload')
    # The run-scoped list can omit workflow_run; the detail must document it.
    origin = row.get('workflow_run')
    if not listing or origin is not None:
        expected = {'id': run_id, 'repository_id': REPO_ID, 'head_repository_id': REPO_ID,
                    'head_branch': 'main', 'head_sha': code_sha}
        if not isinstance(origin, dict) or any(
                type(origin.get(key)) is not type(value) or origin[key] != value for key, value in expected.items()):
            raise ValueError('Pages artifact does not bind the exact run, repositories, branch and SHA')
    created = _utc(row.get('created_at'))
    if not interval[0] <= created <= interval[1]:
        raise ValueError('Pages artifact was not created during the admitted upload step')
    digest = row.get('digest')
    if not isinstance(digest, str) or not digest.startswith('sha256:'):
        raise ValueError('invalid Pages artifact digest')
    return {'id': artifact_id, 'sha256': pages.hex_id(digest[7:], 64), 'bytes': _size(row.get('size_in_bytes')),
            'created_at': created}


def _detail(session, run_id, code_sha, interval, artifact_id, before):
    if not _positive(artifact_id):
        raise ValueError('invalid Pages artifact ID')
    row, more = _get_json(session, f'/actions/artifacts/{artifact_id}', before)
    if more is not False:
        raise ValueError('unexpected Pages artifact detail pagination')
    return _seal(row, run_id, code_sha, interval, artifact_id)


def detail(session, run_id, code_sha, upload_step, artifact_id, *, before):
    """Re-read and validate a previously selected artifact ID (no listing)."""
    return _detail(session, run_id, code_sha, _upload(run_id, code_sha, upload_step), artifact_id, before)


def select(session, run_id, code_sha, upload_step, *, before):
    """Require one exact first-attempt artifact in a complete listing and its detail."""
    interval = _upload(run_id, code_sha, upload_step)
    body, more = _get_json(session, f'/actions/runs/{run_id}/artifacts', before, params={'per_page': 100})
    rows = body.get('artifacts') if isinstance(body, dict) else None
    if (more is not False or not isinstance(rows, list) or type(body.get('total_count')) is not int
            or body['total_count'] != len(rows) or len(rows) > 100):
        raise ValueError('incomplete Pages artifact inventory')
    ids, matches = set(), []
    name = f'github-pages-{run_id}-1'
    for row in rows:
        if (not isinstance(row, dict) or not _positive(row.get('id')) or row['id'] in ids
                or not isinstance(row.get('name'), str) or not row['name']):
            raise ValueError('invalid or duplicate Pages artifact inventory row')
        ids.add(row['id'])
        if row['name'] == name:
            matches.append(row)
    if len(matches) != 1:
        raise ValueError('expected one uniquely named first-attempt Pages artifact')
    listed, = matches
    artifact_id = listed['id']
    expected = _seal(listed, run_id, code_sha, interval, artifact_id, listing=True)
    actual = _detail(session, run_id, code_sha, interval, artifact_id, before)
    if actual != expected:
        raise ValueError('Pages artifact listing and detail differ')
    return actual


def _redirect(session, artifact_id, before):
    path = f'/actions/artifacts/{artifact_id}/zip'
    with _api_get(session, path, 30, before, failure=REDIRECT_FAILURE) as (_, _, status, headers):
        # The complete head is the only evidence needed from this connection.
        locations = headers.get(b'location', [])
        if status == 302 and len(locations) == 1:
            return locations[0].decode('latin-1')
    raise RuntimeError(REDIRECT_FAILURE)


def _cdn(location):
    if (isinstance(location, str) and 0 < len(location) <= MAX_LOCATION
            and re.fullmatch(r'[!-~]+', location) and not any(c in location for c in '\\#,')):
        try:
            url = urlsplit(location)
        except ValueError:
            url = None
        if url is not None and (host := url.hostname) and (
                url.scheme == 'https' and url.netloc.lower() in (host, host + ':443')
                and host.endswith(CDN_SUFFIXES) and len(host) <= 253
                and all(re.fullmatch(r'[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?', label) for label in host.split('.'))
                and url.path.startswith('/') and not url.path.startswith('//')):
            return host, url.path + ('?' + url.query if '?' in location else '')
    raise ValueError('unapproved Pages artifact CDN redirect')


def _fetch_zip(host, resource, out, size, digest, before):
    body = sha256()
    # Start a new connection without any of the prepared API headers.
    with _response(host, resource, GET_HEADERS, 30, before, failure=CDN_FAILURE) as (stream, version, status, headers):
        if status != 200:
            raise ValueError('invalid Pages artifact CDN response framing or size')
        # Bytes outside the complete frame are not ZIP bytes; never read to EOF.
        for block in _body(stream, version, headers, size, before, label='ZIP', failure=CDN_FAILURE, exact=True):
            out.write(block)
            body.update(block)
    before()
    if body.hexdigest() != digest:
        raise ValueError('Pages artifact ZIP SHA-256 differs from metadata')


class _ZipReads:
    """Prevent ZipFile from allocating a large untrusted central directory."""

    def __init__(self, stream, size, before):
        self.stream, self.size, self.before = stream, size, before
        self.seek, self.tell, self.seekable = stream.seek, stream.tell, stream.seekable

    def read(self, n=-1):
        if n < 0:
            n = max(0, self.size - self.tell())
        # One central entry including maximum filename, extra and comment
        # lengths, or the end-of-directory search, fits in this bound.
        if n > CHUNK:
            raise ValueError('oversized Pages ZIP metadata read')
        return _checked(self.before, self.stream.read, n)


def _read_exact(stream, size, before, *, label='TAR'):
    raw = _checked(before, stream.read, size)
    if len(raw) != size:
        raise ValueError(f'truncated Pages {label}')
    return raw


def _zip64(extra, values, types):
    # ZIP64 extra values appear once, in spec order, only for sentinel
    # fields. Disk number widens from 16 to 32 bits; the others to 64.
    # Walk the whole extra area, including fields after ZIP64.
    needed = [i for i, (value, kind) in enumerate(zip(values, types)) if value == (U16 if kind == 'I' else U32)]
    fmt = struct.Struct('<' + ''.join(types[i] for i in needed))
    offset, found = 0, False
    while offset < len(extra):
        if len(extra) - offset < 4:
            raise ValueError('truncated Pages ZIP extra field')
        kind, length = struct.unpack_from('<HH', extra, offset)
        offset += 4
        if length > len(extra) - offset:
            raise ValueError('truncated Pages ZIP extra field')
        if kind == 1:
            if found or not needed or length != fmt.size:
                raise ValueError('ambiguous Pages ZIP64 extra field')
            for i, value in zip(needed, fmt.unpack_from(extra, offset)):
                values[i] = value
            found = True
        offset += length
    if needed and not found:
        raise ValueError('missing Pages ZIP64 extra field')
    return found


def _zip_directory(raw, size, archive, member, read):
    # ZipFile may infer offsets, ignore legacy values shadowed by ZIP64, or
    # tolerate suffix data. Independently prove the physical record layout.
    offset = size - EOCD.size - len(archive.comment)
    raw.seek(offset)
    sig, disk, start_disk, count, total, length, start, comment = EOCD.unpack(read(EOCD.size))
    if sig != b'PK\x05\x06' or comment != len(archive.comment):
        raise ValueError('invalid Pages ZIP end record or suffix')
    end = offset
    actual = (disk, start_disk, count, total, length, start)
    if offset >= LOCATOR64.size:
        raw.seek(offset - LOCATOR64.size)
        sig, zip_disk, z64, disks = LOCATOR64.unpack(read(LOCATOR64.size))
        if sig == b'PK\x06\x07':
            end = offset - LOCATOR64.size - EOCD64.size
            if end < 0 or z64 != end or zip_disk != 0 or disks != 1:
                raise ValueError('invalid Pages ZIP64 end locator')
            raw.seek(end)
            sig, recsize, _, version, *resolved = EOCD64.unpack(read(EOCD64.size))
            # The single-disk Pages layout has no ZIP64 extensible sector.
            if sig != b'PK\x06\x06' or recsize != EOCD64.size - 12 or not 45 <= version <= 63:
                raise ValueError('invalid Pages ZIP64 end record')
            if any(a != b and a != sentinel for a, b, sentinel in zip(actual, resolved, (U16,) * 4 + (U32,) * 2)):
                raise ValueError('contradictory Pages ZIP and ZIP64 end records')
            actual = resolved
    disk, start_disk, count, total, length, start = actual
    if ((disk, start_disk, count, total) != (0, 0, 1, 1) or start != archive.start_dir
            or start + length != end or length < CENTRAL_HEADER.size + len(TAR_NAME)):
        raise ValueError('invalid Pages ZIP central directory layout or count')
    raw.seek(start)
    (sig, _, version, _, _, time, date, _, packed, expanded, name_len, extra_len, comment_len, disk,
     _, _, local_offset) = CENTRAL_HEADER.unpack(read(CENTRAL_HEADER.size))
    if (sig != b'PK\x01\x02' or CENTRAL_HEADER.size + name_len + extra_len + comment_len != length
            or name_len != len(TAR_NAME) or read(name_len) != TAR_NAME):
        raise ValueError('invalid Pages ZIP central directory entry boundary or name')
    sizes64 = U32 in (packed, expanded)
    values = [expanded, packed, local_offset, disk]
    zip64 = _zip64(read(extra_len), values, 'QQQI')
    if (values != [member.file_size, member.compress_size, 0, 0] or not (45 if zip64 else 10) <= version <= 63):
        raise ValueError('invalid Pages ZIP central directory metadata')
    return version, time, date, sizes64


def _zip_data(raw, member, central_offset, central, read):
    """Check that the only local entry and its descriptor fill the ZIP body."""
    raw.seek(0)
    sig, version, flags, method, time, date, crc, packed, expanded, name_len, extra_len = (
        LOCAL_HEADER.unpack(read(LOCAL_HEADER.size)))
    central_version, central_time, central_date, central_sizes64 = central
    if (sig != b'PK\x03\x04' or flags != member.flag_bits or method != member.compress_type
            or (time, date) != (central_time, central_date) or not 10 <= version <= central_version
            or name_len != len(TAR_NAME) or read(name_len) != TAR_NAME):
        raise ValueError('invalid Pages ZIP local header')
    if (expanded == U32) != (packed == U32):
        raise ValueError('Pages ZIP64 local header must encode both sizes')
    sizes = [expanded, packed]
    local64 = _zip64(read(extra_len), sizes, 'QQ')
    if local64 and version < 45:
        raise ValueError('invalid Pages ZIP64 local version')
    start = raw.tell()
    end = start + member.compress_size
    if flags & 8:  # Streaming ZIP: CRC and sizes follow the compressed stream.
        if crc not in (0, member.CRC) or any(a not in (0, b) for a, b in zip(sizes, (member.file_size, member.compress_size))):
            raise ValueError('inconsistent streaming Pages ZIP local header')
        # A ZIP64 directory alone does not widen an ordinary member's descriptor.
        fmt = '<IQQ' if local64 or central_sizes64 else '<III'
        expected = struct.pack(fmt, member.CRC, member.compress_size, member.file_size)
        length = central_offset - end
        if length not in (len(expected), len(expected) + 4):
            raise ValueError('invalid Pages ZIP data descriptor length')
        raw.seek(end)
        if read(length) not in (expected, b'PK\x07\x08' + expected):
            raise ValueError('invalid Pages ZIP data descriptor')
    else:
        if end != central_offset or crc != member.CRC:
            raise ValueError('invalid Pages ZIP entry boundary or CRC')
        if sizes != [member.file_size, member.compress_size]:
            raise ValueError('invalid Pages ZIP local sizes')
    raw.seek(start)


def _tar_blocks(raw, member, before):
    # ZipExtFile stops at the declared size. Verify the actual compressed
    # stream also ends there instead of silently truncating excess expansion.
    decoder = zlib.decompressobj(-zlib.MAX_WBITS) if member.compress_type == ZIP_DEFLATED else None
    remaining, expanded, crc = member.compress_size, 0, 0
    while remaining:
        data = _read_exact(raw, min(CHUNK, remaining), before, label='ZIP')
        remaining -= len(data)
        while True:
            if decoder is None:
                block, data = data, b''
            else:
                block = _checked(before, decoder.decompress, data, CHUNK)
                if decoder.unused_data:
                    raise ValueError('trailing data inside Pages ZIP compressed entry')
                data = decoder.unconsumed_tail
            expanded += len(block)
            if expanded > member.file_size:
                raise ValueError('Pages TAR exceeds its declared ZIP size')
            if block:
                crc = zlib.crc32(block, crc)
                yield block
            if not data and (decoder is None or decoder.eof or len(block) < CHUNK):
                break
    if (decoder is not None and not decoder.eof) or (expanded, crc) != (member.file_size, member.CRC):
        raise ValueError('invalid Pages ZIP expanded size, CRC or compressed ending')


class _TarStream:
    def __init__(self, blocks):
        self.blocks, self.chunk, self.offset = blocks, memoryview(b''), 0

    def tell(self):
        return self.offset

    def read(self, size):
        raw = bytearray()
        while len(raw) < size:
            if not self.chunk:
                self.chunk = memoryview(next(self.blocks, b''))
                if not self.chunk:
                    break
            take = min(size - len(raw), len(self.chunk))
            raw.extend(self.chunk[:take])
            self.chunk = self.chunk[take:]
        self.offset += len(raw)
        return bytes(raw)


def _zeros(raw):
    if raw.strip(b'\0'):
        raise ValueError('invalid Pages TAR padding or end marker')


def _tar_name(name, directory):
    if directory:
        name = name.removesuffix('/')
        if name == '.':  # GNU tar's optional root directory.
            return name
    name = name.removeprefix('./')
    if (re.search(r'[\\:\x00-\x1f\x7f\ud800-\udfff]', name)
            or any(part in ('', '.', '..') for part in name.split('/'))):
        raise ValueError('unsafe Pages TAR name')
    return name


def _tar_proof(stream, size, before):
    # Read physical TAR records rather than extracting or using getmembers().
    # GNU long-name records are supported; links, PAX overrides, sparse data,
    # and other special entries are not part of this upload.
    end = bytes(tarfile.BLOCKSIZE)
    seen, receipts = {}, {}
    hashed = {SIDECAR: (MAX_SIDECAR, 'packed sidecar', sha256()),
              MANIFEST: (MAX_MANIFEST, 'Search manifest', sha256())}
    long_name = None
    name_budget = 8 * 1024**2
    while True:
        header = _read_exact(stream, len(end), before)
        if header == end:
            if long_name is not None or size - stream.tell() < len(end):
                raise ValueError('incomplete Pages TAR end marker')
            while stream.tell() < size:
                _zeros(_read_exact(stream, min(CHUNK, size - stream.tell()), before))
            break
        magic = header[257:265]
        if magic not in (tarfile.GNU_MAGIC, tarfile.POSIX_MAGIC, b'\0' * 8):
            raise ValueError('invalid Pages TAR header format')
        info = tarfile.TarInfo.frombuf(header, 'utf-8', 'surrogateescape')
        length = info.size
        padding = -length % len(end)
        names = (header[:100], header[157:257])
        if magic == tarfile.POSIX_MAGIC:
            names += (header[345:500],)  # ustar path prefix
        if (length < 0 or length + padding > size - stream.tell() or info.linkname
                or any(field.partition(b'\0')[2].strip(b'\0') for field in names)):
            raise ValueError('invalid Pages TAR member')
        if info.type == tarfile.GNUTYPE_LONGNAME:
            if long_name is not None or info.name != '././@LongLink' or not 1 < length <= 4096:
                raise ValueError('invalid Pages TAR long name')
            raw = _read_exact(stream, length, before)
            if not raw.endswith(b'\0') or b'\0' in raw[:-1]:
                raise ValueError('invalid Pages TAR long name')
            long_name = raw[:-1].decode('utf-8')
        else:
            directory = info.type == tarfile.DIRTYPE
            if (info.type not in (tarfile.DIRTYPE, tarfile.REGTYPE, tarfile.AREGTYPE)
                    or directory and (length or header[:100].split(b'\0', 1)[0].endswith(b'//'))):
                raise ValueError('invalid Pages TAR member type or size')
            stored_name = info.name if long_name is None else long_name
            name = _tar_name(stored_name, directory)
            long_name = None
            name_budget -= len(name)
            if name in seen or len(seen) >= 100_000 or name_budget < 0:
                raise ValueError('duplicate or too many Pages TAR entries')
            seen[name] = directory
            if (name in (RELEASE, RECEIPT) or name in hashed) and stored_name != './' + name:
                # Search's deploy export uses exact './data/...' lookups,
                # unlike its tree fingerprint. Use the same GNU path
                # spelling for all four proof members, not the rest of the TAR.
                raise ValueError('invalid Pages TAR proof member name')
            if name in (RELEASE, RECEIPT):
                if directory or not 0 < length <= MAX_RECEIPT:
                    raise ValueError('invalid Pages TAR receipt size or type')
                receipts[name] = _read_exact(stream, length, before)
            else:
                digest = None
                if name in hashed:
                    cap, label, digest = hashed[name]
                    if directory or not 0 < length <= cap:
                        raise ValueError(f'invalid Pages TAR {label} size or type')
                while length:
                    block = _read_exact(stream, min(CHUNK, length), before)
                    if digest is not None:
                        digest.update(block)
                    length -= len(block)
        if padding:
            _zeros(_read_exact(stream, padding, before))
    # In this order every subtree immediately follows its parent, even
    # with siblings such as 'file-' and 'file.'. No repeated prefix walks.
    ordered = _checked(before, sorted, seen, key=lambda name: name + '/')
    for name, following in pairwise(ordered):
        before()
        if seen[name] is False and following.startswith(name + '/'):
            raise ValueError('Pages TAR file is also a parent directory')
    if receipts.keys() != {RELEASE, RECEIPT} or not hashed.keys() <= seen.keys():
        raise ValueError('missing Pages TAR receipts, Search manifest or packed sidecar')
    release = _json(receipts[RELEASE], 'artifact Pages release receipt')
    reader = _json(receipts[RECEIPT], 'artifact Reader receipt')
    packed_sha = hashed[SIDECAR][2].hexdigest()
    if not isinstance(release, dict) or not isinstance(reader, dict) or reader.get('sidecar_sha256') != packed_sha:
        raise ValueError('invalid artifact receipt object or Reader packed sidecar digest')
    return {'release': release, 'release_sha256': sha256(receipts[RELEASE]).hexdigest(),
            'receipt_sha256': sha256(receipts[RECEIPT]).hexdigest(), 'sidecar_sha256': packed_sha,
            'manifest_sha256': hashed[MANIFEST][2].hexdigest()}


def _proof(raw, size, before):
    try:
        with ZipFile(_ZipReads(raw, size, before)) as archive:
            entries = archive.infolist()
            if len(entries) != 1:
                raise ValueError('Pages ZIP must contain exactly one artifact.tar')
            member, = entries
            if (member.orig_filename != 'artifact.tar' or member.filename != 'artifact.tar'
                    or member.external_attr & 0x18 or stat.S_IFMT(member.external_attr >> 16) not in (0, stat.S_IFREG)
                    or member.header_offset != 0 or not 0 < member.compress_size <= size
                    or member.compress_type not in (ZIP_STORED, ZIP_DEFLATED)
                    or member.flag_bits & ~0x80e  # UTF-8, data descriptor, deflate level bits.
                    or member.compress_type == ZIP_STORED and member.file_size != member.compress_size):
                raise ValueError('invalid Pages ZIP artifact.tar entry')
            if _size(member.file_size) % tarfile.BLOCKSIZE:
                raise ValueError('unaligned Pages TAR size')

            def read(n):
                return _read_exact(raw, n, before, label='ZIP')

            central = _zip_directory(raw, size, archive, member, read)
            _zip_data(raw, member, archive.start_dir, central, read)
            stream = _TarStream(_tar_blocks(raw, member, before))
            result = _tar_proof(stream, member.file_size, before)
            # Advance the iterator through compressed EOF and the CRC check.
            if _checked(before, stream.read, 1):
                raise ValueError('data after Pages TAR byte limit')
    except (BadZipFile, EOFError, NotImplementedError, struct.error, tarfile.TarError, UnicodeError, zlib.error):
        raise ValueError('malformed Pages ZIP or TAR') from None
    return result


def download(session, artifact, *, before):
    """Return the parsed release plus four exact-byte SHA-256 digests."""
    if (not isinstance(artifact, dict) or artifact.keys() != {'id', 'bytes', 'sha256', 'created_at'}
            or not _positive(artifact['id'])):
        raise ValueError('invalid Pages artifact proof')
    size, digest = _size(artifact['bytes']), pages.hex_id(artifact['sha256'], 64)
    _utc(artifact['created_at'])
    location = _checked(before, _redirect, session, artifact['id'], before)
    host, resource = _cdn(location)
    with SpooledTemporaryFile(max_size=SPOOL) as raw:
        _fetch_zip(host, resource, raw, size, digest, before)
        result = _proof(raw, size, before)
    before()
    return result
