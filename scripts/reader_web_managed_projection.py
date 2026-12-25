"""Compare supplied Reader wire bytes to an already pinned managed Web target."""

import gzip
from hashlib import sha256
import io
import posixpath
import re
import zlib

from . import publish_reader_v3 as reader
from .reader_web_exact_legacy import route as web_route
from .reader_web_exact_plan import HEX_SHA, _json

MAX_CATALOG = 8 * 1024**2  # Pages and Space pinned catalog cap.
MAX_BASE_PACKED = 5 * 1024**2  # Space's decoder, even though its fetch cap is 8 MiB.
MAX_BASE_DECODED = 50 * 1024**2
MAX_SIDECAR = 64 * 1024**2
MAX_PAGES_RECEIPT = 16 * 1024
MAX_HF_STATUS = 1024**2
_PRIMARY_FIELDS = ('m', 'p', 'b')
_ROUTE_FIELDS = (*_PRIMARY_FIELDS, 'pd', 'pdb', 'c', 'cb', 'f', 'fb', 'o', 'ob', 'om')
_PDF = reader.shared.READER_ASSETS_BUCKET
_SPACE_BUCKETS = {reader.ASSETS, _PDF}
# Offline model of Space backend/reader/catalog/domain/assets.py, for the
# reviewed consumer revisions. No imports or execution from the Space checkout.
_SPACE_FILENAMES = {
    'p': {'document.pdf', 'linearized.pdf', 'page-manifest.json'},
    'e': {'document.epub', 'book.epub', 'document.mobi', 'document.azw', 'document.azw3',
          'document.fb2', 'chapter-manifest.json'},
    'd': {'document.docx'}, 'h': {'document.html'},
    't': {'document.txt', 'document.vcf', 'document.ini'}, 'k': {'document.md'},
    'i': {'document.webp', 'document.jpg', 'document.jpeg', 'document.png',
          'document.gif', 'document.bmp', 'page-manifest.json'},
    'a': {'audio.mp3', 'audio.wav', 'audio.m4a', 'audio.flac', 'audio.mpga', 'audio.webm'},
    'v': {'video.mp4', 'video.mov'}, 'f': {'document.swf'},
}
_IMAGE_ROOT = r'pages/image/(?:jpg|jpeg|png|bmp|tif|tiff|webp|gif)/[0-9a-f]{64}/'
_AVIF_DOC = re.compile(_IMAGE_ROOT + r'document\.avif')
_WEBP_PAGE = re.compile(r'pages/image/(?:jpg|jpeg|png|bmp|tif|tiff|webp)/[0-9a-f]{64}/pages/page-[0-9]{6}\.webp')
_SPACE_PATH = re.compile(
    r'documents/(?:text|web|spreadsheet|office|pdf)/[a-z0-9_-]+/[0-9a-f]{64}/'
    r'document\.(?:txt|md|html|docx|pdf|vcf|ini)|'
    r'chapters/ebook/(?:epub|mobi|azw3|fb2|chm)/[0-9a-f]{64}/[0-9a-f]{16}/'
    r'(?:chapter-manifest\.json|epub-search-index\.json\.gz|chapters/chapter-[0-9]{4}\.xhtml|'
    r'resources/(?!\.{1,2}(?:/|$))[^/]+(?:/(?!\.{1,2}(?:/|$))[^/]+)*)|'
    r'media/(?:audio|video|swf)/[a-z0-9_-]+/[0-9a-f]{64}/(?:audio\.[a-z0-9]+|video\.[a-z0-9]+|document\.swf)|'
    r'pages/image/(?:jpg|jpeg|png|bmp|tif|tiff|webp|gif)/[0-9a-f]{64}/'
    r'(?:document\.(?:webp|avif)|page-manifest\.json|pages/page-[0-9]{6}\.(?:webp|avif))|'
    r'native/ebook/chm/[0-9a-f]{64}/document\.epub|'
    r'derived/[a-zA-Z0-9._-]+/[a-z0-9]{32}/(?:document\.pdf|page-manifest\.json|'
    r'pages/page-[0-9]{6}\.webp|ocr-manifest\.json|ocr/(?:page-[0-9]{6}\.json\.gz|book-text\.json\.gz))|'
    r'objects/(?P<djvu_prefix>[0-9a-f]{2})/(?P=djvu_prefix)[0-9a-f]{62}/[0-9a-f]{16}/document\.djvu|'
    r'objects/[0-9a-f]{2}/[0-9a-f]{64}/[0-9a-f]{16}/'
    r'(?:reading-manifest\.json|page-map\.json\.gz|text-layer-manifest\.json|text-review-manifest\.json|'
    r'text/(?:page-[0-9]{6}\.json\.gz|book-text\.json\.gz|search-[0-9]{6}-[0-9]{6}\.json\.gz|'
    r'partition-[0-9]{6}-[0-9]{6}-manifest\.json)|'
    r'preview/(?:page-[0-9]{6}\.(?:png|webp|jpeg|svg|jxl)|partition-[0-9]{6}-[0-9]{6}-manifest\.json))|'
    r'objects/[0-9a-f]{2}/[0-9a-f]{64}/(?:[0-9a-f]{16}/)?(?:page-manifest\.json|'
    r'pages/page-[0-9]{6}\.(?:webp|jxl|png)|ocr-manifest\.json|'
    r'ocr/(?:page-[0-9]{6}\.json\.gz|book-text\.json\.gz)|document\.pdf)'
)
_SURROGATE_ESCAPE = re.compile(rb'\\u[dD][89a-fA-F][0-9a-fA-F]{2}')
_SURROGATE = re.compile(r'[\ud800-\udfff]')


def _bounded(raw, limit, label):
    if type(raw) is not bytes:
        raise ValueError(f'{label} must be bytes')
    if not 0 < len(raw) <= limit:
        raise ValueError(f'{label} is empty or exceeds byte limit')


def _checked(fn, reason, *args):
    try:
        return fn(*args)
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
        pass  # Parser and validator exceptions may contain supplied data.
    raise ValueError(reason)


def _object(raw, label):
    value = _checked(_json, f'invalid {label} JSON', raw, label)
    if type(value) is not dict:
        raise ValueError(f'{label} must be a JSON object')
    # UTF-8 decoding rejects literal surrogates, but JSON escapes can introduce
    # them. The parser combines valid pairs; reject any that remain unpaired.
    if _SURROGATE_ESCAPE.search(raw):
        pending = [value]
        while pending:
            item = pending.pop()
            if type(item) is str and _SURROGATE.search(item):
                raise ValueError(f'invalid {label} JSON Unicode')
            if type(item) is dict:
                pending.extend(item)
                pending.extend(item.values())
            elif type(item) is list:
                pending.extend(item)
    return value


def _expand(raw, limit, label):
    try:
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
            decoded = stream.read(limit + 1)
    except (OSError, EOFError, zlib.error):
        pass  # gzip diagnostics can include the untrusted header bytes.
    else:
        if len(decoded) > limit:
            raise ValueError(f'{label} expands beyond byte limit')
        return decoded
    raise ValueError(f'invalid {label} gzip')


def _bind_bytes(ref, raw, label):
    if type(ref.get('bytes')) is not int or ref['bytes'] != len(raw):
        raise ValueError(f'{label} byte count mismatch')
    if ref.get('sha256') != sha256(raw).hexdigest():
        raise ValueError(f'{label} SHA-256 mismatch')


def _catalog(pointer, raw, parent):
    _bounded(raw, MAX_CATALOG, 'target catalog')
    if (type(pointer) is not dict or type(pointer.get('version')) is not int or pointer['version'] != 1
            or pointer.get('kind') != 'reader-reading-pointer'):
        raise ValueError('invalid target Reader pointer')
    generation = pointer.get('generation')
    if type(generation) is not str or not HEX_SHA.fullmatch(generation):
        raise ValueError('invalid target Reader pointer generation')
    ref = pointer.get('catalog')
    if (type(ref) is not dict or ref.get('bucket') != reader.ASSETS or ref.get('role') != 'runtime'
            or ref.get('path') != f'reader-index/v3/generations/{generation}/catalog.json'):
        raise ValueError('invalid target catalog resource')
    _bind_bytes(ref, raw, 'target catalog')
    catalog = _object(raw, 'target catalog')
    if type(catalog.get('version')) is not int or catalog['version'] != 3:
        raise ValueError('invalid target catalog version')
    if catalog.get('generation') != generation:
        raise ValueError('target catalog generation mismatches pointer')
    if (type(parent) is not str or not HEX_SHA.fullmatch(parent) or parent == generation
            or catalog.get('parent_generation') != parent):
        raise ValueError('target catalog parent generation differs from the reviewed parent')
    if _checked(reader.encode, 'invalid target catalog encoding', catalog) != raw:
        raise ValueError('target catalog bytes are not canonical')
    return catalog


def _sidecar(decoded, label):
    sidecar = _object(decoded, label)
    if type(sidecar.get('v')) is not int or sidecar['v'] != 1 or type(sidecar.get('f')) is not dict:
        raise ValueError(f'invalid {label} version or route map')
    routes = sidecar['f']
    if '' in routes:
        raise ValueError(f'invalid {label} route key')
    for entry in routes.values():
        if type(entry) is not dict or type(entry.get('s')) is not int:
            raise ValueError(f'invalid {label} route status')
        # Validate before overlay or failure normalization can discard fields.
        for field in _ROUTE_FIELDS:
            if field not in entry or (entry[field] is None and field not in _PRIMARY_FIELDS):
                continue
            if type(entry[field]) is not str or (field != 'om' and not entry[field]):
                raise ValueError(f'invalid {label} route field {field}')
    return sidecar


def _space_path(path, suffix):
    return path is not None and path.endswith(suffix) and _SPACE_PATH.fullmatch(path) is not None


def _space_route(entry):
    """Model a pre-validated base row, before Space overlays v3."""
    state = entry['s']
    ocr = entry.get('o')
    valid_ocr = _space_path(ocr, '/ocr-manifest.json')
    classification = {'om': entry['om']} if entry.get('om') is not None else {}
    if state in (3, 4):
        if valid_ocr:
            return {'s': 3, 'm': 'p', 'o': ocr, 'b': _PDF, **classification}
        return {'s': 4}
    if state != 2:
        return None
    mode, path, bucket = (entry.get(field) for field in _PRIMARY_FIELDS)
    if path is None or mode not in _SPACE_FILENAMES or bucket not in _SPACE_BUCKETS:
        return None
    if not _SPACE_PATH.fullmatch(path) or not (
            posixpath.basename(path) in _SPACE_FILENAMES[mode]
            or (mode == 'i' and ((bucket == reader.ASSETS and _AVIF_DOC.fullmatch(path))
                                 or _WEBP_PAGE.fullmatch(path)))
            or (mode == 'p' and bucket == _PDF and path.endswith('/reading-manifest.json'))):
        return None
    if (mode == 'p' and bucket == _PDF
            and not path.endswith(('/page-manifest.json', '/reading-manifest.json', '/document.pdf'))):
        return None
    document, document_bucket = entry.get('pd'), entry.get('pdb')
    if (document is not None or document_bucket is not None) and not (
            mode == 'p' and path.endswith('/page-manifest.json') and document_bucket in _SPACE_BUCKETS
            and _space_path(document, '/document.pdf')):
        return None
    chapter, chapter_bucket = entry.get('c'), entry.get('cb')
    if (chapter is not None or chapter_bucket is not None) and not (
            mode in {'e', 'p'} and chapter_bucket == reader.ASSETS and _space_path(chapter, '/chapter-manifest.json')
            and chapter.startswith('chapters/ebook/')):
        return None
    if entry.get('f') is not None and not (bucket == reader.ASSETS and _space_path(entry['f'], '/document.epub')):
        return None
    if (ocr is not None and not valid_ocr) or entry.get('ob') not in (None, _PDF):
        return None
    # Space rebuilds successful entries and does not emit fb, nulls or diagnostics.
    return {key: entry[key] for key in ('s', *_ROUTE_FIELDS) if key != 'fb' and entry.get(key) is not None}


def _project(catalog, packed):
    label = 'target base snapshot'
    _bounded(packed, MAX_BASE_PACKED, label)
    ref = catalog.get('base_sidecar')
    if type(ref) is not dict:
        raise ValueError('target catalog requires a pinned base snapshot reference')
    _checked(reader.base_sidecar_ref, 'invalid target base snapshot resource', ref)
    _bind_bytes(ref, packed, label)
    base = _sidecar(_expand(packed, MAX_BASE_DECODED, label), label)
    # project_sidecar also validates the catalog, including the suppression list.
    projected = _checked(reader.project_sidecar, 'invalid target Reader catalog or projection', base, catalog)
    if any(entry['resource']['bytes'] > 2**53 - 1 for entry in catalog['files'].values()):
        raise ValueError('target Reader catalog resource size exceeds Pages safe integer bound')
    if not base['f'].keys().isdisjoint(catalog.get('suppressed_sources', [])):
        raise ValueError('target base snapshot exposes a suppressed Reader route')
    # Pages overlays the raw base (and keeps top-level metadata). Space first
    # filters and rebuilds the base, then adds the very same v3 entries.
    space_routes = {}
    for key, entry in base['f'].items():
        if key not in catalog['files']:
            clean = _space_route(entry)
            if clean is not None:
                space_routes[key] = clean
    space_routes.update((key, projected['f'][key]) for key in catalog['files'])
    return projected, {'v': 1, 'v3': projected['v3'], 'f': space_routes}


def _exact_entry(actual, expected):
    return (type(actual) is dict and actual.keys() == expected.keys()
            and all(type(actual[k]) is type(v) and actual[k] == v for k, v in expected.items()))


def _reviewed(reviewed_routes, projected_routes):
    if type(reviewed_routes) is not dict or not reviewed_routes:
        raise ValueError('exact reviewed Web routes are required')
    for key, wanted in reviewed_routes.items():
        path = wanted.get('p') if type(wanted) is dict else None
        if (type(key) is not str or not key or type(path) is not str or not path
                or not _exact_entry(wanted, web_route({'object': path}))):
            raise ValueError('invalid reviewed Web route')
        if not _exact_entry(projected_routes.get(key), wanted):
            raise ValueError('target projection lacks an exact reviewed Web route')


def _js_numbers(value):
    if type(value) in (int, float):
        return float(value) or 0.0  # JSON.stringify also collapses negative zero.
    if type(value) is dict:
        return {key: _js_numbers(item) for key, item in value.items()}
    if type(value) is list:
        return [_js_numbers(item) for item in value]
    return value


def _metadata(sidecar, label, pages):
    def encode():
        extra = {k: v for k, v in sidecar.items() if k not in ('f', 'v', 'v3')}
        # Only untyped Pages extras use JSON.parse/stringify number semantics.
        return reader.encode((sidecar['v'], sidecar.get('v3'), _js_numbers(extra) if pages else extra))
    return _checked(encode, f'invalid {label} metadata')


def _consumer(surface, status_raw, sidecar_raw, projected, metadata, overlay_keys, reviewed_routes):
    pages = surface == 'pages'
    status_label = 'Pages Reader receipt' if pages else 'HF Reader status'
    label = 'Pages Reader sidecar' if pages else 'HF Reader sidecar'
    _bounded(status_raw, MAX_PAGES_RECEIPT if pages else MAX_HF_STATUS, status_label)
    _bounded(sidecar_raw, MAX_SIDECAR, label)
    status = _object(status_raw, status_label)
    expected_status = {'version': 1, 'surface': surface, 'active': True, **projected['v3']}
    if pages:
        expected_status.update(reader_contract='pdf-reading-v3-v1', sidecar_sha256=sha256(sidecar_raw).hexdigest())
    if status.keys() != expected_status.keys():
        raise ValueError(f'{status_label} fields differ from expected schema')
    for field, value in expected_status.items():
        if type(status[field]) is not type(value) or status[field] != value:
            raise ValueError(f'{status_label} {field} mismatch')

    sidecar = _sidecar(_expand(sidecar_raw, MAX_SIDECAR, label) if pages else sidecar_raw, label)
    if _metadata(sidecar, label, pages) != metadata:
        raise ValueError(f'{label} metadata differs from target projection')
    actual, expected = sidecar['f'], projected['f']
    if any(not _exact_entry(actual.get(key), expected[key]) for key in overlay_keys):
        raise ValueError(f'{label} lacks an exact catalog overlay entry')
    if any(not _exact_entry(actual.get(key), wanted) for key, wanted in reviewed_routes.items()):
        raise ValueError(f'{label} lacks an exact reviewed Web route')
    if actual.keys() != expected.keys():
        raise ValueError(f'{label} route keys differ from target projection')
    missing = object()
    for key, entry in expected.items():
        seen = actual[key]
        if not pages:
            # Space emits the rebuilt entry, not arbitrary base-row metadata.
            matches = _exact_entry(seen, entry)
        else:
            matches = all(entry.get(field, missing) == seen.get(field, missing) for field in ('s', *_ROUTE_FIELDS))
        if not matches:
            raise ValueError(f'{label} routing differs from target projection')


def compare(pointer, catalog_raw, base_packed, *, expected_parent, pages_status, pages_sidecar,
            hf_status, hf_sidecar, reviewed_routes) -> dict:
    """Check both consumers without I/O; reviewed_routes maps keys to exact legacy.route entries.

    The caller vets the target pointer and review, and binds these bytes to
    actual observations. This check does not establish freshness or authority.
    """
    catalog = _catalog(pointer, catalog_raw, expected_parent)
    pages, space = _project(catalog, base_packed)
    _reviewed(reviewed_routes, pages['f'])
    _reviewed(reviewed_routes, space['f'])
    for surface, status, sidecar, projected in (('pages', pages_status, pages_sidecar, pages),
                                                ('hf', hf_status, hf_sidecar, space)):
        _consumer(surface, status, sidecar, projected, _metadata(projected, 'target projection', surface == 'pages'),
                  catalog['files'], reviewed_routes)
    return {'catalog_file_count': len(catalog['files']), 'route_count': len(pages['f']),
            'space_filtered_route_count': len(pages['f'].keys() - space['f'].keys())}
