"""Repair missing local EPUB images only through unambiguous CHM source paths."""
import hashlib
import io
import posixpath
import re
import urllib.parse
import zipfile
from lxml import etree
from PIL import Image
try:
    from .chm_navigation import SourcePaths
except ImportError:
    from chm_navigation import SourcePaths


def _archive_contents(path):
    with zipfile.ZipFile(path) as archive:
        infos = {i.filename: i for i in archive.infolist()}
        content = {n: archive.read(n) for n in infos}
    return infos, content


def _source_paths(root, content):
    return (SourcePaths(content),
            SourcePaths(p.relative_to(root).as_posix()
                        for p in root.rglob('*') if p.is_file()))


def _reverse_mapping(mapping):
    reverse = {}
    for source, outputs in mapping.items():
        for output in outputs:
            reverse.setdefault(output.split('#', 1)[0], []).append(source)
    return reverse


def _write_archive(path, suffix, infos, content):
    temporary = path.with_suffix(suffix)
    with zipfile.ZipFile(temporary, 'w') as archive:
        for name in sorted(content, key=lambda n: n != 'mimetype'):
            if name in infos:
                archive.writestr(infos[name], content[name])
            else:
                archive.writestr(name, content[name], compress_type=zipfile.ZIP_DEFLATED)
    temporary.replace(path)


def _image_package(content):
    opf = etree.fromstring(content['META-INF/container.xml']).find('.//{*}rootfile').get('full-path')
    package = etree.fromstring(content[opf])
    manifest = package.find('{*}manifest')
    ns = etree.QName(manifest).namespace
    return opf, package, manifest, ns


def _image_reference(node):
    tag = etree.QName(node).localname
    attr = 'src' if tag == 'img' else next(
        (k for k in node.attrib if etree.QName(k).localname == 'href'), 'href')
    raw = node.get(attr, '')
    if not raw:
        return None
    if tag == 'a' and not re.search(
            r'\.(?:png|jpe?g|gif|webp)(?:;\d+)?$',
            urllib.parse.unquote(urllib.parse.urlsplit(raw).path), re.I):
        return None
    return attr, raw


def _image_candidates(name, raw, reverse, source_paths):
    candidates = []
    for source in reverse.get(name, []):
        resolved, _, state = source_paths.resolve(source, raw)
        if resolved:
            candidates.append(resolved)
    if not candidates:
        resolved, _, state = source_paths.resolve('', raw)
        if resolved:
            candidates.append(resolved)
    return list(dict.fromkeys(candidates))


def _image_source_data(root, candidates):
    hashes = {hashlib.sha256((root / c).read_bytes()).hexdigest() for c in candidates}
    if len(hashes) != 1:
        return None
    return (root / candidates[0]).read_bytes()


def _decode_image(data):
    try:
        with Image.open(io.BytesIO(data)) as image:
            image.load()
            mime = Image.MIME.get(image.format)
            if mime not in {'image/png', 'image/jpeg', 'image/gif', 'image/webp'}:
                buffer = io.BytesIO()
                image.convert('RGBA').save(buffer, format='PNG')
                data = buffer.getvalue()
                mime = 'image/png'
    except Exception:
        return None
    return data, mime


def _add_image_manifest(manifest, ns, opf, target, data, mime, added):
    if target not in added:
        added[target] = data
        digest = hashlib.sha256(data).hexdigest()
        uid = 'chm-image-' + digest
        etree.SubElement(manifest, '{' + ns + '}item', id=uid,
                         href=urllib.parse.quote(posixpath.relpath(target,
                             posixpath.dirname(opf) or '.'), safe='/'),
                         **{'media-type': mime})


def _repair_image_node(name, node, paths, source_paths, reverse, root, opf,
                       manifest, ns, changes, missing, added):
    reference = _image_reference(node)
    if reference is None:
        return False
    attr, raw = reference
    target, fragment, status = paths.resolve(name, raw)
    if status in ['exact', 'external']:
        return False
    if status == 'casefold':
        node.set(attr, urllib.parse.quote(
            posixpath.relpath(target, posixpath.dirname(name) or '.'), safe='/'))
        changes.append({'page': name, 'src': raw, 'kind': 'path_case'})
        return True
    candidates = _image_candidates(name, raw, reverse, source_paths)
    data = _image_source_data(root, candidates)
    if data is None:
        missing.append({'page': name, 'src': raw,
                        'reason': 'ambiguous_source' if candidates else 'missing_source'})
        return False
    decoded = _decode_image(data)
    if decoded is None:
        missing.append({'page': name, 'src': raw, 'reason': 'invalid_source_image',
                        'source': candidates[0]})
        return False
    data, mime = decoded
    digest = hashlib.sha256(data).hexdigest()
    target = posixpath.join(posixpath.dirname(opf), 'chm-images', digest + '.' +
                             {'image/png': 'png', 'image/jpeg': 'jpg',
                              'image/gif': 'gif', 'image/webp': 'webp'}[mime])
    _add_image_manifest(manifest, ns, opf, target, data, mime, added)
    node.set(attr, urllib.parse.quote(
        posixpath.relpath(target, posixpath.dirname(name) or '.'), safe='/'))
    changes.append({'page': name, 'src': raw, 'source': candidates[0], 'kind': 'restored'})
    return True


def _repair_image_document(name, content, paths, source_paths, reverse, root, opf,
                            manifest, ns, changes, missing, added):
    doc = etree.fromstring(content[name])
    dirty = False
    for node in doc.xpath('//*[local-name()="img" or local-name()="image" or local-name()="a"]'):
        if _repair_image_node(name, node, paths, source_paths, reverse, root, opf,
                              manifest, ns, changes, missing, added):
            dirty = True
    if dirty:
        content[name] = etree.tostring(doc, encoding='utf-8', xml_declaration=True)


def repair_images(path, root, mapping):
    infos, content = _archive_contents(path)
    paths, source_paths = _source_paths(root, content)
    reverse = _reverse_mapping(mapping)
    opf, package, manifest, ns = _image_package(content)
    changes = []
    missing = []
    added = {}
    for name in list(content):
        if not name.lower().endswith(('.htm', '.html', '.xhtml')):
            continue
        _repair_image_document(name, content, paths, source_paths, reverse, root, opf,
                               manifest, ns, changes, missing, added)
    if changes:
        content.update(added)
        content[opf] = etree.tostring(package, encoding='utf-8', xml_declaration=True)
        _write_archive(path, '.images.epub', infos, content)
    return {'changes': changes, 'missing': missing, 'added': len(added)}


def _documents(content):
    return {n: etree.fromstring(data) for n, data in content.items()
            if n.lower().endswith(('.htm', '.html', '.xhtml'))}


def _document_anchors(documents):
    return {n: set(d.xpath('//@id | //@name')) for n, d in documents.items()}


def _mapped_link_targets(name, raw, reverse, source_files, mapping, anchors):
    targets = set()
    for source in reverse.get(name, []):
        original, original_fragment, state = source_files.resolve(source, raw)
        if original not in mapping:
            continue
        values = mapping[original]
        original_fragment = urllib.parse.unquote(original_fragment)
        if not original_fragment:
            targets.add(values[0])
            continue
        for value in values:
            member, _, prefix = value.partition('#')
            for candidate in [original_fragment, urllib.parse.quote(original_fragment, safe=''),
                              re.sub(r'^_msoanchor_', '_anchor_', original_fragment),
                              prefix + '--' + original_fragment if prefix else original_fragment]:
                if candidate in anchors.get(member, set()):
                    targets.add(member + '#' + candidate)
    return targets


def _link_targets(name, raw, dest, fragment, status, reverse, source_files, mapping, anchors):
    if status == 'external':
        return None
    if dest and (not fragment or fragment in anchors.get(dest, set())):
        if status == 'exact':
            return None
        return {dest + ('#' + fragment if fragment else '')}
    return _mapped_link_targets(name, raw, reverse, source_files, mapping, anchors)


def _repair_link(name, link, files, reverse, source_files, mapping, anchors, changes, missing):
    raw = link.get('href')
    dest, fragment, status = files.resolve(name, raw)
    fragment = urllib.parse.unquote(fragment)
    targets = _link_targets(name, raw, dest, fragment, status, reverse, source_files,
                            mapping, anchors)
    if targets is None:
        return False
    if len(targets) != 1:
        missing.append({'page': name, 'href': raw,
                        'reason': 'ambiguous' if targets else 'unresolved'})
        return False
    destination = targets.pop()
    member, sep, fragment = destination.partition('#')
    rewritten = urllib.parse.quote(posixpath.relpath(member, posixpath.dirname(name) or '.'),
                                   safe='/')
    if sep:
        rewritten += '#' + urllib.parse.quote(fragment, safe='!$&\'()*+,;=:@/?')
    if rewritten != raw:
        link.set('href', rewritten)
        changes.append({'page': name, 'before': raw, 'after': rewritten})
        return True
    return False


def _repair_link_document(name, doc, files, reverse, source_files, mapping, anchors,
                           changes, missing, content):
    dirty = False
    for link in doc.xpath('//*[local-name()="a"][@href]'):
        if _repair_link(name, link, files, reverse, source_files, mapping, anchors,
                        changes, missing):
            dirty = True
    if dirty:
        content[name] = etree.tostring(doc, encoding='utf-8', xml_declaration=True)


def repair_links(path, root, mapping):
    infos, content = _archive_contents(path)
    documents = _documents(content)
    anchors = _document_anchors(documents)
    files, source_files = _source_paths(root, content)
    reverse = _reverse_mapping(mapping)
    changes = []
    missing = []
    for name, doc in documents.items():
        _repair_link_document(name, doc, files, reverse, source_files, mapping, anchors,
                              changes, missing, content)
    if changes:
        _write_archive(path, '.links.epub', infos, content)
    return {'changes': changes, 'missing': missing}
