"""Source CHM navigation, with Windows path resolution and retained group nodes.

This module never executes CHM code. Missing/ambiguous targets remain explicit.
"""
from html.parser import HTMLParser
import posixpath
import re
import struct
import urllib.parse
import zipfile
from collections import Counter
from lxml import etree, html as HTML

try:
    from . import convert_reader_assets as converter
except ImportError:
    import convert_reader_assets as converter


def label(text):
    return re.sub(r'\s+', ' ', re.sub(r'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]', '', text or '')).strip()


class SitemapParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.nodes = []
        self.levels = [self.nodes]
        self.current = None

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == 'ul':
            siblings = self.levels[-1]
            self.levels.append(siblings[-1]['children'] if siblings else siblings)
        elif tag == 'object':
            self.current = {} if attrs.get('type', 'text/sitemap').lower() == 'text/sitemap' else None
        elif tag == 'param' and self.current is not None:
            name = attrs.get('name', '').lower()
            if name in {'name', 'local'}:
                self.current[name] = attrs.get('value', '')

    def handle_endtag(self, tag):
        if tag == 'ul' and len(self.levels) > 1:
            self.levels.pop()
        elif tag == 'object' and self.current is not None:
            if self.current.get('name') or self.current.get('local'):
                self.levels[-1].append({'label': label(self.current.get('name')),
                                       'href': self.current.get('local', '').strip(), 'children': []})
            self.current = None


def flatten(nodes, depth=0):
    for node in nodes:
        yield node, depth
        yield from flatten(node['children'], depth + 1)


def decode(path):
    data = path.read_bytes()
    if data.startswith(b'\xef\xbb\xbf'):
        try:
            return data.decode('utf-8-sig')
        except UnicodeDecodeError:
            pass  # Some Windows CHMs prepend a UTF-8 BOM to GBK content.
    if data.startswith((b'\xff\xfe', b'\xfe\xff')):
        return data.decode('utf-16')
    return converter.decode_html_source(path)


class SourcePaths:
    def __init__(self, names):
        self.names = set(names)
        self.folded = {}
        for name in self.names:
            self.folded.setdefault(name.casefold(), []).append(name)

    def resolve(self, base, href):
        # URL components must be split before percent decoding: %23 is a filename.
        parts = urllib.parse.urlsplit(href.replace('\\', '/'))
        if parts.scheme or parts.netloc:
            return None, '', 'external'
        raw = urllib.parse.unquote(parts.path)
        name = posixpath.normpath(posixpath.join(posixpath.dirname(base), raw)) if raw else base
        if raw.startswith('/'):
            name = posixpath.normpath(raw.lstrip('/'))
        if name.startswith('../') or name == '..':
            return None, parts.fragment, 'outside'
        if name in self.names:
            return name, parts.fragment, 'exact'
        matches = self.folded.get(name.casefold(), [])
        if len(matches) == 1:
            return matches[0], parts.fragment, 'casefold'
        return None, parts.fragment, 'ambiguous' if matches else 'missing'


def _system_metadata(system):
    metadata = {}
    if not system.exists():
        return metadata
    data, offset = system.read_bytes(), 4
    while offset + 4 <= len(data):
        code, size = struct.unpack_from('<HH', data, offset)
        offset += 4
        if offset + size > len(data):
            break
        metadata[code] = data[offset:offset + size].rstrip(b'\0')
        offset += size
    return metadata


def _designated_hhc(paths, hhcs, metadata):
    for code in (0, 2):
        value = metadata.get(code, b'')
        for encoding in ('utf-8', 'gb18030', 'cp1252'):
            try:
                candidate, _, _ = paths.resolve('', value.decode(encoding))
            except (UnicodeDecodeError, ValueError):
                continue
            if candidate in hhcs:
                return candidate
    return None


def _parse_hhc(root, hhcs, selected):
    parsed = {}
    for name in hhcs:
        parser = SitemapParser()
        parser.feed(decode(root / name))
        parsed[name] = parser.nodes
    if selected is not None or not hhcs:
        return parsed, selected
    nonempty = [n for n in hhcs if parsed[n]]
    if not nonempty:
        return parsed, None
    # Identical copies are unambiguous; different source trees need review.
    if len(nonempty) > 1 and not all(parsed[n] == parsed[nonempty[0]] for n in nonempty):
        raise ValueError('multiple source HHC trees without a designated contents file: ' + repr(nonempty))
    return parsed, nonempty[0]


def navigation(root):
    paths = SourcePaths(p.relative_to(root).as_posix() for p in root.rglob('*') if p.is_file())
    hhcs = sorted(n for n in paths.names if n.lower().endswith('.hhc'))
    selected = _designated_hhc(paths, hhcs, _system_metadata(root / '#SYSTEM'))
    parsed, selected = _parse_hhc(root, hhcs, selected)
    nodes = parsed.get(selected, [])
    if not nodes and not hhcs:
        try:
            from . import chm_static_navigation
        except ImportError:
            import chm_static_navigation
        return chm_static_navigation.navigation(root, paths, decode, label), paths
    for node, depth in flatten(nodes):
        if node['href']:
            name, fragment, status = paths.resolve(selected, node['href'])
            node.update(source=name, fragment=fragment, resolution=status)
        else:
            node.update(source=None, fragment='', resolution='group')
    return {'hhc': selected, 'hhc_files': hhcs, 'nodes': nodes}, paths


OPF_NS = '{http://www.idpf.org/2007/opf}'


def _read_epub_members(path):
    with zipfile.ZipFile(path) as archive:
        infos = {i.filename: i for i in archive.infolist()}
        content = {name: archive.read(name) for name in infos}
    return infos, content


def _replace_epub(path, suffix, infos, content):
    temporary = path.with_suffix(suffix)
    with zipfile.ZipFile(temporary, 'w') as archive:
        for name in sorted(content, key=lambda n: n != 'mimetype'):
            if name in infos:
                archive.writestr(infos[name], content[name])
            else:
                archive.writestr(name, content[name], compress_type=zipfile.ZIP_DEFLATED)
    temporary.replace(path)


def _member_path(base, href):
    return posixpath.normpath(posixpath.join(base, urllib.parse.unquote(href)))


def _relative_href(target, base):
    name, sep, fragment = target.partition('#')
    return (urllib.parse.quote(posixpath.relpath(name, posixpath.dirname(base) or '.'), safe='/')
            + (sep + fragment if sep else ''))


def _mapped_toc_anchor(mapped, fragment, ids):
    found = []
    for target in mapped:
        name, _, section_id = target.partition('#')
        anchor = (section_id + '--' + fragment
                  if re.fullmatch('chm-page-[0-9]+', section_id) else fragment)
        if anchor in ids[name]:
            found.append(name + '#' + urllib.parse.quote(anchor, safe='!$&\'()*+,;=:@/?'))
    return found[0] if found else None


def _toc_destination(node, root, mapping, ids, issues, order):
    source = node['source']
    if not source:
        if node['href']:
            issues.append({'kind': 'source_target_' + node['resolution'], 'href': node['href'], 'label': node['label']})
        return ''
    mapped = mapping.get(source, [])
    candidates = [name.split('#', 1)[0] for name in mapped]
    if not candidates or any(name not in ids for name in candidates):
        raise ValueError('unmapped original TOC page: ' + source)
    for name in candidates:
        if name not in order:
            order.append(name)
    fragment = urllib.parse.unquote(node['fragment'])
    if not fragment:
        return mapped[0]
    target = _mapped_toc_anchor(mapped, fragment, ids)
    if target is not None:
        return target
    # Retain exact source targets when a converter renamed anchors.
    original = HTML.document_fromstring(decode(root / source))
    if original.xpath('//*[@id=$id or @name=$id]', id=fragment):
        raise ValueError('converted anchor missing: ' + source + '#' + fragment)
    issues.append({'kind': 'missing_source_anchor', 'href': node['href']})
    return mapped[0]


def _add_spine_targets(spine, items, spine_names, order):
    added_spine = []
    for name in order:
        if name not in spine_names:
            uid = next(uid for uid, member in items.items() if member == name)
            etree.SubElement(spine, OPF_NS + 'itemref', idref=uid)
            added_spine.append(name)
    return added_spine


def _render_navigation(package, nodes, resolved, ncx_name, nav_name):
    ncx_ns = 'http://www.daisy.org/z3986/2005/ncx/'
    xhtml_ns = 'http://www.w3.org/1999/xhtml'
    epub_ns = 'http://www.idpf.org/2007/ops'
    ncx = etree.Element('{'+ncx_ns+'}ncx', nsmap={None:ncx_ns}, version='2005-1')
    title = ''.join(package.xpath('//*[local-name()="title"]/text()')) or '目录'
    head = etree.SubElement(ncx, '{'+ncx_ns+'}head')
    identifier = ''.join(package.xpath('//*[local-name()="identifier"]/text()'))
    etree.SubElement(head, '{'+ncx_ns+'}meta', name='dtb:uid', content=identifier)
    doc_title = etree.SubElement(ncx, '{'+ncx_ns+'}docTitle')
    etree.SubElement(doc_title, '{'+ncx_ns+'}text').text = title
    nav_map = etree.SubElement(ncx, '{'+ncx_ns+'}navMap')
    nav_doc = etree.Element('{'+xhtml_ns+'}html', nsmap={None:xhtml_ns, 'epub':epub_ns})
    nav_head = etree.SubElement(nav_doc, '{'+xhtml_ns+'}head')
    etree.SubElement(nav_head, '{'+xhtml_ns+'}title').text = '目录'
    body = etree.SubElement(nav_doc, '{'+xhtml_ns+'}body')
    nav_el = etree.SubElement(body, '{'+xhtml_ns+'}nav', {'{'+epub_ns+'}type':'toc'})
    ol = etree.SubElement(nav_el, '{'+xhtml_ns+'}ol')
    counter = 0

    def append(nodes, ncx_parent, html_parent):
        nonlocal counter
        for node in nodes:
            counter += 1
            point = etree.SubElement(ncx_parent, '{'+ncx_ns+'}navPoint', id=f'chm-toc-{counter}', playOrder=str(counter))
            nav_label = etree.SubElement(point, '{'+ncx_ns+'}navLabel')
            etree.SubElement(nav_label, '{'+ncx_ns+'}text').text = node['label'] or node['href']
            target = resolved[id(node)]
            etree.SubElement(point, '{'+ncx_ns+'}content', src=_relative_href(target, ncx_name) if target else '')
            li = etree.SubElement(html_parent, '{'+xhtml_ns+'}li')
            link = etree.SubElement(li, '{'+xhtml_ns+'}a' if target else '{'+xhtml_ns+'}span')
            if target:
                link.set('href', _relative_href(target, nav_name))
            link.text = node['label'] or node['href']
            if node['children']:
                append(node['children'], point, etree.SubElement(li, '{'+xhtml_ns+'}ol'))
    append(nodes, nav_map, ol)
    return ncx, nav_doc, counter


def _replace_navigation_documents(package, package_path, manifest, spine, items, nodes, resolved, content):
    def resolve(href):
        return _member_path(posixpath.dirname(package_path), href)

    # Reuse existing navigation members, never overwrite a source chapter.
    ncx_item = next((i for i in manifest if i.get('media-type') == 'application/x-dtbncx+xml'), None)
    ncx_name = resolve(ncx_item.get('href')) if ncx_item is not None else resolve('reader-toc.ncx')
    nav_item = next((i for i in manifest if 'nav' in (i.get('properties') or '').split()), None)
    nav_name = resolve(nav_item.get('href')) if nav_item is not None else resolve('reader-nav.xhtml')
    ncx, nav_doc, counter = _render_navigation(package, nodes, resolved, ncx_name, nav_name)

    def add_item(name, media_type, **attrs):
        uid = 'chm-' + str(len(manifest))
        while uid in items:
            uid += '-nav'
        return etree.SubElement(manifest, OPF_NS + 'item', id=uid,
                                href=_relative_href(name, package_path) if name else '',
                                **{'media-type': media_type}, **attrs)

    if ncx_item is None:
        ncx_item = add_item(ncx_name, 'application/x-dtbncx+xml')
    spine.set('toc', ncx_item.get('id'))
    if nav_item is None:
        nav_item = add_item(nav_name, 'application/xhtml+xml', properties='nav')
    content[ncx_name] = etree.tostring(ncx, encoding='utf-8', xml_declaration=True)
    content[nav_name] = etree.tostring(nav_doc, encoding='utf-8', xml_declaration=True)
    return nav_name, counter


def _has_source_cover(nodes, mapping, documents):
    return any(node['source'] and re.fullmatch(r'(?:封面|cover)(?:\.doc)?', node['label'], re.I)
               and any(documents[n.split('#', 1)[0]].xpath('//*[local-name()="img" or local-name()="image"]')
                       for n in mapping.get(node['source'], []) if n.split('#', 1)[0] in documents)
               for node, _ in flatten(nodes))


def _hide_generated_covers(spine, items, order, nodes, mapping, documents):
    # Preserve every source page. Generated blank covers are not source content;
    # leave them in the package but exclude them from sequential reading.
    original_pages = {n.split('#', 1)[0] for values in mapping.values() for n in values}
    hidden = []
    source_cover = _has_source_cover(nodes, mapping, documents)
    for item in spine:
        name = items[item.get('idref')]
        if name in order:
            item.set('linear', 'yes')
        if name in original_pages or posixpath.basename(name) != 'titlepage.xhtml':
            continue
        doc = documents.get(name)
        if doc is not None:
            page_body = doc.find('{*}body')
            if page_body is not None and (source_cover or (not ''.join(page_body.itertext()).strip() and not page_body.xpath('.//*[local-name()="img" or local-name()="svg" or local-name()="image"]'))):
                item.set('linear', 'no')
                hidden.append(name)
    return hidden


def _exclude_template_pages(spine, items, order, structure, mapping):
    nonlinear = {member.split('#', 1)[0] for source in structure.get('nonlinear_source_pages', [])
                 for member in mapping.get(source, [])} - set(order)
    for item in spine:
        if items[item.get('idref')] in nonlinear:
            item.set('linear', 'no')
    return nonlinear


def _order_spine(spine, items, order):
    # HHC order governs listed chapters. Retain unlisted documents adjacent to
    # their previous predecessor, without promoting them into the source TOC.
    slots = [i for i, item in enumerate(spine) if items[item.get('idref')] in order]
    by_name = {items[item.get('idref')]: item for item in spine}
    ordered = [by_name[n] for n in order if n in by_name]
    if len(slots) != len(ordered):
        raise ValueError('duplicate spine targets require review')
    new_spine = list(spine)
    for slot, item in zip(slots, ordered):
        new_spine[slot] = item
    spine[:] = new_spine


def repair_epub(path, root, mapping):
    """Repair navigation without regenerating chapter content or guessing targets.

    `mapping` is the reviewed source-page to output-member correspondence. Every
    original HHC target must be represented or explicitly absent from the source.
    """
    structure, _ = navigation(root)
    nodes = structure['nodes']
    if not nodes:
        return {'changed': False, 'no_hhc': True}
    infos, content = _read_epub_members(path)
    original_content = dict(content)
    package_path = etree.fromstring(content['META-INF/container.xml']).find('.//{*}rootfile').get('full-path')
    package = etree.fromstring(content[package_path])
    manifest = package.find('{*}manifest')
    spine = package.find('{*}spine')

    def resolve(href):
        return _member_path(posixpath.dirname(package_path), href)

    items = {i.get('id'): resolve(i.get('href')) for i in manifest}
    spine_names = [items[i.get('idref')] for i in spine]
    document_names = {resolve(i.get('href')) for i in manifest
                      if i.get('media-type') in {'application/xhtml+xml', 'text/html'}}
    documents = {n: etree.fromstring(content[n]) for n in document_names}
    ids = {n: set(d.xpath('//@id | //@name')) for n, d in documents.items()}
    issues, order = [], []
    resolved = {id(node): _toc_destination(node, root, mapping, ids, issues, order) for node, _ in flatten(nodes)}
    added_spine = _add_spine_targets(spine, items, spine_names, order)
    nav_name, counter = _replace_navigation_documents(package, package_path, manifest, spine, items,
                                                       nodes, resolved, content)
    hidden = _hide_generated_covers(spine, items, order, nodes, mapping, documents)
    nonlinear = _exclude_template_pages(spine, items, order, structure, mapping)
    _order_spine(spine, items, order)
    content[package_path] = etree.tostring(package, encoding='utf-8', xml_declaration=True)
    for name in document_names - {nav_name}:
        assert content[name] == original_content[name], name
    _replace_epub(path, '.navigation.epub', infos, content)
    new_names = [items[i.get('idref')] for i in spine]
    return {'changed':True, 'toc_nodes':counter, 'source_issues':issues, 'spine_preserved':new_names == spine_names,
            'source_order':order, 'spine':new_names, 'excluded_generated_cover_pages':hidden,
            'added_spine_pages':added_spine, 'excluded_template_pages':sorted(nonlinear),
            'navigation_evidence':structure.get('navigation_evidence',{'kind':'hhc','file':structure['hhc']})}


def _rewrite_recovered_links(doc, name, target, archive, paths, recovered_map, mapping, additions):
    for node in doc.xpath('//*[@src or @href]'):
        for attr in ('src', 'href'):
            raw = node.get(attr)
            if not raw or raw.startswith('#'):
                continue
            resolved, fragment, _ = paths.resolve(name, raw)
            if not resolved:
                continue
            if resolved in recovered_map:
                source = recovered_map[resolved]
                if source not in mapping:
                    raise ValueError('recovered page links to unmapped source: ' + source)
                dest = mapping[source][0]
            else:
                dest = 'chm-restored/' + resolved
                additions[dest] = archive.read(resolved)
            if fragment:
                dest = dest.split('#', 1)[0] + '#' + fragment
            node.set(attr, _relative_href(dest, target))


def add_recovered_pages(path, recovered, checks, selected, mapping):
    """Import individually confirmed omitted pages, retaining existing chapters."""
    infos, content = _read_epub_members(path)
    opf = etree.fromstring(content['META-INF/container.xml']).find('.//{*}rootfile').get('full-path')
    package = etree.fromstring(content[opf])
    manifest = package.find('{*}manifest')
    spine = package.find('{*}spine')
    ns = '{' + etree.QName(manifest).namespace + '}'
    recovered_map = {'EPUB/' + check['chapter']: check['source'] for check in checks}
    new_names = {n: 'chm-restored/' + n for n, source in recovered_map.items() if source in selected}
    for name, source in recovered_map.items():
        if source in selected:
            mapping[source] = [new_names[name]]
    additions = {}
    with zipfile.ZipFile(recovered) as archive:
        paths = SourcePaths(archive.namelist())
        for name, target in new_names.items():
            doc = etree.fromstring(archive.read(name))
            _rewrite_recovered_links(doc, name, target, archive, paths, recovered_map, mapping, additions)
            additions[target] = etree.tostring(doc, encoding='utf-8', xml_declaration=True)
    import mimetypes
    for name, data in additions.items():
        if name in content:
            raise ValueError('recovery member collision: ' + name)
        uid = 'chm-restored-' + str(len(manifest))
        mime = 'application/xhtml+xml' if name in new_names.values() else mimetypes.guess_type(name)[0]
        etree.SubElement(manifest, ns + 'item', id=uid, href=_relative_href(name, opf),
                         **{'media-type': mime or 'application/octet-stream'})
        if name in new_names.values():
            etree.SubElement(spine, ns + 'itemref', idref=uid)
        content[name] = data
    content[opf] = etree.tostring(package, encoding='utf-8', xml_declaration=True)
    _replace_epub(path, '.recovered.epub', infos, content)
    return sorted(selected)


def _unsplit_basename(name):
    return re.sub(r'_split_\d+(?=\.[^.]+$)', '', posixpath.basename(name), flags=re.I)


def _index_document_names(documents):
    by_base, by_split = {}, {}
    for name in documents:
        basename = posixpath.basename(name)
        by_base.setdefault(basename.casefold(), []).append(name)
        original = _unsplit_basename(name)
        if original != basename:
            by_split.setdefault(original.casefold(), []).append(name)
    return by_base, by_split


def _section_targets(spine_names, documents):
    sections = {}
    for name in spine_names:
        if name not in documents:
            continue
        for section in documents[name].xpath('//*[@id]'):
            section_id = section.get('id')
            if re.fullmatch('chm-page-[0-9]+', section_id):
                sections.setdefault(section_id, []).append(name + '#' + section_id)
    return sections


def _assign_regions(original, targets, documents, mapping, owners):
    # A source page claims its actual subtree. Equal or nested regions cannot
    # prove two distinct pages, even when their text matches.
    regions = []
    for target in targets:
        region = mapped_region(target, documents)
        if region is None:
            raise ValueError('unverifiable converted CHM target: ' + original + ' -> ' + target)
        for owner, claimed in owners:
            if owner != original and (region is claimed or claimed in region.iterancestors()
                                      or region in claimed.iterancestors()):
                raise ValueError('ambiguous converted CHM target reuse: ' + owner + ' / ' + original)
        regions.append(region)
    mapping[original] = targets
    owners.extend((original, region) for region in regions)


def _map_source_names(source_sections, sections, source_pages, counts, output_paths, by_base, by_split,
                      mapping, assign):
    # Fallback ordinals belong to the producer's actual ordered inventory.
    # Never reconstruct them from HHC order or a differently sorted inventory.
    for name, section_id in (source_sections or {}).items():
        values = sections.get(section_id, [])
        if len(values) != 1:
            raise ValueError('missing or ambiguous converted CHM section: ' + name + '#' + section_id)
        assign(name, values)
    for name in source_pages:
        if name in mapping:
            continue
        found, _, _ = output_paths.resolve('', name)
        if found:
            assign(name, [found])
            continue
        short = posixpath.basename(name).casefold()
        if counts[short] == 1:
            candidates = by_base.get(short, []) or sorted(by_split.get(short, []))
            if candidates:
                assign(name, candidates)


def _source_labels(nodes):
    labels = {}
    for node, _ in flatten(nodes):
        if node['source']:
            labels.setdefault(node['label'], set()).add(node['source'])
    return labels


def _output_labels(archive, ncx, documents):
    labels = {}
    if not ncx:
        return labels
    doc = etree.fromstring(archive.read(ncx))
    for point in doc.xpath('//*[local-name()="navPoint"]'):
        title = label(''.join(point.xpath('./*[local-name()="navLabel"]//text()')))
        href = ''.join(point.xpath('./*[local-name()="content"]/@src'))
        if not href:
            continue
        parts = urllib.parse.urlsplit(href)
        name = _member_path(posixpath.dirname(ncx), parts.path)
        if name in documents:
            destination = name + ('#' + parts.fragment if parts.fragment else '')
            labels.setdefault(title, set()).add(destination)
    return labels


def _map_label_matches(source_labels, output_labels, by_split, mapping, matches_source, assign):
    for title, originals in source_labels.items():
        outputs = output_labels.get(title, set())
        if len(originals) != 1 or len(outputs) != 1:
            continue
        original = next(iter(originals))
        name = next(iter(outputs))
        if original in mapping:
            continue
        unsplit = _unsplit_basename(name)
        names = [name] if '#' in name else sorted(by_split.get(unsplit.casefold(), [])) or [name]
        if not matches_source(original, names):
            raise ValueError('unverifiable converted CHM chapter boundary: ' + original + ' -> ' + name)
        assign(original, names)


def _map_text_matches(source_inventory, candidates, mapping, exact_match, assign):
    for page in source_inventory:
        name = page['path']
        if name in mapping:
            continue
        matches = [values for values in candidates if exact_match(name, values)]
        if len(matches) == 1:
            assign(name, matches[0])


def _map_converted_pages(archive, package, base, nodes, paths, source_sections, root, work, recover_chm):
    def absolute(href):
        return _member_path(base, href)

    manifest = package.find('{*}manifest')
    documents = {absolute(i.get('href')): etree.fromstring(archive.read(absolute(i.get('href'))))
                 for i in manifest if i.get('media-type') in {'application/xhtml+xml', 'text/html'}}
    output_paths = SourcePaths(documents)
    source_pages = sorted(n for n in paths.names if n.lower().endswith(
        ('.htm', '.html', '.xhtml', '.txt', '.mht', '.mhtml')))
    counts = Counter(posixpath.basename(n).casefold() for n in source_pages)
    by_base, by_split = _index_document_names(documents)
    items = {i.get('id'): absolute(i.get('href')) for i in manifest}
    spine_names = list(dict.fromkeys(items[ref.get('idref')] for ref in package.find('{*}spine')))
    sections = _section_targets(spine_names, documents)
    mapping, owners = {}, []

    def assign(original, targets):
        _assign_regions(original, targets, documents, mapping, owners)

    _map_source_names(source_sections, sections, source_pages, counts, output_paths, by_base, by_split,
                      mapping, assign)
    ncx = next((absolute(i.get('href')) for i in manifest if i.get('media-type') == 'application/x-dtbncx+xml'), None)
    source_labels = _source_labels(nodes)
    output_labels = _output_labels(archive, ncx, documents)
    source_inventory = recover_chm.source_pages(root, work)
    _map_by_source_text(source_inventory, source_labels, output_labels, by_split, sections, spine_names,
                        documents, mapping, assign)
    return mapping


def _map_by_source_text(source_inventory, source_labels, output_labels, by_split, sections, spine_names,
                        documents, mapping, assign):
    # Inferred names need evidence from the specific target, not the EPUB.
    source_text = {page['path']: re.sub(r'\s+', '', page['expected']) for page in source_inventory}
    text_cache = {}

    def matches_source(original, names):
        key = tuple(names)
        if key not in text_cache:
            text_cache[key] = mapped_text(names, documents)
        expected = source_text.get(original, '')
        return bool(expected) and expected in text_cache[key]

    def exact_match(original, names):
        return matches_source(original, names) and source_text[original] == text_cache[tuple(names)]

    _map_label_matches(source_labels, output_labels, by_split, mapping, matches_source, assign)
    # Native Calibre output can rename unlisted pages. Accept a unique text
    # match in the reading spine, keeping merged sections as separate targets.
    section_members = {v.split('#', 1)[0] for values in sections.values() for v in values}
    candidates = [[v] for values in sections.values() for v in values]
    candidates.extend([name] for name in spine_names if name in documents and name not in section_members)
    _map_text_matches(source_inventory, candidates, mapping, exact_match, assign)
    # Every nonempty source page must pass against its mapped section(s).
    mismatches = source_text_mismatches(source_inventory, mapping, documents)
    if mismatches:
        detail = ', '.join(f'{name} ({expected}/{actual} chars)'
                           for name, expected, actual in mismatches[:5])
        raise ValueError('converted CHM EPUB text differs from source pages: ' + detail)


def repair_conversion(source, target, work, source_sections=None):
    """Post-conversion gate: every original directory target needs a mapping."""
    try:
        from . import recover_chm, chm_resources
    except ImportError:
        import recover_chm, chm_resources
    root = work / 'chm-navigation-source'
    root.mkdir(exist_ok=True)
    recover_chm.extract(source, root)
    structure, paths = navigation(root)
    with zipfile.ZipFile(target) as archive:
        container = etree.fromstring(archive.read('META-INF/container.xml'))
        opf = container.find('.//{*}rootfile').get('full-path')
        package = etree.fromstring(archive.read(opf))
        mapping = _map_converted_pages(archive, package, posixpath.dirname(opf), structure['nodes'], paths,
                                       source_sections, root, work, recover_chm)
    navigation_report = repair_epub(target, root, mapping)
    images = chm_resources.repair_images(target, root, mapping)
    links = chm_resources.repair_links(target, root, mapping)
    return {'navigation': navigation_report, 'images': images, 'links': links}


def mapped_region(target, documents):
    """Resolve a unique body/fragment subtree; a bare heading proves no siblings."""
    name, sep, fragment = target.partition('#')
    document = documents.get(name)
    if document is None:
        return None
    body = document.find('{*}body')
    if body is None or not sep:
        return body
    nodes = body.xpath('descendant-or-self::*[@id=$fragment or @name=$fragment]',
                       fragment=urllib.parse.unquote(fragment))
    return nodes[0] if len(nodes) == 1 else None


def mapped_text(targets, documents):
    """Read only mapped bodies or fragment subtrees, never neighbouring sections."""
    parts = []
    for target in targets:
        region = mapped_region(target, documents)
        if region is None:
            return ''
        parts.append(re.sub(r'\s+', '', ''.join(region.itertext())))
    return ''.join(parts)


def source_text_mismatches(source_pages, mapping, documents):
    """Return source pages whose text is altered, lost, or omitted from their targets."""
    mismatches = []
    for page in source_pages:
        source = page.get('path')
        expected = re.sub(r'\s+', '', page.get('expected') or '')
        targets = mapping.get(source, [])
        if not expected:
            continue
        actual = mapped_text(targets, documents)
        if expected not in actual:
            mismatches.append((source, len(expected), len(actual)))
    return mismatches
