import tempfile
import gzip
import json
import unittest
import zipfile
from pathlib import Path

from scripts import convert_reader_assets, epub_chapters, reader_assets, reader_kindle_native


class EpubTocTests(unittest.TestCase):
    def test_utf8_xml_declaration_normalization_handles_unicode_metadata(self):
        for declaration in (b"<?xml version='1.0' encoding='utf8'?>",
                            b"<?xml version='1.0' encoding='UTF8'?>",
                            b"\xef\xbb\xbf<?xml version='1.0' encoding='utf8'?>"):
            raw=declaration + '<package><title>托洛茨基文集</title></package>'.encode('utf8')
            with self.subTest(declaration=declaration):
                self.assertEqual(epub_chapters._parse_package_xml(raw)[0].text, '托洛茨基文集')
        raw=b"<?xml version='1.0' encoding='utf-8'?><package><title>ok</title></package>"
        self.assertEqual(epub_chapters._parse_package_xml(raw)[0].text, 'ok')
        with self.assertRaises(Exception):
            epub_chapters._parse_package_xml(b"<?xml version='1.0' encoding='utf8'?><broken>")

    def test_resource_paths_must_remain_within_epub_root(self):
        for value in ('/tmp/escape.bin', '%2ftmp/escape.bin', '%2e%2e/%2e%2e/escape.bin',
                      'sub/../../../escape.bin', 'sub\\escape.bin'):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, 'unsafe EPUB resource path'):
                epub_chapters._zip_path('O', value)
        self.assertEqual(epub_chapters._zip_path('O/Text', '../Images/pic.png'), 'O/Images/pic.png')
        self.assertEqual(epub_chapters._zip_path('O', '../image.png'), 'image.png')
        self.assertEqual(epub_chapters._zip_path('O', 'foo%23bar%3F.xhtml#target'), 'O/foo#bar?.xhtml')
        for value in ('https://example.invalid/book.css', '//example.invalid/book.css'):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, 'external EPUB resource'):
                epub_chapters._zip_path('O', value)

    def test_absolute_resource_in_legacy_builder_cannot_write_outside_bundle(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory);source = root/'book.epub';output = root/'bundle'
            escaped = root/'outside.bin'
            with zipfile.ZipFile(source, 'w') as archive:
                archive.writestr('META-INF/container.xml', '<container><rootfiles><rootfile full-path="content.opf"/></rootfiles></container>')
                archive.writestr('content.opf', '<package><manifest><item id="a" href="book.xhtml" media-type="application/xhtml+xml"/></manifest><spine><itemref idref="a"/></spine></package>')
                archive.writestr('book.xhtml', '<html xmlns="http://www.w3.org/1999/xhtml"><body><p>safe chapter</p><img src="' + str(escaped) + '"/></body></html>')
                archive.writestr(str(escaped), b'absolute path must never be extracted')
            result = epub_chapters.build_bundle(source, output)
            self.assertFalse(escaped.exists())
            chapter = (output/result['chapters'][0]['path']).read_text()
            self.assertIn('safe chapter', chapter)
            self.assertNotIn(str(escaped), chapter)
            self.assertEqual(len(result['chapters']), 1)

    def test_package_lookup_tolerates_case_only_directory_mismatch(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / 'case.epub'
            output = root / 'bundle'
            with zipfile.ZipFile(source, 'w') as archive:
                archive.writestr('META-INF/container.xml',
                    '<container><rootfiles><rootfile full-path="ops/book.opf"/></rootfiles></container>')
                archive.writestr('OPS/book.opf',
                    '<package><manifest><item id="a" href="chapter.xhtml" '
                    'media-type="application/xhtml+xml"/></manifest>'
                    '<spine><itemref idref="a"/></spine></package>')
                archive.writestr('OPS/chapter.xhtml',
                    '<html xmlns="http://www.w3.org/1999/xhtml"><body><p>正文</p></body></html>')
            manifest = epub_chapters.build_bundle(source, output)
            self.assertEqual(len(manifest['chapters']), 1)
            chapter = (output / manifest['chapters'][0]['path']).read_text(encoding='utf-8')
            self.assertIn('正文', chapter)

    def test_search_indexes_visible_literal_references_without_second_decode(self):
        document = ('<html:html xmlns:html="http://www.w3.org/1999/xhtml">'
                    '<html:head><html:title>标题</html:title></html:head><html:body>'
                    '<html:p>保留 &amp;#0 和 &amp;nbsp; 与 &amp;amp; &amp;lt;b&amp;gt;</html:p>'
                    '<html:style>不能检索样式</html:style><html:noscript>不能检索备用脚本</html:noscript>'
                    '<html:p>真实空格&#160;尾部</html:p></html:body></html:html>')
        self.assertEqual(epub_chapters._chapter_text(document),
                         '标题 保留 &#0 和 &nbsp; 与 &amp; &lt;b&gt; 真实空格 尾部')
        self.assertEqual(epub_chapters._document_title(document), '标题')

    def test_bundle_text_title_and_search_use_one_entity_decode_from_served_xhtml(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary);source = root/'literal.epub';output = root/'bundle'
            with zipfile.ZipFile(source, 'w') as archive:
                archive.writestr('META-INF/container.xml', '<container><rootfiles><rootfile full-path="content.opf"/></rootfiles></container>')
                archive.writestr('content.opf', '<package><manifest><item id="a" href="chapter.xhtml" media-type="application/xhtml+xml"/></manifest><spine><itemref idref="a"/></spine></package>')
                archive.writestr('chapter.xhtml', '<html xmlns="http://www.w3.org/1999/xhtml"><head><title>Literal &amp;nbsp;</title></head><body><p>Visible &amp;#0 &amp;nbsp;</p></body></html>')
            manifest = epub_chapters.build_bundle(source, output)
            index = json.loads(gzip.decompress((output/'epub-search-index.json.gz').read_bytes()))
            # Existing title precedence prefers the first readable body block.
            self.assertEqual(manifest['chapters'][0]['title'], 'Visible &#0 &nbsp;')
            self.assertEqual(index['text_profile'], 'dom-text-v1')
            self.assertEqual(index['chapters'][0]['text'], 'Literal &nbsp; Visible &#0 &nbsp;')

    def test_cover_only_navigation_is_rebuilt_from_readable_chapters(self):
        records = [{"index": 1, "source_path": "titlepage.xhtml", "title": "Start", "clean": "<html/>"},
                   {"index": 2, "source_path": "book.xhtml", "title": "第一章 起点", "clean": "<html/>"},
                   {"index": 3, "source_path": "book2.xhtml", "title": "第二章 终点", "clean": "<html/>"}]
        toc = epub_chapters.bundle_toc(
            [{"title": "Start", "source_path": "titlepage.xhtml", "fragment": "", "depth": 0}], records)
        self.assertEqual([item["chapter"] for item in toc], [2, 3])
        self.assertEqual([item["title"] for item in toc], ["第一章 起点", "第二章 终点"])

    def test_real_navigation_is_kept_even_when_it_starts_at_the_cover(self):
        records = [{"index": 1, "source_path": "titlepage.xhtml", "title": "Cover", "clean": "<html/>"},
                   {"index": 2, "source_path": "a.xhtml", "title": "一", "clean": "<html/>"},
                   {"index": 3, "source_path": "b.xhtml", "title": "二", "clean": "<html/>"}]
        entries = [{"title": "Cover", "source_path": "titlepage.xhtml", "fragment": "", "depth": 0},
                   {"title": "一", "source_path": "a.xhtml", "fragment": "", "depth": 0},
                   {"title": "二", "source_path": "b.xhtml", "fragment": "", "depth": 0}]
        toc = epub_chapters.bundle_toc(entries, records)
        self.assertEqual([item["chapter"] for item in toc], [1, 2, 3])

    def test_written_search_profile_and_complete_text_are_checksum_bound(self):
        import hashlib
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            body = b'<html><body><p>literal &amp;nbsp; tail</p></body></html>'
            path = root / 'chapters/chapter-0001.xhtml'
            path.parent.mkdir();path.write_bytes(body)
            chapters = [dict(index=1, title='literal', path='chapters/chapter-0001.xhtml',
                             bytes=len(body), sha256=hashlib.sha256(body).hexdigest())]
            ref = epub_chapters.write_search_index(root, chapters)
            raw = (root / ref['path']).read_bytes()
            data = json.loads(gzip.decompress(raw))
            self.assertEqual(ref['text_profile'], 'dom-text-v1')
            self.assertEqual(data['text_profile'], ref['text_profile'])
            self.assertEqual(data['chapters'][0]['text'], 'literal &nbsp; tail')
            self.assertEqual(ref['sha256'], hashlib.sha256(raw).hexdigest())
            path.write_bytes(body + b'changed')
            with self.assertRaisesRegex(ValueError, 'chapter bytes differ'):
                epub_chapters.write_search_index(root, chapters)

    def build(self, navigation, *, nav=False, ncx=None, ncx_media='application/x-dtbncx+xml'):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        source = root / 'book.epub'
        with zipfile.ZipFile(source, 'w') as archive:
            archive.writestr('META-INF/container.xml', '<container><rootfiles><rootfile full-path="O/content.opf"/></rootfiles></container>')
            item = ('<item id="toc" href="nav.xhtml" properties="nav" media-type="application/xhtml+xml"/>' if nav else
                    '<item id="toc" href="toc.ncx" media-type="application/x-dtbncx+xml"/>')
            spine_toc = 'toc'
            if ncx is not None:
                spine_toc = 'alternate'
                item += f'<item id="alternate" href="alternate.ncx" media-type="{ncx_media}"/>'
                archive.writestr('O/alternate.ncx', ncx)
            archive.writestr('O/content.opf', '<package><manifest>' + item + '<item id="a" href="book.xhtml" media-type="application/xhtml+xml"/><item id="b" href="split.xhtml" media-type="application/xhtml+xml"/></manifest><spine toc="' + spine_toc + '"><itemref idref="a"/><itemref idref="b"/></spine></package>')
            archive.writestr('O/nav.xhtml' if nav else 'O/toc.ncx', navigation)
            archive.writestr('O/book.xhtml', '<html xmlns="http://www.w3.org/1999/xhtml"><head><title>Unknown Text</title></head><body><h1 id="卷一">第一卷</h1><p>前文</p><h2 id="day">一月三日</h2><p>正文</p></body></html>')
            archive.writestr('O/split.xhtml', '<html><body><p>没有独立目录项的续页正文</p></body></html>')
        return epub_chapters.build_bundle(source, root / 'bundle')

    def test_ncx_keeps_nested_targets_in_same_file_and_recovers_unknown_label(self):
        result = self.build('<ncx><navMap><navPoint><navLabel><text>第一卷</text></navLabel><content src="book.xhtml#%E5%8D%B7%E4%B8%80"/><navPoint><navLabel><text>Unknown Text</text></navLabel><content src="book.xhtml#day"/></navPoint></navPoint></navMap></ncx>')
        self.assertEqual(result['toc'], [
            dict(title='第一卷', chapter=1, fragment='卷一', depth=0),
            dict(title='一月三日', chapter=1, fragment='day', depth=1)])
        self.assertEqual(len(result['chapters']), 2)

    def test_epub3_uses_toc_only_and_keeps_unlinked_group(self):
        result = self.build('<html xmlns:epub="http://www.idpf.org/2007/ops"><body><nav epub:type="landmarks"><ol><li><a href="split.xhtml">正文</a></li></ol></nav><nav epub:type="toc"><ol><li><span>日记</span><ol><li><a href="book.xhtml#day">一月三日</a></li></ol></li></ol></nav></body></html>', nav=True)
        self.assertEqual(result['toc'], [dict(title='日记', chapter=1, fragment='day', depth=0),
                                         dict(title='一月三日', chapter=1, fragment='day', depth=1)])

    def test_ncx_repairs_html_named_entities_without_changing_xml_literals(self):
        nav = ('<ncx><navMap><navPoint><navLabel><text>First&nbsp;&amp; second &amp;nbsp;</text></navLabel>'
               '<content src="book.xhtml#day"/></navPoint></navMap></ncx>')
        self.assertEqual(self.build(nav)['toc'], [dict(title='First & second &nbsp;', chapter=1,
                                                       fragment='day', depth=0)])
        self.assertEqual(self.build(nav.replace('First&nbsp;', 'First&notDeclared;'))['toc'][0]['fragment'], '')
        self.assertEqual(epub_chapters._parse_navigation_xml(
            b'<ncx><first><![CDATA[&nbsp;]]></first><second>&nbsp;</second></ncx>')[0].text, '&nbsp;')

    def test_unusable_epub3_nav_does_not_mask_opf_ncx(self):
        nav = '<html><body><nav role="doc-toc"><ol><li><a href="dead.xhtml">Bad</a></li></ol></nav></body></html>'
        ncx = ('<ncx><navMap><navPoint><navLabel><text>一月三日</text></navLabel>'
               '<content src="book.xhtml#day"/></navPoint></navMap></ncx>')
        for media in ('application/x-dtbncx+xml', 'text/xml'):
            with self.subTest(media=media):
                self.assertEqual(self.build(nav, nav=True, ncx=ncx, ncx_media=media)['toc'],
                                 [dict(title='一月三日', chapter=1, fragment='day', depth=0)])

    def test_unrecoverable_navigation_uses_a_stable_fallback_title(self):
        result = self.build('<ncx><navMap><navPoint><navLabel><text>Unknown Text</text></navLabel><content src="book.xhtml#missing"/></navPoint></navMap></ncx>')
        self.assertEqual(result['toc'][0]['title'], '章节 1')

    def test_missing_navigation_fragment_uses_the_matching_heading(self):
        # The source anchor is gone, but the label names a heading in this chapter, so the
        # directory can still land on it instead of the chapter start.
        result = self.build('<ncx><navMap><navPoint><navLabel><text>第一卷</text></navLabel><content src="book.xhtml#missing"/></navPoint></navMap></ncx>')
        self.assertEqual(result['toc'], [dict(title='第一卷', chapter=1, fragment='卷一', depth=0)])

    def test_unresolvable_navigation_fragment_falls_back_to_chapter_start(self):
        result = self.build('<ncx><navMap><navPoint><navLabel><text>不相干的标题</text></navLabel><content src="book.xhtml#missing"/></navPoint></navMap></ncx>')
        self.assertEqual(result['toc'], [dict(title='不相干的标题', chapter=1, fragment='', depth=0)])

    def test_shared_footnote_anchor_is_replaced_by_the_named_heading(self):
        # Several entries pointing at one in-page footnote anchor (duokan "note1") must land
        # on their own heading, not on the first verse that owns that anchor.
        navigation = ('<ncx><navMap>'
                      '<navPoint><navLabel><text>一月三日</text></navLabel><content src="book.xhtml#day"/></navPoint>'
                      '<navPoint><navLabel><text>第二卷</text></navLabel><content src="book.xhtml#day"/></navPoint>'
                      '</navMap></ncx>')
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        source = root / 'book.epub'
        with zipfile.ZipFile(source, 'w') as archive:
            archive.writestr('META-INF/container.xml', '<container><rootfiles><rootfile full-path="O/content.opf"/></rootfiles></container>')
            archive.writestr('O/content.opf', '<package><manifest><item id="toc" href="toc.ncx" media-type="application/x-dtbncx+xml"/><item id="a" href="book.xhtml" media-type="application/xhtml+xml"/></manifest><spine toc="toc"><itemref idref="a"/></spine></package>')
            archive.writestr('O/toc.ncx', navigation)
            archive.writestr('O/book.xhtml', '<html xmlns="http://www.w3.org/1999/xhtml"><body>'
                                            '<h1 id="day">一月三日</h1><p>正文</p>'
                                            '<h1 id="two">第二卷</h1><p>后文</p></body></html>')
        result = epub_chapters.build_bundle(source, root / 'bundle')
        self.assertEqual(result['toc'], [
            dict(title='一月三日', chapter=1, fragment='day', depth=0),
            dict(title='第二卷', chapter=1, fragment='two', depth=0)])

    def test_navigation_entry_moves_to_the_chapter_that_owns_its_label(self):
        # A converted MOBI can point every entry at one footnote anchor in the wrong
        # document; the label must decide the destination.
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / 'book.epub'
            navigation = ('<ncx><navMap>'
                          '<navPoint><navLabel><text>第二首</text></navLabel><content src="one.xhtml#note1"/></navPoint>'
                          '<navPoint><navLabel><text>第一首</text></navLabel><content src="one.xhtml#note1"/></navPoint>'
                          '</navMap></ncx>')
            with zipfile.ZipFile(source, 'w') as archive:
                archive.writestr('META-INF/container.xml', '<container><rootfiles><rootfile full-path="content.opf"/></rootfiles></container>')
                archive.writestr('content.opf', '<package><manifest><item id="toc" href="toc.ncx" media-type="application/x-dtbncx+xml"/><item id="a" href="one.xhtml" media-type="application/xhtml+xml"/><item id="b" href="two.xhtml" media-type="application/xhtml+xml"/></manifest><spine toc="toc"><itemref idref="a"/><itemref idref="b"/></spine></package>')
                archive.writestr('toc.ncx', navigation)
                archive.writestr('one.xhtml', '<html xmlns="http://www.w3.org/1999/xhtml"><body>'
                                              '<h1 id="note1">第一首</h1><p>甲</p></body></html>')
                archive.writestr('two.xhtml', '<html xmlns="http://www.w3.org/1999/xhtml"><body>'
                                              '<h1 title="第二首" id="t2"></h1><p>乙</p></body></html>')
            result = epub_chapters.build_bundle(source, root / 'bundle')
            self.assertEqual([(item['title'], item['chapter']) for item in result['toc']],
                             [('第二首', 2), ('第一首', 1)])

    def test_rebuilds_misplaced_volume_and_alias_from_two_navigation_signals(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / 'book.epub'
            with zipfile.ZipFile(source, 'w') as archive:
                archive.writestr('META-INF/container.xml', '<container><rootfiles><rootfile full-path="O/book.opf"/></rootfiles></container>')
                pages = {
                    'contents': '<h1>Contents</h1><a href="previous.xhtml#appendix">Appendix</a>'
                                '<a href="volume.xhtml#opening%3A2">第二卷</a>',
                    'old': '<p id="cross-volume">Early material</p>',
                    'previous': '<h1 id="appendix">Appendix</h1>',
                    'volume': '<main id="opening:2"><img src="cover.png"/></main><h1 id="late">第二卷</h1>',
                }
                items = ''.join(f'<item id="{p}" href="{p}.xhtml" media-type="application/xhtml+xml"/>' for p in pages)
                refs = ''.join(f'<itemref idref="{p}"/>' for p in pages)
                archive.writestr('O/book.opf', '<package><manifest>' + items +
                                 '<item id="toc" href="toc.ncx" media-type="application/x-dtbncx+xml"/>'
                                 '</manifest><spine toc="toc">' + refs + '</spine></package>')
                for page, body in pages.items():
                    archive.writestr(f'O/{page}.xhtml', f'<html><body>{body}</body></html>')
                archive.writestr('O/toc.ncx', '''<ncx><navMap>
                    <navPoint><navLabel>Contents</navLabel><content src="contents.xhtml"/></navPoint>
                    <navPoint><navLabel>Appendix</navLabel><content src="previous.xhtml#appendix"/></navPoint>
                    <navPoint><navLabel>第二卷</navLabel><content src="old.xhtml#cross-volume"/>
                        <navPoint><navLabel>Cover</navLabel><content src="old.xhtml#cross-volume"/></navPoint>
                        <navPoint><navLabel>Title page</navLabel><content src="volume.xhtml"/></navPoint>
                    </navPoint></navMap></ncx>''')
            bundle = root / 'bundle'
            manifest = epub_chapters.build_bundle(source, bundle)
            self.assertEqual([(row['chapter'], row['fragment'], row['depth']) for row in manifest['toc']],
                             [(1, '', 0), (3, 'appendix', 0), (4, 'opening:2', 0),
                              (4, 'opening:2', 1), (4, '', 1)])
            contents = (bundle / manifest['chapters'][0]['path']).read_text()
            self.assertIn('href="chapter-0004.xhtml#opening%3A2"', contents)

    def test_volume_repair_rejects_conflicting_evidence_and_forward_valid_target(self):
        from scripts.ebook_toc_evidence import repair_volume_targets
        entries = [dict(title=title, depth=depth, source_path=path, fragment=fragment)
                   for title, depth, path, fragment in [('Contents', 0, 'toc', ''),
                       ('Appendix', 0, 'end', ''), ('Volume II', 0, 'old', 'old'),
                       ('Cover', 1, 'old', 'old'), ('Title', 1, 'new', '')]]
        order = {'toc': 1, 'old': 2, 'end': 3, 'cover': 4, 'new': 5}
        documents = {'old': '<p id="old"/>', 'new': '<h1 id="new"/>', 'cover': '<img/>'}
        def repair(rows, links, **changes):
            contents = '<body><a href="end">Appendix</a>' + links + '</body>'
            return repair_volume_targets(rows, {**documents, **changes, 'toc': contents},
                                         order, lambda _, href: href.partition('#')[0])
        href = '<a href="new#new">Volume II</a>'
        self.assertEqual(repair(entries, href)[2]['fragment'], 'new')
        for links, row_changes, doc_changes in [
            (href + '<a href="old#old">Volume II</a>', {}, {}),
            (href, {4: dict(entries[4], source_path='old')}, {}),
            (href, {2: dict(entries[2], source_path='cover', fragment='')}, {}),
            (href, {}, {'new': '<body><h1 id="new"/><a name="new"/></body>'}),
            ('<a href="new#missing">Volume II</a>', {}, {}),
        ]:
            rows = [row_changes.get(i, row) for i, row in enumerate(entries)]
            with self.subTest(links=links, changes=row_changes, docs=doc_changes):
                self.assertEqual(repair(rows, links, **doc_changes), rows)

    def test_volume_contents_page_links_to_independent_child_in_next_spine_item(self):
        from scripts.ebook_toc_evidence import repair_volume_targets
        rows = [dict(title=name, depth=depth, source_path=path, fragment=frag)
                for name, depth, path, frag in [('Volume I', 0, 'first', ''), ('Appendix', 1, 'end', ''),
                    ('Volume II', 0, 'old', ''), ('Start of II', 1, 'new', 'page')]]
        order = {'contents': 2, 'first': 5, 'old': 7, 'end': 11, 'index': 13, 'new': 14}
        docs = {'contents': '<body><a href="first">Volume I</a><a href="index#contents">Volume II</a></body>',
                'index': '<body id="contents"><a href="new#page">Start of II</a></body>',
                'new': '<h1 id="page">Start of II</h1>'}
        def repair():
            return repair_volume_targets(rows, docs, order, lambda _, href: href.partition('#')[0])
        rebuilt = repair()
        self.assertEqual(rebuilt[2], dict(rows[2], source_path='index', fragment='contents'))
        self.assertEqual(rebuilt[3], rows[3])
        docs['index'] = '<body id="contents"><a href="new#other">Start of II</a></body>'
        self.assertEqual(repair(), rows)

    def test_unique_explicit_target_wins_over_repeated_or_remote_heading(self):
        records = [dict(index=1, source_path='one.xhtml', title='One', clean=(
            '<body><h1 id="early">Repeat</h1><h1 id="late">Repeat</h1>'
            '<p id="custom">Intentional destination</p></body>')),
            dict(index=2, source_path='two.xhtml', title='Two', clean='<h1 id="label">Other label</h1>')]
        entries = [dict(title=title, source_path='one.xhtml', fragment=fragment, depth=0)
                   for title, fragment in [('Repeat', 'late'), ('Other label', 'custom')]]
        relocated = epub_chapters.relocate_toc_entries(entries, records)
        self.assertEqual(relocated, entries)
        self.assertEqual([item['fragment'] for item in epub_chapters.bundle_toc(relocated, records)], ['late', 'custom'])

    def test_published_manifest_keeps_verified_chm_anchor_with_repeated_heading(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            source = root / 'verified.epub'
            with zipfile.ZipFile(source, 'w') as archive:
                archive.writestr('META-INF/container.xml', '<container><rootfiles><rootfile full-path="book.opf"/></rootfiles></container>')
                archive.writestr('book.opf', '<package><manifest>'
                                 '<item id="m" href="merged.xhtml" media-type="application/xhtml+xml"/>'
                                 '<item id="n" href="nav.xhtml" media-type="application/xhtml+xml" properties="nav"/>'
                                 '</manifest><spine><itemref idref="m"/></spine></package>')
                archive.writestr('nav.xhtml', '<html xmlns:epub="http://www.idpf.org/2007/ops"><body>'
                                 '<nav epub:type="toc"><ol><li><a href="merged.xhtml#section-2">重复</a></li></ol>'
                                 '</nav></body></html>')
                archive.writestr('merged.xhtml', '<html><body><section id="section-1"><h1 id="early">重复</h1>'
                                 '<p>前一节</p></section><section id="section-2"><h1 id="late">重复</h1>'
                                 '<p>后一节</p></section></body></html>')
            bundle = root / 'bundle'
            epub_chapters.build_bundle(source, bundle, preserve_toc_targets=True)
            manifest = json.loads((bundle / 'chapter-manifest.json').read_text())
            self.assertEqual([(item['chapter'], item['fragment']) for item in manifest['toc']], [(1, 'section-2')])

    def test_merged_chm_relocation_preserves_same_document_source_anchor(self):
        # The title may occur far inside a merged file. Rediscovering the same
        # document must not discard its independently valid page destination.
        clean=('<html><body><section id="chm-page-4"><h1 title="抗日战争胜利后的新形势">'
               '</h1><p>正文</p></section></body></html>')
        records=[{'index':1,'source_path':'merged.xhtml','clean':clean,'title':'合并正文'}]
        entries=[{'title':'抗日战争胜利后的新形势','source_path':'merged.xhtml',
                  'fragment':'chm-page-4','depth':0}]
        relocated = epub_chapters.relocate_toc_entries(entries, records)
        self.assertEqual(relocated[0]['fragment'],'chm-page-4')
        self.assertEqual(epub_chapters.bundle_toc(relocated,records)[0]['fragment'],'chm-page-4')

    def test_merged_chm_missing_toc_fragment_requires_one_existing_inline_target(self):
        clean=('<html><body><section id="chm-page-0">'
               '<a href="#chm-page-4">目录第一篇</a><a href="#chm-page-5">目录第二篇</a>'
               '<a href="#chm-page-4">歧义</a><a href="#chm-page-5">歧义</a>'
               '<a href="#chm-page-99">缺失目标</a>'
               '<a href="#chm-page-4">有效与缺失冲突</a><a href="#chm-page-99">有效与缺失冲突</a></section>'
               '<section id="chm-page-4"><p>正文一</p></section>'
               '<section id="chm-page-5"><p>正文二</p></section></body></html>')
        records=[{'index':1,'source_path':'chm-fallback.html','clean':clean,'title':'正文'}]
        entries=[{'title':title,'source_path':'chm-fallback.html','fragment':fragment,'depth':0}
                 for title,fragment in [('目录第一篇',''),('目录第二篇',''),('歧义',''),
                                        ('缺失目标',''),('保留来源','chm-page-5'),('有效与缺失冲突','')]]
        toc=epub_chapters.bundle_toc(entries,records)
        self.assertEqual([item['fragment'] for item in toc],['chm-page-4','chm-page-5','','','chm-page-5',''])
        other=[{**records[0],'source_path':'unrelated.html'}]
        self.assertEqual(epub_chapters.bundle_toc([{**entries[0],'source_path':'unrelated.html'}],other)[0]['fragment'],'')

    def test_self_closing_heading_title_is_read(self):
        self.assertEqual(epub_chapters._chapter_headings('<html:body><html:h1 title="第一首" id="a" />'
                                                         '<html:p>正文</html:p></html:body>'), ['第一首'])

    def test_manifest_rejects_bad_navigation_target(self):
        result = self.build('<ncx><navMap/></ncx>')
        result['toc'] = [dict(title='错误', chapter=3, depth=0, fragment='')]
        with self.assertRaisesRegex(ValueError, 'TOC entry'):
            reader_assets.validate_chapter_manifest(result)

    def test_plain_directory_paragraphs_link_to_matching_chapters(self):
        navigation = '<ncx><navMap><navPoint><navLabel><text>第一篇</text></navLabel><content src="book.xhtml"/></navPoint><navPoint><navLabel><text>第二篇</text></navLabel><content src="split.xhtml#section%3A2"/></navPoint></navMap></ncx>'
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        source = root / 'book.epub'
        with zipfile.ZipFile(source, 'w') as archive:
            archive.writestr('META-INF/container.xml', '<container><rootfiles><rootfile full-path="O/content.opf"/></rootfiles></container>')
            archive.writestr('O/content.opf', '<package><manifest><item id="toc" href="toc.ncx" media-type="application/x-dtbncx+xml"/><item id="a" href="book.xhtml" media-type="application/xhtml+xml"/><item id="b" href="split.xhtml" media-type="application/xhtml+xml"/></manifest><spine toc="toc"><itemref idref="a"/><itemref idref="b"/></spine></package>')
            archive.writestr('O/toc.ncx', navigation)
            archive.writestr('O/book.xhtml', '<html><body><h1>目录</h1><p>第一篇</p><p>第二篇</p><p>没有匹配</p></body></html>')
            archive.writestr('O/split.xhtml', '<html><body><h1 id="section:2">第二篇</h1><p>正文</p></body></html>')
        bundle = root / 'bundle'
        epub_chapters.build_bundle(source, bundle)
        text = (bundle / 'chapters/chapter-0001.xhtml').read_text(encoding='utf-8')
        self.assertIn('href="chapter-0001.xhtml"', text)
        self.assertIn('href="chapter-0002.xhtml#section%3A2"', text)
        self.assertIn('>没有匹配</', text)

    def test_plain_directory_does_not_overwrite_duplicate_labels_or_existing_links(self):
        records = [dict(title='目录', source_path='toc.xhtml'), dict(title='Same', source_path='a.xhtml'),
                   dict(title='Same', source_path='b.xhtml'), dict(title='Unique', source_path='c.xhtml'),
                   dict(title='Other', source_path='d.xhtml')]
        paths = {row['source_path']: row['source_path'] for row in records}
        plain = '<html:p>Same</html:p><html:p>Unique</html:p>'
        linked = epub_chapters.link_inline_toc(plain, records[0], paths, records, [])
        self.assertIn('<html:p>Same</html:p>', linked)
        self.assertIn('<a href="c.xhtml">Unique</a>', linked)
        existing = '<html:a href="a.xhtml#verified">Same</html:a>' + plain
        self.assertEqual(epub_chapters.link_inline_toc(existing, records[0], paths, records, []), existing)

    def test_unsafe_epub_paths_are_omitted_without_losing_valid_spine_content(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "unsafe-paths.epub"
            with zipfile.ZipFile(source, "w") as archive:
                archive.writestr(
                    "META-INF/container.xml",
                    '<container><rootfiles><rootfile full-path="O/content.opf"/></rootfiles></container>')
                archive.writestr(
                    "O/content.opf",
                    '<package><manifest>'
                    '<item id="toc" href="toc.ncx" media-type="application/x-dtbncx+xml"/>'
                    '<item id="outside" href="../../outside.xhtml" media-type="application/xhtml+xml"/>'
                    '<item id="book" href="book.xhtml" media-type="application/xhtml+xml"/>'
                    '</manifest><spine><itemref idref="outside"/><itemref idref="book"/></spine></package>')
                archive.writestr(
                    "O/toc.ncx",
                    '<ncx><navMap><navPoint><navLabel><text>Bad</text></navLabel>'
                    '<content src="../../outside.xhtml"/></navPoint></navMap></ncx>')
                archive.writestr(
                    "O/book.xhtml",
                    '<html><body><p>保留的正文</p><img src="../../../../outside.png"/>'
                    '<a href="../../../../outside.xhtml">越界链接</a></body></html>')
                archive.writestr("../outside.xhtml", "<html><body>must not read</body></html>")
                archive.writestr("../../outside.png", b"must not copy")

            bundle = root / "bundle"
            result = epub_chapters.build_bundle(source, bundle)
            self.assertEqual(len(result["chapters"]), 1)
            chapter = (bundle / result["chapters"][0]["path"]).read_text(encoding="utf-8")
            self.assertIn("保留的正文", chapter)
            self.assertNotIn("src=", chapter)
            self.assertNotIn("outside.xhtml", chapter)
            self.assertNotIn("must not read", chapter)
            self.assertFalse((bundle / "resources").exists())


class InlineNavigationRepairTests(unittest.TestCase):
    def test_inbook_contents_links_fill_missing_and_pagebreak_anchors(self):
        from scripts.ebook_toc_evidence import repair_inline_navigation_targets
        documents = {
            'contents.xhtml': '<html:html xmlns:html="http://www.w3.org/1999/xhtml"><html:body>'
                              '<html:a href="one.xhtml#later">One</html:a>'
                              '<html:a href="two.xhtml#end">Two</html:a></html:body></html:html>',
            'one.xhtml': '<html:html xmlns:html="http://www.w3.org/1999/xhtml"><html:body>'
                         '<html:p id="page"/> <html:h2 id="later">One</html:h2></html:body></html:html>',
            'two.xhtml': '<html:html xmlns:html="http://www.w3.org/1999/xhtml"><html:body>'
                         '<html:h2 id="end">Two</html:h2></html:body></html:html>',
        }
        entries = [
            dict(title='Contents', depth=0, source_path='contents.xhtml', fragment='directory'),
            dict(title='One', depth=0, source_path='one.xhtml', fragment='page'),
            dict(title='Two', depth=0, source_path='two.xhtml', fragment=''),
        ]
        order = {'contents.xhtml': 1, 'one.xhtml': 2, 'two.xhtml': 3}
        repaired = repair_inline_navigation_targets(
            entries, documents, order, lambda path, href: href.partition('#')[0])
        self.assertEqual(repaired[1]['fragment'], 'later')
        self.assertEqual(repaired[2]['fragment'], 'end')
        self.assertEqual(repaired[0]['fragment'], 'directory')

    def test_inline_navigation_skips_ambiguous_or_delegated_entries(self):
        from scripts.ebook_toc_evidence import repair_inline_navigation_targets
        documents = {
            'contents.xhtml': '<html><body>'
                              '<a href="one.xhtml#a">One</a><a href="one.xhtml#b">One</a>'
                              '<a href="two.xhtml#end">Two</a></body></html>',
            'one.xhtml': '<html><body><p id="a"/><p id="b"/></body></html>',
            'two.xhtml': '<html><body><p id="end"/></body></html>',
        }
        entries = [
            dict(title='Contents', depth=0, source_path='contents.xhtml', fragment=''),
            dict(title='One', depth=0, source_path='one.xhtml', fragment=''),
            dict(title='Two', depth=0, source_path='two.xhtml', fragment=''),
        ]
        order = {'contents.xhtml': 1, 'one.xhtml': 2, 'two.xhtml': 3}
        repaired = repair_inline_navigation_targets(
            entries, documents, order, lambda path, href: href.partition('#')[0])
        self.assertEqual(repaired[1]['fragment'], '')
        self.assertEqual(repaired[2]['fragment'], 'end')
        verified = [dict(row) for row in entries]
        verified[2]['verified_target'] = True
        self.assertEqual(repair_inline_navigation_targets(
            verified, documents, order, lambda path, href: href.partition('#')[0])[2]['fragment'], '')
        repeated = [dict(row) for row in entries]
        repeated.append(dict(title='One', depth=0, source_path='two.xhtml', fragment=''))
        self.assertEqual(repair_inline_navigation_targets(
            repeated, documents, order, lambda path, href: href.partition('#')[0])[1]['fragment'], '')

    def test_build_bundle_uses_explicit_inbook_contents_target_over_lost_ncx_anchor(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); source = root / 'book.epub'
            with zipfile.ZipFile(source, 'w') as archive:
                archive.writestr('META-INF/container.xml', '<container><rootfiles><rootfile full-path="O/content.opf"/></rootfiles></container>')
                archive.writestr('O/content.opf', '<package><manifest>'
                                 '<item id="toc" href="toc.ncx" media-type="application/x-dtbncx+xml"/>'
                                 '<item id="contents" href="contents.xhtml" media-type="application/xhtml+xml"/>'
                                 '<item id="one" href="one.xhtml" media-type="application/xhtml+xml"/>'
                                 '<item id="two" href="two.xhtml" media-type="application/xhtml+xml"/>'
                                 '</manifest><spine toc="toc"><itemref idref="contents"/><itemref idref="one"/><itemref idref="two"/></spine></package>')
                archive.writestr('O/toc.ncx', '<ncx><navMap>'
                                 '<navPoint><navLabel><text>Contents</text></navLabel><content src="contents.xhtml"/></navPoint>'
                                 '<navPoint><navLabel><text>One</text></navLabel><content src="one.xhtml"/></navPoint>'
                                 '<navPoint><navLabel><text>Two</text></navLabel><content src="two.xhtml"/></navPoint>'
                                 '</navMap></ncx>')
                archive.writestr('O/contents.xhtml', '<html xmlns="http://www.w3.org/1999/xhtml"><body>'
                                 '<a href="one.xhtml#later">One</a><a href="two.xhtml#end">Two</a></body></html>')
                archive.writestr('O/one.xhtml', '<html xmlns="http://www.w3.org/1999/xhtml"><body><p id="page"/><h2 id="later">One</h2></body></html>')
                archive.writestr('O/two.xhtml', '<html xmlns="http://www.w3.org/1999/xhtml"><body><h2 id="end">Two</h2></body></html>')
            result = epub_chapters.build_bundle(source, root / 'bundle')
            by_title = {row['title']: row for row in result['toc']}
            self.assertEqual(by_title['One']['fragment'], 'later')
            self.assertEqual(by_title['Two']['fragment'], 'end')


class EbookChapterRepairTests(unittest.TestCase):
    def bundle(self, chapter, ncx):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        source = root / 'book.epub'
        with zipfile.ZipFile(source, 'w') as archive:
            archive.writestr('META-INF/container.xml',
                             '<container><rootfiles><rootfile full-path="O/content.opf"/></rootfiles></container>')
            archive.writestr('O/content.opf',
                             '<package><manifest>'
                             '<item id="toc" href="toc.ncx" media-type="application/x-dtbncx+xml"/>'
                             '<item id="a" href="book.xhtml" media-type="application/xhtml+xml"/>'
                             '</manifest><spine toc="toc"><itemref idref="a"/></spine></package>')
            archive.writestr('O/toc.ncx', ncx)
            archive.writestr('O/book.xhtml', chapter)
        bundle = root / 'bundle'
        return epub_chapters.build_bundle(source, bundle), bundle

    def test_sanitize_xml_document_repairs_named_entities_and_missing_prefixes(self):
        clean = convert_reader_assets.sanitize_xml_document(
            '<html xmlns="http://www.w3.org/1999/xhtml" xml:lang="zh"><head/><body id="s">'
            '<p>A&nbsp;B&ndash;C</p><o:p>text</o:p></body></html>')
        self.assertIn('A\u00a0B\u2013C', clean)
        self.assertIn('text', clean)

    def test_package_xml_strips_control_bytes_and_keeps_reserved_xml_prefix(self):
        root = epub_chapters._parse_package_xml(b'<package><title>\x1a</title></package>')
        self.assertFalse(root[0].text)
        repaired = epub_chapters._parse_package_xml(b'<html xml:lang="zh"><svg:svg/></html>')
        self.assertEqual(repaired.tag, 'html')

    def test_package_xml_ignores_double_hyphen_inside_comments(self):
        root = epub_chapters._parse_package_xml(
            b'<package><metadata><!-- title -- series --><title>ok</title></metadata></package>')
        self.assertEqual(root.find('metadata/title').text, 'ok')

    def test_chapter_bundle_keeps_first_occurrence_of_duplicate_anchor(self):
        ncx = ('<ncx><navMap><navPoint><navLabel><text>Chapter</text></navLabel>'
               '<content src="book.xhtml#H"/></navPoint></navMap></ncx>')
        chapter = ('<html xmlns="http://www.w3.org/1999/xhtml"><body id="X"><div id="X"/>'
                   '<h2 id="H">Chapter</h2><p id="H">Again</p></body></html>')
        manifest, bundle = self.bundle(chapter, ncx)
        self.assertEqual(manifest['toc'][0]['fragment'], 'H')
        served = (bundle / manifest['chapters'][0]['path']).read_text()
        self.assertEqual(served.count('id="X"'), 1)
        self.assertEqual(served.count('id="H"'), 1)

    def test_chapter_bundle_moves_content_outside_body_into_body(self):
        ncx = ('<ncx><navMap><navPoint><navLabel><text>Chapter</text></navLabel>'
               '<content src="book.xhtml#c"/></navPoint></navMap></ncx>')
        chapter = ('<html xmlns="http://www.w3.org/1999/xhtml"><head/><body/>'
                   '<html><div/><h2 id="c">Chapter</h2></html></html>')
        manifest, bundle = self.bundle(chapter, ncx)
        self.assertEqual(manifest['toc'][0]['fragment'], 'c')
        served = (bundle / manifest['chapters'][0]['path']).read_text()
        anchors = reader_kindle_native._document_anchors(served)
        self.assertEqual(anchors['c'], 1)

    def test_malformed_html_chapter_keeps_body_anchor_in_valid_document(self):
        ncx = ('<ncx><navMap><navPoint><navLabel><text>Chapter</text></navLabel>'
               '<content src="book.xhtml#chapter-1"/></navPoint></navMap></ncx>')
        chapter = ('<!DOCTYPE html><html xmlns="http://www.w3.org/1999/xhtml">'
                   '<head><title>Chapter</title></head>'
                   '<body id="chapter-1"><p>first<br>second</p>'
                   '<p>保留的正文<script>bad()</script></p></body></html>')
        manifest, bundle = self.bundle(chapter, ncx)
        self.assertEqual(manifest['toc'][0]['fragment'], 'chapter-1')
        served = (bundle / manifest['chapters'][0]['path']).read_text(encoding='utf-8')
        anchors = reader_kindle_native._document_anchors(served)
        self.assertEqual(anchors['chapter-1'], 1)
        self.assertIn('保留的正文', served)
        self.assertNotIn('<script', served)

    def test_anchored_single_file_navigation_is_not_replaced_as_cover_only(self):
        records = [
            {'index': 1, 'source_path': 'part0001.xhtml', 'title': '封面',
             'clean': '<html><body><h2 id="a">封面</h2><h2 id="b">编辑说明</h2></body></html>'},
            {'index': 2, 'source_path': 'end.xhtml', 'title': '后记', 'clean': '<html/>'},
        ]
        entries = [
            {'title': '封面', 'source_path': 'part0001.xhtml', 'fragment': 'a', 'depth': 0},
            {'title': '编辑说明', 'source_path': 'part0001.xhtml', 'fragment': 'b', 'depth': 0},
        ]
        toc = epub_chapters.bundle_toc(entries, records)
        self.assertEqual([item['chapter'] for item in toc], [1, 1])


if __name__ == '__main__':
    unittest.main()
