import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock
import zipfile

from scripts import epub_chapters, reader_kindle_native as native


class KindleNativeNavigationTests(unittest.TestCase):
    def fixture(self, path, *, flatten=False, duplicate=False, empty=False, malformed=False, nested=False):
        with zipfile.ZipFile(path, 'w') as z:
            z.writestr('META-INF/container.xml', '<container><rootfiles><rootfile full-path="p.opf"/></rootfiles></container>')
            z.writestr('p.opf', '<package><manifest><item id="a" href="a.xhtml" media-type="application/xhtml+xml"/><item id="n" href="toc.ncx" media-type="application/x-dtbncx+xml"/></manifest><spine toc="n"><itemref idref="a"/></spine></package>')
            row = '<navPoint><navLabel><text>Part</text></navLabel><content src="a.xhtml#A"/>'
            child = '<navPoint><navLabel><text>Same title</text></navLabel><content src="a.xhtml' + ('' if empty else '#B') + '"/></navPoint>'
            tree = row + '</navPoint>' + child if flatten else row + child + '</navPoint>'
            z.writestr('toc.ncx', '<ncx><navMap>' + tree + '</navMap></ncx>')
            chapter = ('<html><body><h1 id="A">Part</h1><p id="B">Same title</p>' +
                       ('<a name="B"/>' if duplicate else '') + '</body></html>')
            if nested:
                chapter = ('<html><body><h1 id="A">Part</h1>'
                           '<aside id="B"><a id="B" href="#A">Same title</a></aside></body></html>')
            z.writestr('a.xhtml', '<html><body><p id="A">Part<p id="B">Same title</body></html>'
                       if malformed else chapter)

    def test_exact_output_and_bundle_keep_source_order_depth_and_target(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); f = root/'book.epub'; self.fixture(f)
            with zipfile.ZipFile(f) as z:
                source, _ = native._navigation(z)
            self.assertEqual([(r['title'],r['depth'],r['fragment']) for r in source],
                             [('Part',0,'A'),('Same title',1,'B')])
            self.assertEqual(native.verify_output(source, f), source)
            bundle = root/'bundle'; result = epub_chapters.build_bundle(f, bundle, preserve_toc_targets=True)
            native.verify_bundle(source, bundle, result)
            result['toc'][1]['depth'] = 0
            with self.assertRaisesRegex(ValueError, 'identity did not survive'):
                native.verify_bundle(source, bundle, result)

    def test_wrong_hierarchy_or_ambiguous_target_is_held(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); source_file = root/'source.epub'; self.fixture(source_file)
            with zipfile.ZipFile(source_file) as z:
                source, _ = native._navigation(z)
            for defect in ('flatten','duplicate'):
                target = root/(defect+'.epub'); self.fixture(target, **{defect:True})
                with self.subTest(defect=defect), self.assertRaises(ValueError):
                    native.verify_output(source, target)

    def test_calibre_elided_fragment_recovers_only_exact_anchor_in_selected_file(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root/'source.epub'
            self.fixture(source)
            with zipfile.ZipFile(source) as z:
                native_rows, _ = native._navigation(z)
            split = root/'split.epub'
            self.fixture(split, empty=True)
            restored = native.verify_output(native_rows, split)
            self.assertEqual(restored, native_rows)
            bundle = root/'bundle'
            emitted = epub_chapters.build_bundle(split, bundle, preserve_toc_targets=True, verified_toc=restored)
            native.verify_bundle(native_rows, bundle, emitted)
            self.assertEqual(emitted['toc'][1]['fragment'], 'B')
            wrong = root/'wrong.epub'
            self.fixture(wrong, empty=True, duplicate=True)
            with self.assertRaisesRegex(ValueError, 'absent|missing or ambiguous'):
                native.verify_output(native_rows, wrong)

    def test_nested_duplicate_anchor_keeps_the_outer_destination(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root/'source.epub'; self.fixture(source)
            with zipfile.ZipFile(source) as z:
                source_rows, _ = native._navigation(z)
            target = root/'nested.epub'; self.fixture(target, nested=True)
            self.assertEqual(native.verify_output(source_rows, target), source_rows)
            bundle = root/'bundle'
            manifest = epub_chapters.build_bundle(target, bundle, preserve_toc_targets=True,
                                                  verified_toc=source_rows)
            native.verify_bundle(source_rows, bundle, manifest)
            served = (bundle / manifest['chapters'][0]['path']).read_text()
            self.assertEqual(served.count('id="B"'), 1)

    def test_page_start_only_allowed_if_the_body_path_did_not_change(self):
        with tempfile.TemporaryDirectory() as directory:
            f = Path(directory)/'book.epub'; self.fixture(f, empty=True)
            with zipfile.ZipFile(f) as z:
                source, _ = native._navigation(z)
            with self.assertRaisesRegex(ValueError, 'provable XHTML anchor'):
                native.verify_output(source, f)
            self.assertEqual(native.verify_output(source, f, exact_paths=True), source)

    def test_malformed_destination_xhtml_is_a_candidate_error(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root/'source.epub'; self.fixture(source)
            with zipfile.ZipFile(source) as z:
                rows, _ = native._navigation(z)
            broken = root/'broken.epub'; self.fixture(broken, malformed=True)
            with self.assertRaisesRegex(ValueError, 'destination XHTML is malformed'):
                native.verify_output(rows, broken)

    def test_malformed_navigation_xml_is_a_candidate_error(self):
        with tempfile.TemporaryDirectory() as directory:
            broken = Path(directory)/'broken.epub'; self.fixture(broken)
            with zipfile.ZipFile(broken) as source:
                entries = {name: source.read(name) for name in source.namelist()}
            with zipfile.ZipFile(broken, 'w') as target:
                for name, content in entries.items():
                    target.writestr(name, '<container><rootfiles>' if name == 'META-INF/container.xml' else content)
            with zipfile.ZipFile(broken) as archive, self.assertRaisesRegex(
                    ValueError, 'navigation XML is malformed'):
                native._navigation(archive)

    def test_unpacker_and_converter_failures_are_candidate_errors(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); source = root/'source.mobi'; source.write_bytes(b'x')
            unpacker = root/'kindleunpack.py'; unpacker.write_text('')
            work = root/'work'; work.mkdir()
            with mock.patch.object(native.subprocess, 'run',
                                   side_effect=subprocess.CalledProcessError(1, ['x'])):
                with self.assertRaisesRegex(ValueError, 'unpacker failed'):
                    native.convert(source, work, unpacker)
            def fake_run(command, **kwargs):
                if command[0] == native.sys.executable:
                    package = Path(command[-1])/'mobi7'; package.mkdir(parents=True)
                    (package/'content.opf').write_text(
                        '<package><manifest><item id="a" href="a.xhtml"/>'
                        '<item id="n" href="toc.ncx"/></manifest>'
                        '<spine toc="n"><itemref idref="a"/></spine></package>')
                    (package/'toc.ncx').write_text(
                        '<ncx><navMap><navPoint><navLabel><text>Part</text></navLabel>'
                        '<content src="a.xhtml#A"/></navPoint></navMap></ncx>')
                    (package/'a.xhtml').write_text(
                        '<html><body><h1 id="A">Part</h1></body></html>')
                    return
                raise subprocess.CalledProcessError(1, command)
            work2 = root/'work2'; work2.mkdir()
            with mock.patch.object(native.subprocess, 'run', side_effect=fake_run):
                with self.assertRaisesRegex(ValueError, 'conversion failed'):
                    native.convert(source, work2, unpacker)

    def test_opf_navigation_reads_legacy_non_utf8_html(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root/'content.opf').write_text(
                '<package><manifest><item id="a" href="a.xhtml"/>'
                '<item id="n" href="toc.ncx"/></manifest>'
                '<spine toc="n"><itemref idref="a"/></spine></package>')
            (root/'toc.ncx').write_text(
                '<ncx><navMap><navPoint><navLabel><text>Part</text></navLabel>'
                '<content src="a.xhtml#filepos1"/></navPoint></navMap></ncx>')
            (root/'a.xhtml').write_bytes(
                b'<html><body><a id="filepos1">note \x96</a></body></html>')
            rows = native._opf_navigation(root/'content.opf')
            self.assertEqual([row['fragment'] for row in rows], ['filepos1'])

    def test_guide_reference_without_href_is_removed_before_conversion(self):
        with tempfile.TemporaryDirectory() as directory:
            package = Path(directory)/'content.opf'
            package.write_text(
                '<package><manifest/><spine/>'
                '<guide><reference type="toc" href="a.xhtml#t"/>'
                '<reference type="titlepage" title="Title Page" /></guide></package>')
            native._repair_package_guide(package)
            root = native.epub._parse_package_xml(package.read_bytes())
            references = [node for node in root.iter()
                          if native.epub._local_name(node) == 'reference']
            self.assertEqual([node.get('type') for node in references], ['toc'])

    def test_mislabeled_azw3_with_only_mobi7_package_uses_native_path(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); source = root/'book.azw3'; source.write_bytes(b'x')
            unpacker = root/'kindleunpack.py'; unpacker.write_text('')
            work = root/'work'; work.mkdir()
            package = work/'native-kindle'/'mobi7'; package.mkdir(parents=True)
            (package/'content.opf').write_text('<package/>')
            target = work/'native-kindle.epub'; target.write_bytes(b'epub')
            rows = [{'title': 'Part', 'depth': 0, 'source_path': 'a.xhtml', 'fragment': 'A'}]
            with mock.patch.object(native, '_run_native') as run, \
                 mock.patch.object(native, '_opf_navigation', return_value=rows), \
                 mock.patch.object(native, '_repair_package_guide') as repair, \
                 mock.patch.object(native, 'verify_output', return_value=rows):
                result = native.convert(source, work, unpacker)
            self.assertEqual(result, (target, rows))
            repair.assert_called_once_with(package/'content.opf')
            self.assertEqual(run.call_args_list[-1][0][0][0], 'ebook-convert')

    def test_guide_repair_rewrites_package_control_bytes(self):
        with tempfile.TemporaryDirectory() as directory:
            package = Path(directory)/'content.opf'
            package.write_bytes(
                b'<package><metadata><title>bad\x1abytes</title></metadata>'
                b'<manifest/><spine/></package>')
            native._repair_package_guide(package)
            raw = package.read_bytes()
            self.assertNotIn(b'\x1a', raw)
            root = native.epub._parse_package_xml(raw)
            self.assertEqual(root.tag, 'package')

    def test_native_command_error_keeps_last_output_line(self):
        error = subprocess.CalledProcessError(1, ['x'], output=b'first line\nlast reason\n')
        with mock.patch.object(native.subprocess, 'run', side_effect=error):
            with self.assertRaisesRegex(ValueError, 'failed: last reason'):
                native._run_native(['x'], 'failed')

    def test_malformed_bundle_xhtml_is_a_candidate_error(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); source = root/'source.epub'; self.fixture(source)
            with zipfile.ZipFile(source) as z:
                rows, _ = native._navigation(z)
            bundle = root/'bundle'
            manifest = epub_chapters.build_bundle(source, bundle, preserve_toc_targets=True)
            chapter = bundle / manifest['chapters'][0]['path']
            chapter.write_text('<html><body><p>broken')
            with self.assertRaisesRegex(ValueError, 'not well-formed XHTML'):
                native.verify_bundle(rows, bundle, manifest)
