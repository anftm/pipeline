"""Rejection, local CLI, and operation order contracts for search-generation staging."""
import gzip
import json
import os
import runpy
import sys
import tempfile
import unittest
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import Mock, call, patch

from scripts import search_artifact_store as artifacts
from scripts import search_generation as generation
from scripts import search_snapshot as snapshot
from tests.test_search_artifact_store import MemoryStore
from tests.test_search_snapshot import fixture, packed


@contextmanager
def direct_script_imports(script):
    with patch.object(sys, 'path', [str(script.parent), *sys.path]), patch.dict(sys.modules):
        for name in ('search_snapshot', 'sync_to_pages', 'sync_to_space'):
            sys.modules.pop(name, None)
        yield


class SearchStagingContractTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.pages, self.space = self.root / 'pages', self.root / 'space'
        fixture(self.pages, 'pages')
        fixture(self.space, 'space')
        self.source = self.root / 'normalized-source.json'
        self.source.write_bytes(gzip.decompress((self.pages / 'search_data.json.gz').read_bytes()))
        self.revisions = {'VoiceOfML/Test': 'a' * 40}

    def offline_report(self):
        return snapshot.build_manifest(self.pages, self.space, self.revisions, self.source)

    def staging_report(self):
        report = self.offline_report()
        (self.root / 'snapshot-report.json').write_bytes(snapshot.canonical(report))
        key = f"generations/{report['generation']}/manifest.json"
        return report, key

    def generation_args(self):
        tree, browser, revisions = (self.root / (name + '.json') for name in ('tree', 'browser', 'revisions'))
        tree.write_bytes(snapshot.canonical({'VoiceOfML/Test': []}))
        browser.write_bytes(snapshot.canonical({'VoiceOfML/Test': {}}))
        revisions.write_bytes(snapshot.canonical(self.revisions))
        return self.source, tree, browser, revisions, self.root / 'out'

    def run_cli(self, module, args):
        script = Path(module.__file__).resolve()
        stdout = StringIO()
        with (direct_script_imports(script), patch.object(sys, 'argv', [str(script), *args]),
              redirect_stdout(stdout), self.assertRaises(SystemExit) as result):
            runpy.run_path(str(script), run_name='__main__')
        self.assertEqual(result.exception.code, 0)
        return json.loads(stdout.getvalue())

    def test_generation_direct_cli_only_writes_a_local_report(self):
        names = ('source', 'tree', 'browser', 'revisions', 'output')
        *inputs, output = self.generation_args()
        original = [path.read_bytes() for path in inputs]
        args = [arg for name, path in zip(names, [*inputs, output], strict=True) for arg in ('--' + name, str(path))]
        summary = self.run_cli(generation, args)
        report = json.loads((output / 'snapshot-report.json').read_bytes())
        self.assertEqual(summary, {'generation': report['generation'], 'records': 1,
                                   'publication_ready': False, 'remote_writes': 0})
        self.assertEqual(report, snapshot.verify_manifest(report, output / 'pages', output / 'space',
                                                          output / 'normalized-source.json'))
        self.assertEqual([path.read_bytes() for path in inputs], original)

    def test_generation_rejects_output_containing_an_input_before_reading_it(self):
        _, tree, browser, revisions, output = self.generation_args()
        for source in (output, output / 'source.json'):
            with self.subTest(source=source):
                with self.assertRaisesRegex(ValueError, '^output must not contain or overwrite an input$'):
                    generation.build_generation(source, tree, browser, revisions, output)
                self.assertFalse(output.exists())

    def test_generation_stops_before_writing_if_an_adapter_loses_or_changes_rows(self):
        args = self.generation_args()
        cases = [(generation.sync_to_space, 'decode_search_payload', [], 'corpus decoder lost records'),
                 (generation.sync_to_pages, 'encode_search_payload', {}, 'Pages and Space corpus encoders disagree')]
        for adapter, name, value, message in cases:
            with self.subTest(adapter=adapter.__name__, operation=name):
                with patch.object(adapter, name, return_value=value) as called:
                    with self.assertRaisesRegex(ValueError, '^' + message + '$'):
                        generation.build_generation(*args)
                    called.assert_called_once()
                self.assertFalse(args[-1].exists())

    def test_generation_reads_metadata_before_applying_shape_and_coverage_checks(self):
        tree, browser, revisions, output = (self.root / name for name in ('tree', 'browser', 'revisions', 'out'))
        revisions.write_bytes(snapshot.canonical(self.revisions))
        tree.write_text('[]', encoding='utf-8')

        def build():
            return generation.build_generation(self.source, tree, browser, revisions, output)

        with self.assertRaisesRegex(ValueError, 'input must be a bounded ordinary file'):
            build()  # A missing browser wins over the malformed tree.
        browser.write_text('{}', encoding='utf-8')
        with self.assertRaisesRegex(TypeError, 'folder metadata must be JSON objects'):
            build()
        tree.write_text('{}', encoding='utf-8')
        with self.assertRaisesRegex(ValueError, 'folder metadata must exactly cover corpus repositories'):
            build()
        self.assertFalse(output.exists())

    def test_generation_revision_validation_wins_over_bad_folders_and_rows(self):
        corpus = json.loads(self.source.read_bytes())
        corpus.update(fd=['bad folder'], rc=[[False, None]])
        self.source.write_bytes(snapshot.canonical(corpus))
        revisions = self.root / 'revisions'
        revisions.write_bytes(b'{}')
        with self.assertRaisesRegex(ValueError, 'source revisions must exactly cover'):
            generation.build_generation(self.source, self.root / 'missing-tree', self.root / 'missing-browser',
                                        revisions, self.root / 'out')
        revisions.write_bytes(snapshot.canonical(self.revisions))
        with self.assertRaisesRegex(ValueError, 'invalid corpus folder dictionary'):
            generation.build_generation(self.source, self.root / 'missing-tree', self.root / 'missing-browser',
                                        revisions, self.root / 'out')
        self.assertFalse((self.root / 'out').exists())

    def test_snapshot_rejects_unknown_surface_before_inspecting_its_root(self):
        missing = self.root / 'missing'
        with self.assertRaisesRegex(ValueError, '^unknown search surface$'):
            snapshot.inspect_surface(missing, 'unknown')
        with self.assertRaisesRegex(ValueError, '^snapshot surface must be an ordinary directory$'):
            snapshot.inspect_surface(missing, 'pages')

    @unittest.skipUnless(hasattr(os, 'mkfifo'), 'requires an ordinary POSIX FIFO')
    def test_snapshot_rejects_non_file_members(self):
        os.mkfifo(self.pages / 'fifo')
        with self.assertRaisesRegex(ValueError, '^snapshot contains a non-file object$'):
            snapshot.inspect_surface(self.pages, 'pages')

    def test_snapshot_rejects_excessive_count_size_and_empty_members(self):
        with (patch.object(snapshot, 'MAX_FILES', 1),
              self.assertRaisesRegex(ValueError, '^search snapshot contains too many files$')):
            snapshot.inspect_surface(self.pages, 'pages')
        with (patch.object(snapshot, 'MAX_DATA_GZIP', 1),
              self.assertRaisesRegex(ValueError, r'^search snapshot member exceeds size limit: folder_browser\.json\.gz$')):
            snapshot.inspect_surface(self.pages, 'pages')
        (self.pages / 'initial/global.json').write_bytes(b'')
        with self.assertRaisesRegex(ValueError, r'^empty search snapshot member: initial/global\.json$'):
            snapshot.inspect_surface(self.pages, 'pages')

    def test_snapshot_bounds_expansion_and_preserves_the_limit_exception(self):
        with (patch.object(snapshot, 'MAX_DATA_EXPANDED', 1),
              self.assertRaisesRegex(ValueError, r'^invalid compressed search data: search_data\.json\.gz$') as error):
            snapshot.inspect_surface(self.pages, 'pages')
        cause = error.exception.__cause__
        self.assertIs(type(cause), ValueError)
        self.assertEqual(str(cause), 'expanded search snapshot member exceeds size limit')

    def test_snapshot_rejects_invalid_repos_then_folders_before_checking_index_digest(self):
        corpus = json.loads(self.source.read_bytes())
        corpus['fd'] = [[0]]
        source = self.space / 'search_data.json.gz'
        source.write_bytes(packed({**corpus, 'rp': [None]}))
        with self.assertRaisesRegex(ValueError, '^invalid compact search corpus$'):
            snapshot.inspect_surface(self.space, 'space')
        source.write_bytes(packed(corpus))
        with self.assertRaisesRegex(ValueError, '^invalid corpus folder dictionary$'):
            snapshot.inspect_surface(self.space, 'space')

    def test_snapshot_rejects_pages_indexes_and_wrong_space_word_digest(self):
        index = 'search_words.bin.gz'
        raw = gzip.decompress((self.space / index).read_bytes())
        (self.pages / index).write_bytes((self.space / index).read_bytes())
        with self.assertRaisesRegex(ValueError, '^Pages snapshot unexpectedly contains Space-only indexes$'):
            snapshot.inspect_surface(self.pages, 'pages')
        offset = 5 + raw[4]  # Keep the header and tokenizer label intact.
        changed = raw[:offset] + bytes([raw[offset] ^ 1]) + raw[offset + 1:]
        (self.space / index).write_bytes(gzip.compress(changed, mtime=0))
        with self.assertRaisesRegex(ValueError, '^search word index does not bind this corpus$'):
            snapshot.inspect_surface(self.space, 'space')

    def test_snapshot_requires_safe_exact_bootstrap_inventory(self):
        manifest = self.pages / 'initial/manifest.json'
        cases = [(['/search/data/sidebar/global.json'], 'invalid search bootstrap URL'),
                 (['/search/data/initial/global.json'], 'missing or unlisted search bootstrap payload')]
        for urls, message in cases:
            with self.subTest(urls=urls):
                manifest.write_bytes(snapshot.canonical({'version': 2, 'urls': urls}))
                with self.assertRaisesRegex(ValueError, '^' + message + '$'):
                    snapshot.inspect_surface(self.pages, 'pages')

    def test_snapshot_rejects_source_symlink_and_non_offline_report(self):
        report = self.offline_report()
        alias = self.root / 'alias.json'
        alias.symlink_to(self.source)
        with self.assertRaisesRegex(ValueError, '^invalid captured source payload$'):
            snapshot.build_manifest(self.pages, self.space, self.revisions, alias)
        for invalid in ([], {**report, 'remote_writes': 1}, {**report, 'publication_ready': 0}):
            # Invalid flags are rejected before looking at even a missing surface.
            with (self.subTest(report=invalid),
                  self.assertRaisesRegex(ValueError, '^invalid local search snapshot report$')):
                snapshot.verify_manifest(invalid, self.root / 'missing', self.space, self.source)

    def test_snapshot_reads_shared_members_before_validating_shapes_and_preserves_gzip_cause(self):
        (self.pages / 'search_data.json.gz').write_bytes(packed([]))
        (self.pages / 'folder_tree.json.gz').write_bytes(packed([]))
        member = self.pages / 'folder_browser.json.gz'
        member.write_bytes(b'not gzip')
        message = '^invalid compressed search data: folder_browser.json.gz$'
        with self.assertRaisesRegex(ValueError, message) as error:
            snapshot.inspect_surface(self.pages, 'pages')
        self.assertIs(type(error.exception.__cause__), ValueError)
        self.assertIsInstance(error.exception.__cause__.__cause__, gzip.BadGzipFile)
        member.write_bytes(packed({}))
        with self.assertRaisesRegex(ValueError, '^invalid search directory data$'):
            snapshot.inspect_surface(self.pages, 'pages')

    def test_snapshot_checks_bootstrap_payload_before_later_urls(self):
        initial = self.pages / 'initial'
        url = '/search/data/initial/global.json'
        (initial / 'manifest.json').write_bytes(snapshot.canonical({'version': 2, 'urls': [url, '/foreign', url]}))
        (initial / 'global.json').write_bytes(b'[]')
        with self.assertRaisesRegex(ValueError, '^invalid search bootstrap payload$'):
            snapshot.inspect_surface(self.pages, 'pages')
        (initial / 'global.json').write_bytes(b'{}')
        with self.assertRaisesRegex(ValueError, '^search bootstrap URL belongs to another surface$'):
            snapshot.inspect_surface(self.pages, 'pages')

    def test_snapshot_direct_cli_build_and_verify_bind_the_same_report(self):
        revisions = self.root / 'revisions'
        revisions.write_bytes(snapshot.canonical(self.revisions))
        manifest = self.root / 'reports' / 'manifest.json'
        args = ['--pages', str(self.pages), '--space', str(self.space), '--source', str(self.source),
                '--manifest', str(manifest)]
        with redirect_stderr(StringIO()) as stderr, self.assertRaises(SystemExit) as error:
            snapshot.main(['build', *args])
        self.assertEqual(error.exception.code, 2)
        self.assertIn('build requires --revisions', stderr.getvalue())
        self.assertFalse(manifest.exists())
        built = self.run_cli(snapshot, ['build', *args, '--revisions', str(revisions)])
        report = self.offline_report()
        expected = snapshot.canonical(report)
        self.assertEqual(manifest.read_bytes(), expected)
        self.assertEqual(built, {'generation': report['generation'], 'record_count': 1,
                                 'pages_files': len(report['files']['pages']),
                                 'space_files': len(report['files']['space']),
                                 'publication_ready': False, 'remote_writes': 0})
        self.assertEqual(self.run_cli(snapshot, ['verify', *args]), built)
        self.assertEqual(manifest.read_bytes(), expected)

    def test_snapshot_cli_validates_assets_before_rejecting_overlapping_output(self):
        revisions = self.root / 'revisions'
        revisions.write_bytes(snapshot.canonical(self.revisions))
        args = ['build', '--pages', str(self.pages), '--space', str(self.space), '--source', str(self.source),
                '--revisions', str(revisions), '--manifest', str(self.source)]
        raw = self.source.read_bytes()
        index = self.space / 'search_ngrams_2.bin.gz'
        valid_index = index.read_bytes()
        index.write_bytes(gzip.compress(b'wrong header', mtime=0))
        with self.assertRaisesRegex(ValueError, '^search ngram index does not bind this corpus$'):
            snapshot.main(args)
        index.write_bytes(valid_index)
        with self.assertRaisesRegex(ValueError, '^snapshot manifest output must be outside input assets$'):
            snapshot.main(args)
        self.assertEqual(self.source.read_bytes(), raw)

    def test_artifact_store_can_be_imported_from_the_scripts_directory(self):
        script = Path(artifacts.__file__).resolve()
        with direct_script_imports(script):
            namespace = runpy.run_path(str(script))
        self.assertEqual(Path(namespace['search_snapshot'].__file__).resolve(), script.with_name('search_snapshot.py'))
        digest = 'a' * 64
        self.assertEqual(namespace['object_key'](digest), 'objects/sha256/aa/' + digest)

    def test_manifest_checks_offline_flags_then_identity_then_surface_shape(self):
        flags = {'remote_writes': 0, 'publication_ready': False}
        member = {'ok.json': {'sha256': 'a' * 64, 'bytes': 1}}
        cases = [({**flags, 'publication_ready': True}, 'expected an offline search snapshot report'),
                 ({**flags, 'generation': '0' * 64}, 'search snapshot identity mismatch')]
        for files, message in (({'pages': member}, 'invalid search snapshot surfaces'),
                               ({'pages': member, 'space': {}}, 'empty search snapshot surface')):
            identity = {'files': files}
            cases.append(({**flags, **identity, 'generation': snapshot.sha(snapshot.canonical(identity))}, message))
        for report, message in cases:
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, '^' + message + '$'):
                artifacts.make_manifest(report)

    def test_missing_or_symlinked_local_report_stops_before_any_store_access(self):
        report_file = self.root / 'snapshot-report.json'
        store = Mock()
        with self.assertRaisesRegex(ValueError, '^missing local search snapshot report$'):
            artifacts.stage_generation(self.root, store)
        real = self.root / 'ordinary-report.json'
        real.write_bytes(snapshot.canonical(self.offline_report()))
        report_file.symlink_to(real)
        with self.assertRaisesRegex(ValueError, '^missing local search snapshot report$'):
            artifacts.stage_generation(self.root, store)
        self.assertEqual(store.mock_calls, [])

    def test_manifest_member_first_rejections(self):
        good = {'sha256': 'b' * 64, 'bytes': 1}
        cases = [('../bad', None, 'unsafe search snapshot path'),
                 ('valid', {**good, 'extra': 1}, 'invalid search member metadata'),
                 ('valid', {'sha256': 'bad', 'bytes': False}, 'invalid SHA-256 object identity'),
                 ('valid', {**good, 'bytes': True}, 'invalid search member size')]
        for name, member, message in cases:
            with self.subTest(name=name, message=message):
                # The invalid Space surface must not preempt the first Pages rejection.
                identity = {'files': {'pages': {name: member}, 'space': {}}}
                report = {**identity, 'generation': snapshot.sha(snapshot.canonical(identity)),
                          'remote_writes': 0, 'publication_ready': False}
                with self.assertRaisesRegex(ValueError, '^' + message + '$'):
                    artifacts.make_manifest(report)

    def test_manifest_parse_and_canonicality_fail_before_object_reads(self):
        report, key = self.staging_report()
        manifest = artifacts.make_manifest(report)
        for raw, message, cause in (
            (b'{broken}', 'invalid existing immutable search manifest', json.JSONDecodeError),
            (b'null', 'invalid existing immutable search manifest', AttributeError),
            (snapshot.canonical({**manifest, 'additional_checks': {'check': 1}}),
             'existing manifest does not match the local immutable identity', type(None)),
            (snapshot.canonical(manifest) + b' ', 'existing manifest does not match the local immutable identity',
             type(None)),
        ):
            with self.subTest(message=message, cause=cause):
                store = Mock()
                store.read_optional.return_value = raw
                with self.assertRaisesRegex(ValueError, '^' + message + '$') as error:
                    artifacts.stage_generation(self.root, store)
                self.assertIs(type(error.exception.__cause__), cause)
                self.assertEqual(store.mock_calls, [call.read_optional(key)])

    def test_manifest_lookup_then_local_recheck_before_any_object_store_operation(self):
        _, key = self.staging_report()

        def missing_manifest(_):
            # Same length, different checksum, nonfirst member.
            (self.space / 'sidebar/repos/Test.json').write_bytes(b'[]')

        store = Mock()
        store.read_optional.side_effect = missing_manifest
        with self.assertRaisesRegex(ValueError, r'^local search member changed before staging: space/sidebar/repos/Test\.json$'):
            artifacts.stage_generation(self.root, store)
        self.assertEqual(store.mock_calls, [call.read_optional(key)])

    def test_distinct_bytes_at_the_same_simulated_address_stop_staging(self):
        first, second = b'{"n":0}', b'{"n":1}'
        (self.pages / 'initial/global.json').write_bytes(first)
        (self.pages / 'sidebar/global.json').write_bytes(second)
        real_sha256 = artifacts.hashlib.sha256

        def simulated_sha256(raw=b''):
            # Inject a digest collision without bypassing validation or altering any fixture bytes.
            return real_sha256(first if raw == second else raw)

        store = Mock()
        store.read_optional.return_value = None
        with patch.object(artifacts.hashlib, 'sha256', side_effect=simulated_sha256):
            _, key = self.staging_report()
            with self.assertRaisesRegex(ValueError, '^content-address collision$'):
                artifacts.stage_generation(self.root, store)
        self.assertEqual(store.mock_calls, [call.read_optional(key)])

    def test_stage_sorted_conditional_creates_and_readbacks_end_with_manifest(self):
        report, key = self.staging_report()
        expected = {}
        for surface, entries in report['files'].items():
            for name, metadata in entries.items():
                expected[artifacts.object_key(metadata['sha256'])] = (self.root / surface / name).read_bytes()
        expected[key] = snapshot.canonical(artifacts.make_manifest(report))
        memory = MemoryStore()
        memory.lost_responses.add(next(iter(expected)))
        store = Mock(wraps=memory)
        result = artifacts.stage_generation(self.root, store)
        self.assertIs(result['pointer_written'], False)
        order = sorted(set(expected) - {key}) + [key]
        calls = [call.read_optional(key)]
        for name in order:
            calls.extend([call.read_optional(name), call.create_immutable(name, expected[name]), call.read_optional(name)])
        self.assertEqual(store.mock_calls, calls)
        self.assertEqual(memory.files, expected)

    def test_unknown_create_without_matching_readback_reraises_original_without_retry(self):
        report, key = self.staging_report()
        first, surface, name = min((artifacts.object_key(meta['sha256']), surface, name)
                                   for surface, entries in report['files'].items() for name, meta in entries.items())
        raw = (self.root / surface / name).read_bytes()
        store = Mock()
        store.read_optional.return_value = None
        original = TimeoutError('unknown result')
        store.create_immutable.side_effect = original
        with self.assertRaises(TimeoutError) as error:
            artifacts.stage_generation(self.root, store)
        self.assertIs(error.exception, original)
        self.assertEqual(store.mock_calls, [call.read_optional(key), call.read_optional(first),
                                            call.create_immutable(first, raw), call.read_optional(first)])


if __name__ == '__main__':
    unittest.main()
