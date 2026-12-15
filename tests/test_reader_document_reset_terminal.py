import importlib
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
from scripts import reader_document_reset_terminal as terminal, reader_gc_documents as collector


class TerminalTests(unittest.TestCase):
    def setUp(self):
        self.value={'version':1,'kind':'reader-document-reset-collection','scope':'document-pages',
            'reset_id':'document-rebuild-20261025','bucket':terminal.reset.PAGES,'complete':True,'applied':True,
            'planned_objects':501,'accepted_objects':501,'confirmed_deleted_objects':501,
            'planned_bytes':1000,'confirmed_deleted_bytes':1000,'remaining_objects':4,'retained_objects':4,
            'plan_sha256':'a'*64,'accepted_batches':['b'*64,'c'*64]}
        self.store=Mock();self.store.read_bytes.side_effect=lambda *a:terminal.reset.encode(self.value)

    def read(self):return terminal.completed(self.store,'document-rebuild-20261025','document-pages')

    def test_terminal_requires_no_old_targets_or_inventory(self):
        self.assertEqual(self.read(),self.value);self.store.read_bytes.assert_called_once()
        self.assertTrue(self.store.read_bytes.call_args.args[1].endswith('/collection.json'))
        self.store.list_files.assert_not_called();self.store.delete.assert_not_called()

    def test_invalid_complete_receipt_never_falls_back_to_inventory(self):
        original = self.value
        cases = (
            ('identity differs', [{'kind': 'foreign'}, {'version': 2}, {'scope': 'ocr-inputs'},
                                  {'reset_id': 'different-reset'}, {'bucket': 'other/bucket'},
                                  {'applied': False}, {'plan_sha256': 'A' * 64}]),
            ('counts invalid', [{'planned_objects': True}, {'planned_bytes': -1}]),
            ('counts disagree', [{'accepted_objects': 500}, {'confirmed_deleted_objects': 500},
                                  {'confirmed_deleted_bytes': 999}, {'retained_objects': 5}]),
            ('batch receipt incomplete', [{'accepted_batches': None}, {'accepted_batches': ['b' * 64]},
                                           {'accepted_batches': ['b' * 64, 'b' * 64]},
                                           {'accepted_batches': [1, 'b' * 64]},
                                           {'accepted_batches': ['not-a-sha', 'b' * 64]}]),
        )
        for error, changes_list in cases:
            for changes in changes_list:
                with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, error):
                    self.value = {**original, **changes}
                    self.read()
        self.store.list_files.assert_not_called()
        self.store.delete.assert_not_called()

    def test_direct_script_import_recognizes_the_same_receipt(self):
        # The current GC workflow still invokes the collector as a script.
        with patch.object(sys, 'path', [str(Path(terminal.__file__).parent), *sys.path]), patch.dict(sys.modules):
            sys.modules.pop('reader_document_reset_terminal', None)
            direct = importlib.import_module('reader_document_reset_terminal')
            self.assertEqual(Path(direct.__file__).resolve(), Path(terminal.__file__).resolve())
            self.assertEqual(direct.completed(self.store, 'document-rebuild-20261025', 'document-pages'), self.value)
        self.store.read_bytes.assert_called_once_with(terminal.reset.ASSETS,
            'reader-index/gc/document-reset/document-rebuild-20261025/document-pages/collection.json')
        self.store.list_files.assert_not_called()

    def test_missing_or_incomplete_can_use_existing_resume_path(self):
        self.value['complete']=False;self.assertIsNone(self.read())
        self.store.read_bytes.side_effect=FileNotFoundError();self.assertIsNone(self.read())
        self.store.read_bytes.side_effect=OSError('unknown')
        with self.assertRaises(OSError):self.read()

    def test_invalid_request_identity_never_reads_store(self):
        for reset_id, scope in (('document-rebuild-20261025', 'other'), ('../foreign', 'document-pages')):
            with self.subTest(reset_id=reset_id, scope=scope), self.assertRaisesRegex(ValueError, 'identity'):
                terminal.completed(self.store, reset_id, scope)
        self.store.read_bytes.assert_not_called()

    def test_garbled_completion_state_is_not_treated_as_absent(self):
        for state in ([], {}, {'complete': 1}, {'complete': 'false'}):
            with self.subTest(state=state):
                self.store.read_bytes.return_value = terminal.reset.encode(state)
                self.store.read_bytes.side_effect = None
                with self.assertRaisesRegex(ValueError, 'completion state'):
                    self.read()

    def test_cli_returns_before_fence_or_scope_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'result.json'
            for apply in (False, True):
                args = ['collector', '--scope', 'document-pages', '--reset-id', 'document-rebuild-20261025',
                        '--output', str(output)]
                if apply:
                    args.append('--apply')
                self.store.reset_mock()
                with self.subTest(apply=apply), patch('sys.argv', args), \
                        patch.object(collector, 'assert_collector_context') as context, \
                        patch.object(collector, 'Store', return_value=self.store), \
                        patch.object(collector.reader_gc_chm_window, 'require_clear') as window, \
                        patch.object(collector.reset, 'DocumentProducerFence') as fence, \
                        patch.object(collector, 'inventory_scope') as inventory:
                    collector.main()
                self.assertEqual(context.call_count, int(apply))
                window.assert_not_called()
                fence.assert_not_called()
                inventory.assert_not_called()
                self.assertEqual(terminal.reset.decode(output.read_bytes()),
                                 {**self.value, 'already_complete': True, 'remote_mutations': 0})
                self.store.read_bytes.assert_called_once()
                self.store.delete.assert_not_called()
                self.store.put_bytes.assert_not_called()
                self.store.put_json.assert_not_called()
