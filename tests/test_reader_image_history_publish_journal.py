import unittest
from dataclasses import replace
from unittest.mock import Mock, patch

from scripts import reader_image_history_publish as publication
from scripts import reader_image_history_publish_journal as journal
from scripts.reader_image_history_store import WriteUnconfirmed
from tests.test_reader_image_history_store import MemoryS3


class LegacyJournalTests(unittest.TestCase):
    def setUp(self):
        self.key = 'a' * 64
        self.client = MemoryS3()
        self.journal = journal.LegacyJournal(self.client)
        self.first = publication.Record('b' * 64, 'catalog-permitted')
        self.second = replace(self.first, state='sidecar-permitted', catalog_etag='"c"')
        self.last = replace(self.second, state='legacy-observed', sidecar_etag='"s"')

    def test_uses_exact_claim_and_cas_with_fresh_readback(self):
        self.assertIsNone(self.journal.read(self.key))
        self.assertTrue(self.journal.claim(self.key, self.first))
        self.assertFalse(self.journal.claim(self.key, self.first))
        self.assertTrue(self.journal.advance(self.key, self.first, self.second))
        self.assertFalse(self.journal.advance(self.key, self.first, self.second))
        self.assertTrue(self.journal.advance(self.key, self.second, self.last))
        self.assertEqual(self.journal.read(self.key), self.last)
        self.assertEqual([condition for _, condition in self.client.puts],
                         [{'IfNoneMatch': '*'}, {'IfNoneMatch': '*'}, {'IfMatch': '"put-1"'}, {'IfMatch': '"put-3"'}])

    def test_claim_guard_loss_does_not_attempt_put(self):
        lost = TimeoutError('write guard lost')
        write_guard = Mock(side_effect=lost)
        guarded = journal.LegacyJournal(self.client, write_guard=write_guard)
        with self.assertRaises(TimeoutError) as error:
            guarded.claim(self.key, self.first)
        self.assertIs(error.exception, lost)
        write_guard.assert_called_once_with()
        self.assertFalse(self.client.puts)
        self.assertIsNone(guarded.read(self.key))

    def test_advance_guard_detects_loss_during_final_get(self):
        self.assertTrue(self.journal.claim(self.key, self.first))
        old = list(self.client.puts)
        lost = TimeoutError('write guard lost during journal read')
        write_guard = Mock(return_value=None)
        guarded = journal.LegacyJournal(self.client, write_guard=write_guard)
        get = self.client.get_object

        def get_then_lose_guard(**kwargs):
            response = get(**kwargs)
            write_guard.side_effect = lost
            return response

        with patch.object(self.client, 'get_object', side_effect=get_then_lose_guard) as final_get:
            with self.assertRaises(TimeoutError) as error:
                guarded.advance(self.key, self.first, self.second)
        self.assertIs(error.exception, lost)
        final_get.assert_called_once_with(Bucket='reader-assets-v2', Key=journal._path(self.key))
        write_guard.assert_called_once_with()
        self.assertEqual(self.client.puts, old)
        self.assertEqual(guarded.read(self.key), self.first)

    def test_advance_validates_etag_and_expected_record_before_guard(self):
        self.assertTrue(self.journal.claim(self.key, self.first))
        write_guard = Mock(side_effect=AssertionError('no write pending'))
        guarded = journal.LegacyJournal(self.client, write_guard=write_guard)
        self.assertFalse(guarded.advance(self.key, self.second, self.last))
        self.client.bad_get = {'ETag': 'W/"weak"'}
        with self.assertRaisesRegex(ValueError, 'strong S3 ETag'):
            guarded.advance(self.key, self.first, self.second)
        write_guard.assert_not_called()
        self.assertEqual(len(self.client.puts), 1)

    def test_unconfirmed_advance_never_confers_a_permit(self):
        self.assertTrue(self.journal.claim(self.key, self.first))
        write_guard = Mock(return_value=None)
        guarded = journal.LegacyJournal(self.client, write_guard=write_guard)
        self.client.fault = 'after'
        with self.assertRaises(WriteUnconfirmed):
            guarded.advance(self.key, self.first, self.second)
        write_guard.side_effect = AssertionError('observation must not require the write guard')
        self.assertEqual(guarded.read(self.key), self.second)
        self.assertFalse(guarded.advance(self.key, self.first, self.second))
        path = journal._path(self.key)
        self.assertEqual(self.client.puts, [(path, {'IfNoneMatch': '*'}), (path, {'IfMatch': '"put-1"'})])
        write_guard.assert_called_once_with()

    def test_malformed_oversized_and_changed_catalog_etag_fail_closed(self):
        path = journal._path(self.key)
        for raw in (b'{}', b' ' * (journal.MAX_RECORD + 1)):
            self.client.objects[path] = raw, '"bad"'
            with self.assertRaises(ValueError):
                self.journal.read(self.key)
        with self.assertRaises(ValueError):
            self.journal.advance(self.key, self.second, replace(self.last, catalog_etag='"foreign"'))
        self.assertFalse(self.client.puts)
