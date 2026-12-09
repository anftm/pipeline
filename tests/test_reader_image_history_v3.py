"""Reader v3 write boundaries and observation-only recovery."""
import unittest
from unittest.mock import Mock, patch

from scripts import reader_image_history_v3 as gate
from scripts.reader_image_history_store import WriteUnconfirmed
from scripts.reader_web_exact_apply import PointerStore
from tests.test_reader_image_history_store import MemoryS3


class TestPromotionGate(unittest.TestCase):
    def setUp(self):
        self.client = MemoryS3()
        def pointer(generation):
            return dict(version=1, kind='reader-reading-pointer', generation=generation,
                        catalog={'path': f'reader-index/v3/generations/{generation}/catalog.json'})
        self.old = pointer('a' * 64)
        self.new = pointer('b' * 64)
        self.raw = gate.v3.encode(self.old)
        self.active = self.old
        self.canonical = b'candidate sidecar'
        self.writes = 0
        self.fault = ''
        self.preview = self.new

    def read_bytes(self, bucket, path):
        self.assertEqual(bucket, gate.v3.ASSETS)
        return gate.v3.encode(self.active) if path == gate.v3.POINTER else self.canonical

    def unify(self, store, *, apply, **options):
        self.assertIs(store, self)
        self.assertEqual(options, dict(expected_pointer=self.old, expected_canonical=gate.history._sha(self.canonical),
                                       conditional_pointer=True))
        if apply:
            self.writes += 1
            if self.fault == 'before':
                raise TimeoutError('lost request')
            self.active = self.new
            if self.fault == 'after':
                raise TimeoutError('lost response')
        return {'pointer': self.preview}

    def run_gate(self, *, promote=gate.promote, **kwargs):
        args = dict(store=self, client=self.client, parent_raw=self.raw, target_pointer=self.new,
                    canonical_sha256=gate.history._sha(self.canonical), legacy_seal='f' * 64, guard=lambda: True)
        with patch.object(gate.v3, 'current', side_effect=lambda _: (self.active, {'parent_generation': self.old['generation']})), \
                patch.object(gate.v3, 'unify', side_effect=self.unify):
            return promote(**(args | kwargs))

    def test_lost_acknowledgement_is_observed(self):
        self.fault = 'after'
        with self.assertRaises(TimeoutError):
            self.run_gate()
        r = self.run_gate(observe_only=True)
        self.assertEqual(r['pointer'], self.new)
        self.assertFalse(r['pages_dispatched'])
        self.assertEqual((self.writes, len(self.client.puts)), (1, 1))

    def test_spent_request_with_parent_does_not_replay(self):
        self.fault = 'before'
        with self.assertRaises(TimeoutError):
            self.run_gate()
        with self.assertRaisesRegex(ValueError, 'do not replay'):
            self.run_gate()
        self.assertEqual((self.writes, len(self.client.puts)), (1, 1))

    def test_new_permit_is_not_won_when_acknowledgement_is_ambiguous(self):
        self.client.fault = 'after'
        with self.assertRaises(WriteUnconfirmed):
            self.run_gate()
        with self.assertRaisesRegex(ValueError, 'do not replay'):
            self.run_gate(observe_only=True)
        self.assertEqual((self.writes, len(self.client.puts)), (0, 1))

    def test_wrong_successor_stops_before_permit(self):
        self.preview = self.old
        with self.assertRaisesRegex(ValueError, 'reviewed pointer'):
            self.run_gate()
        self.assertEqual((self.writes, len(self.client.puts)), (0, 0))

    def test_lost_write_guard_during_preview_keeps_permit_unspent(self):
        write_guard = Mock(return_value=True)
        unify = self.unify

        def flip_during_preview(*args, **kwargs):
            if not kwargs['apply']:
                write_guard.return_value = False
            return unify(*args, **kwargs)

        self.unify = flip_during_preview
        with self.assertRaisesRegex(ValueError, 'write guard missing before permit'):
            self.run_gate(promote=gate.promote_route, permit_kind='reader-web-v3-permit', write_guard=write_guard)
        write_guard.assert_called_once_with()
        self.assertEqual((self.writes, len(self.client.puts)), (0, 0))

    def test_parent_only_write_guard_does_not_block_observation(self):
        write_guard = Mock(side_effect=lambda: self.active == self.old)
        args = dict(promote=gate.promote_route, permit_kind='reader-web-v3-permit', write_guard=write_guard)
        self.fault = 'after'
        with self.assertRaises(TimeoutError):
            self.run_gate(**args)
        result = self.run_gate(**args, observe_only=True)
        self.assertEqual(result['pointer'], self.new)
        write_guard.assert_called_once_with()
        claim = gate.PREFIX + gate.history._sha(self.raw) + '.json'
        self.assertEqual(self.client.puts, [(claim, {'IfNoneMatch': '*'})])
        self.assertEqual(self.writes, 1)


class TestPointerStoreWriteGuard(unittest.TestCase):
    def test_immutable_create_checks_write_guard_after_presence_read(self):
        bucket, raw = gate.v3.ASSETS, b'candidate snapshot'
        path = f'reader-index/snapshots/{gate.history._sha(raw)}/reader_assets.json.gz'
        for after_get in (False, 1, True):
            with self.subTest(after_get=after_get):
                s3 = Mock()
                s3._location.return_value = ('vomebook', 'reader-assets-v2')
                s3.read_bytes.side_effect = [FileNotFoundError(path), raw]
                put = s3._client.return_value.put_object
                prereqs = Mock(return_value=True)
                # Admission would succeed if checked before the internal GET.
                write_guard = Mock(side_effect=lambda: after_get if s3.read_bytes.called else True)
                store = PointerStore(Mock(), s3, prereqs, b'parent', write_guard=write_guard)
                if after_get is True:
                    store.put_bytes(bucket, path, raw)
                    put.assert_called_once_with(Bucket='reader-assets-v2', Key=path, Body=raw,
                                                ContentType='application/gzip', IfNoneMatch='*')
                    self.assertEqual(s3.read_bytes.call_count, 2)
                else:
                    with self.assertRaisesRegex(RuntimeError, 'write guard missing before immutable v3 create'):
                        store.put_bytes(bucket, path, raw)
                    s3.read_bytes.assert_called_once_with(bucket, path)
                    put.assert_not_called()
                prereqs.assert_called_once_with()
                write_guard.assert_called_once_with()

    def test_observing_existing_immutable_bytes_does_not_require_parent_admission(self):
        bucket, raw = gate.v3.ASSETS, b'existing snapshot'
        path = f'reader-index/snapshots/{gate.history._sha(raw)}/reader_assets.json.gz'
        s3 = Mock()
        s3.read_bytes.return_value = raw
        prereqs = Mock(return_value=True)
        write_guard = Mock(return_value=False)
        store = PointerStore(Mock(), s3, prereqs, b'parent', write_guard=write_guard)
        store.put_bytes(bucket, path, raw)
        prereqs.assert_called_once_with()
        s3.read_bytes.assert_called_once_with(bucket, path)
        write_guard.assert_not_called()
        s3._client.assert_not_called()

    def test_write_guard_follows_final_hub_and_s3_parent_reads(self):
        bucket, path = gate.v3.ASSETS, gate.v3.POINTER
        parent, target, etag = b'original pointer', b'approved successor', '"parent"'
        for lost_during in ('hub', 's3', None):
            with self.subTest(lost_during=lost_during):
                order = []

                def read(view):
                    order.append(view)
                    return parent

                def write_guard():
                    order.append('write guard')
                    return lost_during not in order

                hub = Mock(read_bytes=lambda *_: read('hub'))
                s3 = Mock(read_bytes=lambda *_: read('s3'), read_etags={(bucket, path): etag})
                s3._location.return_value = ('vomebook', 'reader-assets-v2')
                put = s3._client.return_value.put_object
                put.side_effect = lambda **_: order.append('cas')
                prereqs = lambda: order.append('prerequisites') or True
                store = PointerStore(hub, s3, prereqs, parent, write_guard=write_guard)
                expected = ['prerequisites', 'hub', 's3', 'write guard']
                if lost_during is not None:
                    with self.assertRaisesRegex(RuntimeError, 'write guard missing before CAS'):
                        store.put_if_match(bucket, path, target, etag)
                    put.assert_not_called()
                else:
                    store.put_if_match(bucket, path, target, etag)
                    put.assert_called_once_with(Bucket='reader-assets-v2', Key=path, Body=target,
                                                ContentType='application/json', IfMatch=etag)
                    expected.append('cas')
                self.assertEqual(order, expected)
