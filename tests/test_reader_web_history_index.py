from copy import deepcopy
from hashlib import sha256
import json
import unittest
from unittest.mock import patch

from scripts import reader_web_history_index as index


def pin(raw):
    return len(raw), sha256(raw).hexdigest()


def wire(value):
    return (json.dumps(value, indent=2, ensure_ascii=False, sort_keys=True) + '\n').encode()


class Cleanup(unittest.TestCase):
    def setUp(self):
        # Build the reviewed fixture first, then independently apply the forward
        # cleanup. The retained notices are interleaved in the reviewed list.
        files, failures, keys = [], [], set()
        for i in range(20):
            path = f'例{i:02}.html'
            identity = dict(extension='html', key='sample\0' + path, path=path, repo='sample',
                            profile='web-utf8-typography-v4', source_sha256=sha256(path.encode()).hexdigest())
            files.append(dict(identity, source_revision='new', bytes=100 + i))
            failures.append(dict(identity, source_revision='181a06a860c3a1143bdec05c0a6fa84505889cfb',
                                 error='reader_replay_mismatch', profile_upgrade_hold=True))
            if i not in (0, 8, 19):
                keys.add(identity['key'])
        self.accepted = dict(version=1, kind='web-document-stream-index', files=files[::-1], failures=failures,
                             checkpoint_operation=index.ACCEPTED_CHECKPOINT)
        self.live = {**self.accepted, 'checkpoint_operation': index.LIVE_CHECKPOINT,
                     'failures': [f for f in failures if f['key'] not in keys]}
        self.raw = wire(self.live)
        patches = patch.multiple(index, LIVE=pin(self.raw), ACCEPTED=pin(wire(self.accepted)),
                                 _cohort_keys=lambda: {sha256(k.encode()).hexdigest() for k in keys})
        patches.start()
        self.addCleanup(patches.stop)

    def test_exact_inverse_and_live_identity(self):
        self.assertEqual(index.reviewed_index(self.raw), wire(self.accepted))
        self.assertIs(index.live_index(self.raw), self.raw)

    def test_reject_non_exact_live_before_parse(self):
        for bad in (self.raw[:-1], self.raw[:-1] + b' ', bytearray(self.raw), wire(self.accepted)):
            with self.subTest(n=len(bad)), self.assertRaisesRegex(ValueError, 'live index wire'):
                index.live_index(bad)

    def test_repinning_semantically_identical_wire_is_not_a_cleanup(self):
        wrong = self.raw.rstrip()
        with patch.object(index, 'LIVE', pin(wrong)), self.assertRaisesRegex(ValueError, 'noncanonical'):
            index.live_index(wrong)

    def test_changing_live_pin_alone_cannot_hide_drift(self):
        def change_file(value):  # unselected file
            value['files'][0]['bytes'] = True

        def change_failure(value):
            value['failures'][0]['profile_upgrade_hold'] = 1

        for change in (change_file, change_failure, lambda v: v['files'].reverse(),
                       lambda v: v['failures'].pop(), lambda v: v['failures'].reverse(),
                       lambda v: v.update(checkpoint_operation=index.ACCEPTED_CHECKPOINT),
                       lambda v: v['failures'].insert(1, self.accepted['failures'][1]),
                       lambda v: v['files'].pop(1)):
            value = deepcopy(self.live)
            change(value)
            raw = wire(value)
            with self.subTest(change=change), patch.object(index, 'LIVE', pin(raw)), self.assertRaises(ValueError):
                index.live_index(raw)

    def test_review_pin_checks_restored_rows_and_checkpoint(self):
        with patch.object(index, 'ACCEPTED_CHECKPOINT', 'a' * 32), self.assertRaisesRegex(ValueError, 'accepted'):
            index.live_index(self.raw)
        wrong = deepcopy(self.accepted)
        wrong['failures'][1]['source_revision'] = 'new'
        with patch.object(index, 'ACCEPTED', pin(wire(wrong))), self.assertRaisesRegex(ValueError, 'accepted'):
            index.live_index(self.raw)
