"""Verify the residual17 cleanup from the live HTML index alone (no remote I/O).

The accepted index is canonical-after.json from the managed review, *before*
hold cleanup. Restore only its checkpoint and the 17 sealed failure notices.
The accepted wire pin checks the entire reconstruction, not just the cohort.
"""
from hashlib import sha256
import json
from pathlib import Path

from .reader_web_index_guard import _encode, _index

ACCEPTED = (2035625, 'b5b5c93189e85817565a87c107ac1351d26fb5cbdf0345c060d8fa5a18939d1c')
LIVE_INDEX_BYTES = 2023719
LIVE = (LIVE_INDEX_BYTES, 'cd326bd8036b49a592ccc9f7baccd18e2cf629a42c5f2a9b4caa3d67b94535be')
ACCEPTED_CHECKPOINT = '92caa59f43c8a637369662905bc03d75'
# reader_web_hold_cleanup: SHA-256 of the encoded admission/readback binding, truncated.
LIVE_CHECKPOINT = '553d1a6bd0c63b37cf545549d829ea63'
_COHORT = Path(__file__).resolve().parents[1] / 'config/reader-web-history-08b7c3e6.json'
_COHORT_SHA256 = '4a31fedd2324abdbac093579c254c9bc280646d46a15f925797b91c19380c102'
_IDENTITY = ('extension', 'key', 'path', 'profile', 'repo', 'source_sha256')


def _check_wire(raw, pin, name):
    if type(raw) is not bytes or len(raw) != pin[0] or sha256(raw).hexdigest() != pin[1]:
        raise ValueError(f'{name} index wire differs')


def _cohort_keys():
    raw = _COHORT.read_bytes()
    if sha256(raw).hexdigest() != _COHORT_SHA256:
        raise ValueError('historical cohort differs')
    return {row['key_sha256'] for row in json.loads(raw)}


def reviewed_index(raw):
    """Reconstruct and authenticate the exact reviewed bytes; never write an index."""
    _check_wire(raw, LIVE, 'live')
    live, files = _index(raw)
    if _encode(live) != raw:
        raise ValueError('noncanonical cleanup wire')
    if live['checkpoint_operation'] != LIVE_CHECKPOINT:
        raise ValueError('wrong cleanup checkpoint')

    keys = _cohort_keys()
    restored = []
    for key, row in files.items():
        if sha256(key.encode()).hexdigest() in keys:
            restored.append({**{field: row[field] for field in _IDENTITY},
                             'source_revision': '181a06a860c3a1143bdec05c0a6fa84505889cfb',
                             'error': 'reader_replay_mismatch', 'profile_upgrade_hold': True})
    retained = live['failures']
    retained_keys = [f['key'] for f in retained]
    if (len(restored) != 17 or len(keys) != 17 or retained_keys != sorted(retained_keys)
            or set(retained_keys).intersection(f['key'] for f in restored)):
        raise ValueError('wrong cleanup failure membership or order')

    # Both indexes use the checkpoint writer's canonical UTF-8 encoding. No
    # files (including unselected rows), other fields or retained notices change.
    accepted = _encode({**live, 'checkpoint_operation': ACCEPTED_CHECKPOINT,
                        'failures': sorted(retained + restored, key=lambda f: f['key'])})
    _check_wire(accepted, ACCEPTED, 'reconstructed accepted')
    return accepted


def live_index(raw):
    """Stage consumes the original live bytes only after proving both wire pins."""
    reviewed_index(raw)
    return raw
