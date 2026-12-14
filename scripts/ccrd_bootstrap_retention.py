"""Read-only byte verification for explicitly requested v2 pin reports."""
from __future__ import annotations

import time

try:
    from . import ccrd_raw_staging_pin as raw_pin
except ImportError:
    import ccrd_raw_staging_pin as raw_pin


class VerificationError(ValueError):
    pass


def verify_closure(store, pins, *, deadline=None):
    """Verify a scan's {key: (canonical length, validated v2 references)}.

    The pin parser already expanded the embedded immutable index manifest.
    Checking the stored manifest's exact identity binds those transitive edges
    to the bytes actually in the bucket. This does not authenticate publication
    approval or establish an atomic snapshot, settlement or writer isolation.
    """
    members, roots = {}, {}
    for path, (size, refs) in pins.items():
        match = raw_pin.PIN_PATH.fullmatch(path)
        if match is None or type(size) is not int or not 0 < size <= raw_pin.MAX_PIN:
            raise VerificationError(f'invalid bootstrap pin identity: {path}')
        roots[path] = (size, match.group(1))
        for ref in refs:
            key = (ref['bucket'], ref['path'])
            identity = (ref['bytes'], ref['sha256'])
            if members.setdefault(key, identity) != identity:
                raise VerificationError(f'conflicting bootstrap pin member identity: {key[0]}:{key[1]}')

    def check_deadline():
        if deadline is not None and time.monotonic() >= deadline:
            raise VerificationError('bootstrap pin verification deadline reached')

    def check(bucket, path, size, expected):
        check_deadline()
        try:
            actual = store.digest(bucket, path, expected_bytes=size)
        except Exception as error:
            raise VerificationError(f'bootstrap pin verification read failed: '
                                    f'{bucket}:{path} ({type(error).__name__})') from None
        if actual != expected:
            raise VerificationError(f'bootstrap pin verification SHA-256 mismatch: {bucket}:{path}')

    for (bucket, path), (size, sha) in sorted(members.items()):
        check(bucket, path, size, sha)
    check_deadline()
    try:
        observed = store.list_files(raw_pin.BUCKET, (raw_pin.PIN_PREFIX,))
    except Exception as error:
        raise VerificationError(f'bootstrap pin inventory recheck failed ({type(error).__name__})') from None
    check_deadline()
    if set(observed) != roots.keys():
        raise VerificationError('raw staging pin inventory changed during verification')
    if not roots:
        raise VerificationError('no v2 bootstrap pins were found to verify')
    # A listing only supplies names. Read the pins after it so a same-key
    # replacement during that listing is checked by bytes, not by metadata.
    for path, (size, sha) in sorted(roots.items()):
        check(raw_pin.BUCKET, path, size, sha)
    check_deadline()
    return sorted(roots)
