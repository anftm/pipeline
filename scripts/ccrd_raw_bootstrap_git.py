"""Offline Git witnesses and an explicitly invoked, claim-bound Space dispatch.

The caller approves the exact commit/tree, path allowlist and package pins,
checks writers, and observes the Hub after dispatch. Nothing here checks out a
working tree, fetches, uploads LFS, or independently authorizes a live write.
"""
from __future__ import annotations

import base64
import os
from pathlib import Path
import re
import selectors
import signal
import stat
import subprocess
import tempfile
import threading
import time


SPACE = 'vomebook/Search'
SPACE_URL = 'https://huggingface.co/spaces/vomebook/Search'
MAIN = 'refs/heads/main'
MAX_FILES = 20_000
MAX_PATH = 4096
_OID = re.compile(r'[0-9a-f]{40}')
_SHA256 = re.compile(r'[0-9a-f]{64}')
_IDENTITY = re.compile(rb'vomebook <vomebook@gmail\.com> [0-9]+ [+-][0-9]{4}')
_GIT = '/usr/bin/git'
_DISPOSABLE_ROOTS = ('/tmp', '/var/tmp', '/run', '/dev/shm', '/sdcard')
_DURABLE_FS = {'btrfs', 'ext4', 'f2fs', 'xfs', 'zfs'}


def _trusted_directory(value):
    path = Path(value)
    if not path.is_absolute() or ':' in str(path) or path.resolve(strict=True) != path:
        raise ValueError('CCRD requires a canonical absolute directory')
    for part in (path, *path.parents):
        info = part.stat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid not in (0, os.geteuid())
                or (info.st_mode & 0o022 and not info.st_mode & stat.S_ISVTX)):
            raise ValueError('CCRD requires trusted directory ownership and permissions')
    return path


def _oid(value):
    if type(value) is not str or not _OID.fullmatch(value) or value == '0' * 40:
        raise ValueError('CCRD Git requires an exact SHA-1 object ID')
    return value


def _path(path):
    if (type(path) is not str or len(path.encode('utf-8')) > MAX_PATH or '\\' in path
            or any(ord(c) < 32 or ord(c) == 127 for c in path)
            or any(part in ('', '.', '..') for part in path.split('/'))):
        raise ValueError('CCRD Git requires an exact relative path')
    return path


def _entries(raw, *, recursive=False):
    if raw and not raw.endswith(b'\0'):
        raise ValueError('incomplete CCRD Git tree listing')
    blobs, dirs, nonempty = {}, set(), set()
    for row in raw.split(b'\0')[:-1]:
        meta, path = row.split(b'\t', 1)
        mode, kind, oid = meta.split(b' ')
        path, oid = _path(path.decode('utf-8')), _oid(oid.decode('ascii'))
        if path in blobs or path in dirs:
            raise ValueError('CCRD Git tree requires unique paths')
        if recursive and (mode, kind) == (b'040000', b'tree'):
            dirs.add(path)
        elif mode in (b'100644', b'100755') and kind == b'blob':
            blobs[path] = (mode, oid)
        else:
            raise ValueError('CCRD Git tree requires ordinary blobs')
        parent = path.rpartition('/')[0]
        if recursive and parent:
            nonempty.add(parent)
        if len(blobs) > MAX_FILES:
            raise ValueError('CCRD Git tree exceeds compact file count')
    if dirs != nonempty:  # Empty tree entries must not disappear from an exact path diff.
        raise ValueError('CCRD Git tree contains empty or missing directories')
    return blobs


class GitQuarantine:
    """Fresh private SHA-1 bare store importing only a local self-contained pack.

    Use a full pack, or include the candidate and its exact parent (and both
    cutover/repair children when witnessing repair). ``shallow_parent`` can
    declare one older commit as the shallow boundary, never the candidate.
    No config/refs/alternates are imported. Trust the OS Git installation and
    scratch parent. Use as a context manager.
    """

    def __init__(self, pack_path, *, shallow_parent=None, scratch_dir=None):
        self._shallow = _oid(shallow_parent) if shallow_parent is not None else None
        scratch = _trusted_directory(scratch_dir if scratch_dir is not None else '/tmp')
        self._tmp = tempfile.TemporaryDirectory(prefix='ccrd-raw-git-', dir=scratch)
        try:
            self._root = Path(self._tmp.name)
            self._repo = self._root / 'quarantine.git'
            helpers = self._root / 'bin'
            helpers.mkdir()
            home = self._root / 'home'
            home.mkdir()
            self._env = {'PATH': str(helpers), 'HOME': str(home), 'XDG_CONFIG_HOME': str(home),
                         'LC_ALL': 'C', 'GIT_CONFIG_GLOBAL': '/dev/null', 'GIT_CONFIG_NOSYSTEM': '1',
                         'GIT_NO_REPLACE_OBJECTS': '1', 'GIT_NO_LAZY_FETCH': '1',
                         'GIT_ALLOW_PROTOCOL': '', 'GIT_TERMINAL_PROMPT': '0', 'GIT_ASKPASS': '/bin/false'}
            exec_path = Path(os.fsdecode(self._run('--exec-path')).rstrip('\n'))
            if not exec_path.is_absolute():
                raise RuntimeError('trusted Git helper path unavailable')
            (helpers / 'git').symlink_to(_GIT)
            # Permit only smart HTTPS; dumb HTTP's external git-http-push is absent.
            (helpers / 'git-remote-https').symlink_to(exec_path / 'git-remote-https')
            self._env['GIT_EXEC_PATH'] = str(helpers)
            self._run('init', '--quiet', '--bare', '--template=', '--object-format=sha1', '--initial-branch=main')
            if self._shallow is not None:
                (self._repo / 'shallow').write_text(self._shallow + '\n', encoding='ascii')
            pack = os.open(pack_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            try:
                if not stat.S_ISREG(os.fstat(pack).st_mode):
                    raise ValueError('CCRD Git requires a regular local pack file')
                # ls-tree canonicalizes legacy regular modes such as 100664.
                self._run('index-pack', '--stdin', '--strict=badFilemode=error,zeroPaddedFilemode=error', stdin=pack)
            finally:
                os.close(pack)
            if self._shallow is not None:
                self._type(self._shallow, 'commit')
        except BaseException:
            self.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        self._tmp.cleanup()

    def _run(self, *args, stdin=subprocess.DEVNULL, limit=8192, https_env=None):
        command = [_GIT, f'--git-dir={self._repo}', '--literal-pathspecs', '-c', 'core.hooksPath=/dev/null',
                   '-c', 'core.abbrev=40', *args]
        deadline = time.monotonic() + 120
        try:
            with subprocess.Popen(command, cwd=self._root, env={**self._env, **(https_env or {})},
                                  stdin=stdin, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                  start_new_session=True) as proc:
                try:
                    out = bytearray()
                    with selectors.DefaultSelector() as events:
                        events.register(proc.stdout, selectors.EVENT_READ)
                        while True:
                            left = deadline - time.monotonic()
                            if left <= 0 or not events.select(left):
                                raise TimeoutError
                            block = os.read(proc.stdout.fileno(), min(65536, limit + 1 - len(out)))
                            if not block:
                                break
                            out.extend(block)
                            if len(out) > limit:
                                raise ValueError('CCRD Git output exceeds limit')
                    if proc.wait(timeout=max(0, deadline - time.monotonic())) != 0:
                        raise RuntimeError('CCRD Git command failed')
                    return bytes(out)
                finally:
                    if proc.returncode is None:
                        try:
                            os.killpg(proc.pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
        except (OSError, subprocess.SubprocessError):
            # Never include command diagnostics or the child environment.
            raise RuntimeError('CCRD Git command unavailable or timed out') from None

    def _type(self, oid, kind):
        if self._run('cat-file', '-t', _oid(oid)) != kind.encode('ascii') + b'\n':
            raise ValueError('CCRD Git object type differs')

    def _object(self, oid, kind, limit):
        self._type(oid, kind)  # cat-file <type> alone can peel annotated tags.
        size = int(self._run('cat-file', '-s', oid))
        if not 0 <= size <= limit:
            raise ValueError('CCRD Git object exceeds limit')
        raw = self._run('cat-file', kind, oid, limit=size)
        if len(raw) != size:
            raise ValueError('CCRD Git object length differs')
        return raw

    def _child(self, revision):
        raw = self._object(revision, 'commit', 256 * 1024)
        header, sep, _ = raw.partition(b'\n\n')
        lines = header.split(b'\n')
        fields = (b'tree ', b'parent ', b'author ', b'committer ')
        if (not sep or len(lines) < len(fields) or not all(line.startswith(key) for line, key in zip(lines, fields))
                or any(line.startswith(fields) for line in lines[len(fields):])):
            raise ValueError('CCRD Git candidate needs one tree, direct parent, author and committer')
        tree, parent, author, committer = (line[len(key):] for line, key in zip(lines, fields))
        tree, parent = _oid(tree.decode('ascii')), _oid(parent.decode('ascii'))
        if (parent == revision or self._shallow == revision
                or not all(_IDENTITY.fullmatch(value) for value in (author, committer))):
            raise ValueError('CCRD Git candidate needs an exact direct parent and vomebook identities')
        self._type(parent, 'commit')
        # Verify Git also interprets the exact edge which the lease would permit.
        if self._run('rev-list', '--parents', '-n1', revision) != f'{revision} {parent}\n'.encode('ascii'):
            raise ValueError('CCRD Git does not recognize the exact direct parent')
        return parent, tree

    def _tree(self, oid):
        raw = self._run('ls-tree', '-rtz', '--full-tree', oid, limit=16 * 1024 * 1024)
        return _entries(raw, recursive=True)

    def tree_identity(self, revision):
        parent, tree = self._child(revision)
        files = len(self._tree(tree))
        if files < 2:
            raise ValueError('CCRD Git candidate has too few files')
        return dict(parent_revision=parent, revision=revision, tree=tree, files=files)

    def read_exact(self, revision, path, limit):
        path = _path(path)
        if type(limit) is not int or limit < 0:
            raise ValueError('invalid CCRD Git read limit')
        self._type(revision, 'commit')
        entries = _entries(self._run('ls-tree', '-z', '--full-tree', revision, '--', path, limit=MAX_PATH + 64))
        if entries.keys() != {path}:
            raise ValueError('CCRD Git path is not an exact ordinary file')
        return self._object(entries[path][1], 'blob', limit)

    def changed_paths(self, revision):
        """Exact additions, deletions and mode/content changes for a compact repair."""
        parent, tree = self._child(revision)
        before, after = self._tree(parent), self._tree(tree)
        return tuple(sorted(path for path in before.keys() | after.keys() if before.get(path) != after.get(path)))

    def _send_main(self, parent, revision, token):
        _oid(parent)
        _oid(revision)
        header = base64.b64encode(('vomebook:' + token).encode('ascii')).decode('ascii')
        env = {'GIT_ALLOW_PROTOCOL': 'https', 'GIT_SMART_HTTP': '1', 'GIT_CONFIG_COUNT': '1',
               'GIT_CONFIG_KEY_0': f'http.{SPACE_URL}.extraHeader',
               'GIT_CONFIG_VALUE_0': 'Authorization: Basic ' + header}
        # No credential refresh, redirects or HTTP/2/reused-connection replay.
        out = self._run('-c', 'http.followRedirects=false', '-c', 'http.proxy=', '-c', 'http.sslVerify=true',
                        '-c', 'http.version=HTTP/1.1', '-c', f'http.{SPACE_URL}.extraHeader=Connection: close',
                        '-c', 'credential.helper=', 'push', '--porcelain', '--no-follow-tags', '--no-signed',
                        '--no-recurse-submodules', '--no-verify', f'--force-with-lease={MAIN}:{parent}',
                        '--', SPACE_URL, f'{revision}:{MAIN}', https_env=env)
        expected = f'To {SPACE_URL}\n \t{revision}:{MAIN}\t{parent}..{revision}\nDone\n'.encode('ascii')
        if out != expected:  # Git can return 0 for an already-at-child ref despite the lease.
            raise RuntimeError('CCRD exact Space update not confirmed')
        return revision


def _check_durable_mount(directory):
    # Check the opened directory's Linux mount, including bind mounts. The
    # operator still has to establish persistence and designate a single store.
    with open(f'/proc/self/fdinfo/{directory}', 'rb') as info:
        mount = next((row.split()[1] for row in info if row.startswith(b'mnt_id:\t')), None)
    if mount is not None:
        with open('/proc/self/mountinfo', 'rb') as info:
            for row in info:
                left, separator, right = row.partition(b' - ')
                if separator and left.split(maxsplit=1)[0] == mount:
                    if right.partition(b' ')[0].decode('ascii') in _DURABLE_FS:
                        return
                    break
    raise RuntimeError('CCRD claim store is not on a supported durable local mount')


class ParentClaim:
    """Create once for fixed Space/main + parent, regardless of plan or child.

    Provision ONE stable, private local directory (0700) on durable Linux
    storage, including its directory entry, before use. All writers must use
    that same store. Never rotate, empty or restore a stale copy to resume
    dispatch. No cross-store lock or protection from trusted-user changes.
    """

    def __init__(self, store_dir, *, parent_revision):
        self._parent = _oid(parent_revision)
        path = _trusted_directory(store_dir)
        if any(path.is_relative_to(root) for root in _DISPOSABLE_ROOTS):
            raise ValueError('CCRD claim store must be a designated durable directory')
        info = path.stat()
        if not stat.S_ISDIR(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o700 or info.st_uid != os.geteuid():
            raise ValueError('CCRD claim store must be privately owned (0700)')
        self._identity = (info.st_dev, info.st_ino)
        self._path = path
        self._lock = threading.Lock()
        self._attempted = False
        self._grant = None

    @property
    def parent_revision(self):
        return self._parent

    def __call__(self, plan_sha256):
        if type(plan_sha256) is not str or not _SHA256.fullmatch(plan_sha256):
            raise ValueError('CCRD claim requires the approved plan SHA-256')
        with self._lock:
            if self._attempted:
                return False
            self._attempted = True
            try:
                if not self._create(plan_sha256):
                    return False
            except OSError:
                raise RuntimeError('CCRD durable claim unconfirmed; do not replay') from None
            self._grant = (os.getpid(), plan_sha256)
            return True

    def _create(self, plan_sha256):
        key = f'vomebook-Search-main-{self._parent}.claim'
        body = f'ccrd-space-dispatch-v1\n{SPACE_URL}\n{MAIN}\n{self._parent}\n{plan_sha256}\n'.encode('ascii')
        directory = os.open(self._path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            info = os.fstat(directory)
            if ((info.st_dev, info.st_ino) != self._identity or stat.S_IMODE(info.st_mode) != 0o700
                    or info.st_uid != os.geteuid()):
                raise RuntimeError('CCRD durable claim store changed')
            _check_durable_mount(directory)
            try:
                fd = os.open(key, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory)
            except FileExistsError:
                return False  # Empty, corrupt, foreign or partial claims also block.
            with os.fdopen(fd, 'wb') as record:
                record.write(body)
                record.flush()
                os.fsync(record.fileno())
                created = os.fstat(record.fileno())
            os.fsync(directory)
            fd = os.open(key, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
            with os.fdopen(fd, 'rb') as record:
                readback = os.fstat(record.fileno())
                if (created.st_ino != readback.st_ino or not stat.S_ISREG(readback.st_mode)
                        or record.read(len(body) + 1) != body):
                    raise RuntimeError('CCRD durable claim readback differs; do not replay')
            return True
        finally:
            os.close(directory)

    def _consume(self, plan_sha256):
        with self._lock:
            if self._grant != (os.getpid(), plan_sha256):
                return False
            self._grant = None  # Consumed even on preflight failure, cancellation or timeout.
            return True


class SpaceDispatch:
    """Bind an approved plan/tree, durable claim and caller-supplied HF token.

    Pass claim_once and promote to bootstrap.apply_once. The trusted read-only
    verify_lfs callback must prove all referenced LFS objects already exist in
    this Space for the exact tree (called with space, revision and tree kwargs).
    Establish this evidence before claiming; any unconfirmed proof at dispatch
    consumes the claim and sends nothing. No CLI, implicit push, backoff or replay. Token enters only the HTTPS child
    environment; trust the local process/OS boundary as with any injected secret.
    """

    def __init__(self, git, *, claim, approved_plan_sha256, approved_tree, token, verify_lfs):
        if (not isinstance(git, GitQuarantine) or not isinstance(claim, ParentClaim)
                or type(approved_plan_sha256) is not str or not _SHA256.fullmatch(approved_plan_sha256)
                or type(approved_tree) is not dict or approved_tree.keys() != {'parent_revision', 'revision', 'tree', 'files'}
                or _oid(approved_tree['parent_revision']) != claim.parent_revision
                or _oid(approved_tree['revision']) == claim.parent_revision
                or type(approved_tree['files']) is not int or not 2 <= approved_tree['files'] <= MAX_FILES):
            raise ValueError('CCRD dispatch requires the approved exact plan, parent and compact tree')
        _oid(approved_tree['tree'])
        if type(token) is not str or not re.fullmatch(r'hf_[a-zA-Z0-9]{1,509}', token) or not callable(verify_lfs):
            raise ValueError('CCRD dispatch requires a scoped HF token and independent LFS proof')
        self._git, self._claim = git, claim
        self._plan, self._tree = approved_plan_sha256, dict(approved_tree)
        self._token, self._verify_lfs = token, verify_lfs

    def claim_once(self, plan_sha256):
        return plan_sha256 == self._plan and self._claim(plan_sha256)

    def promote(self, *, parent_revision, revision):
        if not self._claim._consume(self._plan):
            raise RuntimeError('no unused durable CCRD Space dispatch claim')
        if (_oid(parent_revision) != self._tree['parent_revision'] or _oid(revision) != self._tree['revision']
                or self._git.tree_identity(revision) != self._tree):
            raise ValueError('CCRD dispatch differs from the approved direct child')
        try:
            present = self._verify_lfs(space=SPACE, revision=revision, tree=self._tree['tree'])
        except Exception:
            raise RuntimeError('CCRD Space LFS proof unavailable') from None
        if present is not True:
            raise ValueError('CCRD Space LFS objects not independently verified')
        try:
            return self._git._send_main(parent_revision, revision, self._token)
        except Exception:
            raise RuntimeError('CCRD Space dispatch unconfirmed; observe without replay') from None
