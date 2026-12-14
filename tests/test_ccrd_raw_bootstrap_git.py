"""No Hub/credentials: real file-transport refs plus recorded HTTPS invocation."""
import base64
import concurrent.futures
import io
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

from scripts import ccrd_raw_bootstrap_git as adapter


GIT = '/usr/bin/git'
MAIN = 'refs/heads/main'
URL = 'https://huggingface.co/spaces/vomebook/Search'
PLAN = 'a' * 64
TOKEN = 'hf_NotARealToken'
ACTIVATION = 'data/index-release.json'
RAW = 'data/raw-release.json'
ENV = {'PATH': '/usr/bin:/bin', 'LC_ALL': 'C', 'HOME': '/dev/null', 'GIT_CONFIG_GLOBAL': '/dev/null',
       'GIT_CONFIG_NOSYSTEM': '1', 'GIT_ALLOW_PROTOCOL': 'file', 'GIT_TERMINAL_PROMPT': '0',
       'GIT_AUTHOR_NAME': 'vomebook', 'GIT_AUTHOR_EMAIL': 'vomebook@gmail.com',
       'GIT_COMMITTER_NAME': 'vomebook', 'GIT_COMMITTER_EMAIL': 'vomebook@gmail.com'}


def git(repo, *args, input=None, identity=None):
    return subprocess.run([GIT, '-C', str(repo), '-c', 'core.hooksPath=/dev/null', *args], env={**ENV, **(identity or {})},
                          input=input, capture_output=True, check=True, timeout=15).stdout


class ClaimTests(unittest.TestCase):
    def setUp(self):
        self.directory = self.enterContext(tempfile.TemporaryDirectory(prefix='.ccrd-test-claims-', dir=Path.cwd()))
        self.parent = '1' * 40

    def claim(self, parent=None):
        return adapter.ParentClaim(self.directory, parent_revision=parent or self.parent)

    def test_competing_plans_across_processes_get_one_durable_grant(self):
        child = ('from scripts.ccrd_raw_bootstrap_git import ParentClaim\n'
                 'import sys\n'
                 'print(ParentClaim(sys.argv[1], parent_revision=sys.argv[2])(sys.argv[3]))\n')

        def attempt(i):
            return subprocess.run([sys.executable, '-B', '-c', child, self.directory, self.parent, f'{i:064x}'],
                                  env={'PATH': '/usr/bin:/bin'}, capture_output=True, check=True, timeout=15).stdout.strip()

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(attempt, range(8)))
        self.assertEqual([b'False'] * 7 + [b'True'], sorted(results))
        self.assertFalse(self.claim()(PLAN))
        self.assertTrue(self.claim('2' * 40)(PLAN))
        record = next(Path(self.directory).glob(f'*-{self.parent}.claim'))
        self.assertEqual(record.stat().st_mode & 0o777, 0o600)
        self.assertEqual(record.read_text().splitlines(), ['ccrd-space-dispatch-v1', URL, MAIN, self.parent,
                                                            f'{results.index(b"True"):064x}'])

    def test_write_uncertainty_and_corrupt_or_partial_claim_are_never_replayed(self):
        for i in (0, 1):
            parent = str(i + 2) * 40
            claim = self.claim(parent)
            steps = [None] * i + [OSError('synthetic fsync failure')]
            with patch.object(os, 'fsync', side_effect=steps) as fsync:
                with self.assertRaisesRegex(RuntimeError, 'unconfirmed; do not replay'):
                    claim(PLAN)
                self.assertEqual(fsync.call_count, i + 1)
            self.assertFalse(claim._consume(PLAN))
            self.assertFalse(claim(PLAN))
            self.assertFalse(self.claim(parent)('b' * 64))
        record = Path(self.directory) / f'vomebook-Search-main-{self.parent}.claim'
        record.touch()
        self.assertFalse(self.claim()(PLAN))
        self.assertEqual(record.read_bytes(), b'')

    def test_claim_checks_the_opened_mount_not_only_the_path(self):
        # Simulate a disposable bind mount at the otherwise trusted path.
        mounts = b'12 1 0:0 / /tmp rw - ext4 none rw\n34 12 0:0 / /other rw - tmpfs none rw\n'
        with patch('builtins.open', side_effect=[io.BytesIO(b'mnt_id:\t34\n'), io.BytesIO(mounts)]):
            with self.assertRaisesRegex(RuntimeError, 'supported durable local mount'):
                self.claim()(PLAN)
        self.assertFalse(list(Path(self.directory).iterdir()))

    def test_claim_checks_store_identity_and_does_not_create_a_new_store(self):
        directory = Path(self.directory)
        old = directory / 'original'
        actual = directory / 'store'
        actual.mkdir(mode=0o700)
        claim = adapter.ParentClaim(actual, parent_revision=self.parent)
        actual.rename(old)
        actual.mkdir(mode=0o700)
        with self.assertRaisesRegex(RuntimeError, 'store changed'):
            claim(PLAN)
        self.assertFalse(list(actual.iterdir()))
        with self.assertRaises(ValueError):
            adapter.ParentClaim('/tmp', parent_revision=self.parent)
        with self.assertRaises(OSError):
            adapter.ParentClaim(actual / 'missing', parent_revision=self.parent)
        actual.chmod(0o755)
        with self.assertRaises(ValueError):
            adapter.ParentClaim(actual, parent_revision=self.parent)


class GitTests(unittest.TestCase):
    def setUp(self):
        spawn = subprocess.Popen

        def offline(args, **kwargs):
            if any(arg.startswith(('http://', 'https://')) for arg in args):
                self.fail('unexpected network command in Git fixture')
            return spawn(args, **kwargs)

        self.enterContext(patch.object(subprocess, 'Popen', side_effect=offline))
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix='.ccrd-test-git-', dir=Path.cwd())))
        self.src = self.root / 'source.git'
        git(self.root, 'init', '--bare', '--template=', '--initial-branch=main', str(self.src))
        index = self.blob(b'index json\n')
        raw = self.blob(b'raw json\n')
        data = self.mktree(('100644', 'blob', index, 'index-release.json'))
        old = self.mktree(('040000', 'tree', data, 'data'), ('100644', 'blob', index, 'remove.txt'),
                          ('100644', 'blob', index, '[literal].txt'), ('100644', 'blob', index, 'tool'))
        self.base = self.commit(old)
        self.parent = self.commit(old, self.base)
        data = self.mktree(('100644', 'blob', index, 'index-release.json'), ('100644', 'blob', raw, 'raw-release.json'))
        self.tree = self.mktree(('040000', 'tree', data, 'data'), ('100644', 'blob', index, '[literal].txt'),
                                ('100755', 'blob', index, 'tool'))
        self.child = self.commit(self.tree, self.parent)
        self.other = self.commit(old, self.parent, message=b'concurrent child\n')
        git(self.src, 'update-ref', MAIN, self.child)
        self.depth2 = self.root / 'depth2.git'
        git(self.root, 'clone', '--bare', '--depth=2', '--no-tags', self.src.as_uri(), str(self.depth2))
        self.assertEqual((self.depth2 / 'shallow').read_text(), self.parent + '\n')
        self.identity = dict(parent_revision=self.parent, revision=self.child, tree=self.tree, files=4)
        self.claim_dir = self.root / 'claims'
        self.claim_dir.mkdir(mode=0o700)

    def blob(self, contents):
        return git(self.src, 'hash-object', '-w', '--stdin', input=contents).strip().decode()

    def mktree(self, *entries):
        return git(self.src, 'mktree', '-z', input=''.join(f'{mode} {kind} {oid}\t{name}\0' for mode, kind, oid, name
                                                        in entries).encode()).strip().decode()

    def commit(self, tree, *parents, message=b'synthetic\n', identity=None):
        args = [arg for parent in parents for arg in ('-p', parent)]
        return git(self.src, 'commit-tree', tree, *args, input=message, identity=identity).strip().decode()

    def quarantine(self, revision=None, *, shallow=True, source=None):
        src = source or (self.depth2 if shallow else self.src)
        pack = self.root / 'fixture.pack'
        pack.write_bytes(git(src, 'pack-objects', '--stdout', '--revs', input=((revision or self.child) + '\n').encode()))
        return self.enterContext(adapter.GitQuarantine(pack, shallow_parent=self.parent if shallow else None,
                                                       scratch_dir=self.root))

    def dispatch(self, repo, **kwargs):
        return adapter.SpaceDispatch(repo, **{'claim': adapter.ParentClaim(self.claim_dir, parent_revision=self.parent),
                                              'approved_plan_sha256': PLAN, 'approved_tree': self.identity,
                                              'token': TOKEN, 'verify_lfs': lambda **_: True, **kwargs})

    def test_depth_two_identity_exact_reads_and_sorted_repair_paths(self):
        repo = self.quarantine()
        self.assertEqual(repo.tree_identity(self.child), self.identity)
        self.assertEqual(repo.read_exact(self.child, ACTIVATION, 11), b'index json\n')
        self.assertEqual(repo.read_exact(self.parent, ACTIVATION, 11), b'index json\n')
        self.assertEqual(repo.read_exact(self.child, '[literal].txt', 11), b'index json\n')
        self.assertEqual(repo.changed_paths(self.child), (RAW, 'remove.txt', 'tool'))
        with self.assertRaisesRegex(ValueError, 'exceeds limit'):
            repo.read_exact(self.child, ACTIVATION, 10)
        for path in ('data', 'data/', 'data/*.json', 'data/../tool', 'absent', 'data/./index-release.json'):
            with self.subTest(path=path), self.assertRaises(ValueError):
                repo.read_exact(self.child, path, 100)
        for revision in ('main', self.child[:12], self.child.upper(), self.child + '^', self.tree):
            with self.subTest(revision=revision), self.assertRaises(ValueError):
                repo.tree_identity(revision)

    def test_one_shallow_store_witnesses_cutover_and_forward_repair(self):
        after = git(self.src, 'ls-tree', '-z', self.tree) + f'100644 blob {self.blob(b"code")}\tapp.py\0'.encode()
        repair_tree = git(self.src, 'mktree', '-z', input=after).strip().decode()
        repair = self.commit(repair_tree, self.child, message=b'repair\n')
        git(self.src, 'update-ref', MAIN, repair)
        depth3 = self.root / 'depth3.git'
        git(self.root, 'clone', '--bare', '--depth=3', '--no-tags', self.src.as_uri(), str(depth3))
        repo = self.quarantine(repair, source=depth3)
        self.assertEqual(repo.tree_identity(self.child), self.identity)
        self.assertEqual(repo.tree_identity(repair), dict(parent_revision=self.child, revision=repair,
                                                          tree=repair_tree, files=5))
        self.assertEqual(repo.changed_paths(repair), ('app.py',))

    def test_rejects_tag_merge_root_bad_identity_special_mode_and_oversize_tree(self):
        tag = git(self.src, 'mktag', input=(f'object {self.child}\ntype commit\ntag test\n'
                                           'tagger vomebook <vomebook@gmail.com> 1730000000 +0000\n\ntag\n').encode())
        special = self.mktree(('120000', 'blob', self.blob(b'tool'), 'symlink'))
        submodule = self.mktree(('160000', 'commit', self.parent, 'submodule'))
        empty_dir = self.mktree(('040000', 'tree', self.mktree(), 'extra'),
                                ('100644', 'blob', self.blob(b'content'), 'file'))
        cases = [tag.strip().decode(), self.base, self.commit(self.tree, self.parent, self.other),
                 self.commit(self.tree, self.parent, identity={'GIT_AUTHOR_EMAIL': 'other@example.invalid'}),
                 self.commit(self.tree, self.parent, identity={'GIT_COMMITTER_NAME': 'Other'}),
                 *(self.commit(tree, self.parent) for tree in (special, submodule, empty_dir))]
        for revision in cases:
            with self.subTest(revision=revision), self.assertRaises(ValueError):
                self.quarantine(revision, shallow=False).tree_identity(revision)
        with patch.object(adapter, 'MAX_FILES', 3), self.assertRaisesRegex(ValueError, 'compact file count'):
            self.quarantine().tree_identity(self.child)

    def test_rejects_mode_that_ls_tree_normalizes(self):
        oid = self.blob(b'content')
        raw = b'100664 closed\0' + bytes.fromhex(oid) + b'100644 normal\0' + bytes.fromhex(oid)
        tree = git(self.src, 'hash-object', '-w', '--literally', '-t', 'tree', '--stdin', input=raw).strip().decode()
        self.assertNotIn(b'100664', git(self.src, 'ls-tree', tree))
        with self.assertRaisesRegex(RuntimeError, 'Git command failed'):
            self.quarantine(self.commit(tree, self.parent), shallow=False)

    def test_missing_shallow_parent_cannot_dispatch(self):
        depth1 = self.root / 'depth1.git'
        git(self.root, 'clone', '--bare', '--depth=1', '--no-tags', self.src.as_uri(), str(depth1))
        pack = self.root / 'depth1.pack'
        pack.write_bytes(git(depth1, 'pack-objects', '--stdout', '--revs', input=(self.child + '\n').encode()))
        with self.assertRaises(RuntimeError):
            adapter.GitQuarantine(pack, scratch_dir=self.root)
        repo = self.enterContext(adapter.GitQuarantine(pack, shallow_parent=self.child, scratch_dir=self.root))
        with self.assertRaisesRegex(ValueError, 'exact direct parent'):
            repo.tree_identity(self.child)

    def test_https_command_isolated_no_secret_in_argv_no_implicit_push(self):
        original = subprocess.Popen
        seen = []
        helpers = ('git', 'git-remote-https')

        def launch(args, **kwargs):
            if not any(arg.startswith('--git-dir=') for arg in args):
                return original(args, **kwargs)  # Test fixture pack creation.
            env = kwargs['env']
            self.assertNotIn('GIT_CONFIG_PARAMETERS', env)
            self.assertNotIn('HTTPS_PROXY', env)
            self.assertNotIn('GIT_TRACE', env)
            self.assertNotIn('GIT_OBJECT_DIRECTORY', env)
            self.assertNotIn(TOKEN, repr(args))
            self.assertEqual(kwargs['stderr'], subprocess.DEVNULL)
            if 'push' not in args:
                self.assertEqual(env['GIT_ALLOW_PROTOCOL'], '')
                self.assertNotIn('GIT_CONFIG_VALUE_0', env)
                return original(args, **kwargs)
            seen.append(True)
            self.assertEqual(args[args.index('push') + 1:], ['--porcelain', '--no-follow-tags', '--no-signed',
                             '--no-recurse-submodules', '--no-verify', f'--force-with-lease={MAIN}:{self.parent}',
                             '--', URL, f'{self.child}:{MAIN}'])
            for key in ('http.followRedirects=false', 'http.proxy=', 'http.sslVerify=true', 'http.version=HTTP/1.1',
                        f'http.{URL}.extraHeader=Connection: close', 'credential.helper=', 'core.hooksPath=/dev/null'):
                self.assertIn(key, args)
            self.assertEqual(env['GIT_ALLOW_PROTOCOL'], 'https')
            quarantine = Path(next(arg.split('=', 1)[1] for arg in args if arg.startswith('--git-dir=')))
            self.assertNotEqual(quarantine, self.src)
            self.assertNotIn('[remote ', (quarantine / 'config').read_text())
            self.assertFalse((quarantine / 'objects/info/alternates').exists())
            self.assertEqual(env['GIT_CONFIG_KEY_0'], f'http.{URL}.extraHeader')
            self.assertEqual(env['GIT_CONFIG_VALUE_0'], 'Authorization: Basic ' +
                             base64.b64encode(('vomebook:' + TOKEN).encode()).decode())
            self.assertEqual(sorted(p.name for p in Path(env['GIT_EXEC_PATH']).iterdir()), list(helpers))
            output = f'To {URL}\n \t{self.child}:{MAIN}\t{self.parent}..{self.child}\nDone\n'
            return original(['/usr/bin/printf', '%s', output], **kwargs)

        poisoned = {'GIT_CONFIG_PARAMETERS': "'url.file:///wrong.insteadOf=https://huggingface.co'",
                    'GIT_DIR': str(self.src), 'GIT_CONFIG_GLOBAL': '/wrong', 'GIT_TRACE': '1',
                    'HTTPS_PROXY': 'http://example.invalid', 'GIT_OBJECT_DIRECTORY': '/wrong',
                    'GIT_EXEC_PATH': '/wrong', 'GIT_TEMPLATE_DIR': '/wrong', 'HOME': str(self.src)}
        with patch.dict(os.environ, poisoned, clear=True), patch.object(subprocess, 'Popen', side_effect=launch):
            repo = self.quarantine()
            verify = Mock(return_value=True)
            job = self.dispatch(repo, verify_lfs=verify)
            with self.assertRaisesRegex(RuntimeError, 'no unused durable'):
                job.promote(parent_revision=self.parent, revision=self.child)
            self.assertFalse(job.claim_once('b' * 64))
            self.assertTrue(job.claim_once(PLAN))
            self.assertEqual(seen, [])
            self.assertEqual(job.promote(parent_revision=self.parent, revision=self.child), self.child)
            verify.assert_called_once_with(space='vomebook/Search', revision=self.child, tree=self.tree)
            with self.assertRaisesRegex(RuntimeError, 'no unused durable'):
                job.promote(parent_revision=self.parent, revision=self.child)
            self.assertEqual(seen, [True])

    def test_inexact_tree_or_unverified_lfs_consumes_claim_without_sending(self):
        repo = self.quarantine()
        for index, (kwargs, message) in enumerate((({'approved_tree': dict(self.identity, files=5)}, 'approved direct child'),
                                                   ({'verify_lfs': lambda **_: False}, 'not independently verified'))):
            with self.subTest(message=message):
                store = self.claim_dir / str(index)
                store.mkdir(mode=0o700)
                claim = adapter.ParentClaim(store, parent_revision=self.parent)
                job = self.dispatch(repo, claim=claim, **kwargs)
                self.assertTrue(job.claim_once(PLAN))
                with patch.object(repo, '_send_main') as send:
                    with self.assertRaisesRegex(ValueError, message):
                        job.promote(parent_revision=self.parent, revision=self.child)
                    send.assert_not_called()
                self.assertFalse(adapter.ParentClaim(store, parent_revision=self.parent)('b' * 64))

    def test_lease_cannot_be_used_to_skip_a_parent(self):
        repo = self.quarantine()
        job = self.dispatch(repo, claim=adapter.ParentClaim(self.claim_dir, parent_revision=self.base),
                            approved_tree=dict(self.identity, parent_revision=self.base))
        self.assertTrue(job.claim_once(PLAN))
        with patch.object(repo, '_send_main') as send:
            with self.assertRaisesRegex(ValueError, 'approved direct child'):
                job.promote(parent_revision=self.base, revision=self.child)
            send.assert_not_called()

    def test_uncertain_transport_redacts_diagnostics_and_refuses_replay(self):
        repo = self.quarantine()
        job = self.dispatch(repo)
        self.assertTrue(job.claim_once(PLAN))
        with patch.object(repo, '_send_main', side_effect=TimeoutError(TOKEN)) as send:
            with self.assertRaisesRegex(RuntimeError, 'observe without replay') as error:
                job.promote(parent_revision=self.parent, revision=self.child)
            self.assertNotIn(TOKEN, str(error.exception))
            with self.assertRaisesRegex(RuntimeError, 'no unused durable'):
                job.promote(parent_revision=self.parent, revision=self.child)
            self.assertEqual(send.call_count, 1)
        self.assertFalse(self.dispatch(repo, approved_plan_sha256='b' * 64).claim_once('b' * 64))

    def test_real_shallow_send_and_lease_race_against_local_bare_remote(self):
        repo = self.quarantine()
        remote = self.root / 'remote.git'
        git(self.root, 'init', '--bare', '--template=', '--initial-branch=main', str(remote))
        # Populate only the parent side. The shallow client must really send the child.
        git(self.src, 'push', remote.as_uri(), f'{self.parent}:{MAIN}', f'{self.other}:refs/heads/writer')
        git(remote, 'update-ref', 'refs/tags/keep', self.base)
        self.assertEqual(git(remote, 'rev-parse', MAIN).strip().decode(), self.parent)
        run = repo._run

        def local(*args, https_env=None, **kwargs):
            if https_env is None:
                return run(*args, **kwargs)
            # Test-only transport substitution; production has neither a URL override nor file access.
            self.assertIn(remote.as_uri(), args)
            return run(*args, https_env={'GIT_ALLOW_PROTOCOL': 'file'}, **kwargs)

        (repo._root / 'bin' / 'git-receive-pack').symlink_to(GIT)
        with patch.object(repo, '_run', side_effect=local), patch.object(adapter, 'SPACE_URL', remote.as_uri()):
            # A plain fast-forward could jump over this newly advertised ancestor. The lease must not.
            git(remote, 'update-ref', MAIN, self.base, self.parent)
            with self.assertRaises(RuntimeError):
                repo._send_main(self.parent, self.child, TOKEN)
            self.assertEqual(git(remote, 'rev-parse', MAIN).strip().decode(), self.base)
            # A concurrent sibling must not be overwritten either.
            git(remote, 'update-ref', MAIN, self.other, self.base)
            with self.assertRaises(RuntimeError):
                repo._send_main(self.parent, self.child, TOKEN)
            self.assertEqual(git(remote, 'rev-parse', MAIN).strip().decode(), self.other)
            git(remote, 'update-ref', MAIN, self.parent, self.other)
            # Move main after receive-pack advertises the right parent but before it locks the ref.
            hook = remote / 'hooks' / 'pre-receive'
            hook.parent.mkdir(exist_ok=True)
            hook.write_text(f'#!/bin/sh\nexec /usr/bin/env -i /usr/bin/git update-ref {MAIN} {self.other} {self.parent}\n')
            hook.chmod(0o700)
            with self.assertRaises(RuntimeError):
                repo._send_main(self.parent, self.child, TOKEN)
            self.assertEqual(git(remote, 'rev-parse', MAIN).strip().decode(), self.other)
            hook.unlink()
            git(remote, 'update-ref', MAIN, self.parent, self.other)
            job = self.dispatch(repo)
            self.assertTrue(job.claim_once(PLAN))
            self.assertEqual(job.promote(parent_revision=self.parent, revision=self.child), self.child)
            # Git reports "up to date" with exit 0 even though the requested lease didn't match.
            with self.assertRaisesRegex(RuntimeError, 'update not confirmed'):
                repo._send_main(self.parent, self.child, TOKEN)
        refs = git(remote, 'for-each-ref', '--format=%(refname) %(objectname)').decode().splitlines()
        self.assertEqual(refs, [f'{MAIN} {self.child}', f'refs/heads/writer {self.other}', f'refs/tags/keep {self.base}'])


if __name__ == '__main__':
    unittest.main()
