"""Offline cutover/repair composition; Git objects and claim files are real, providers are not."""
import http.client
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
from urllib.parse import quote

from scripts import ccrd_raw_bootstrap as bootstrap
from scripts import ccrd_raw_bootstrap_git as adapter
from scripts import ccrd_raw_bootstrap_hub as wire
from scripts import ccrd_raw_bootstrap_repair as repair
from tests import test_ccrd_raw_bootstrap as fixtures
from tests.test_ccrd_raw_bootstrap_git import git
from tests.test_ccrd_raw_bootstrap_hub import Response
from tests.test_ccrd_raw_release import record


INDEX, RAW = 'data/index-release.json', 'data/raw-release.json'
MAIN, URL = 'refs/heads/main', 'https://huggingface.co/spaces/vomebook/Search'
API = '/api/spaces/vomebook/Search'
LFS_PATH = 'asset.bin'
TOKEN = 'hf_FixtureOnly'  # Syntax fixture; never sent.
digest, canonical = bootstrap.lifecycle.digest, bootstrap.lifecycle.canonical

# Reconstruct the synthetic view in a fresh interpreter, observe, then probe
# the replay barrier through apply_once. The real claim must survive both.
REOPEN = """
from pathlib import Path
import sys
from tests.test_ccrd_raw_bootstrap_composition import BootstrapCompositionTests

case = BootstrapCompositionTests()
try:
    case.setUp()
    case.assertEqual(case.original_sha, sys.argv[2])
    case.client.objects.update(case.staged_objects)
    claims = Path(sys.argv[1])
    before = case.checkpoint(claims)
    case.assertIsNone(case.observe_original())  # Still P is not proof the send cannot land.
    case.assertEqual(case.consumer_reads, [])
    with case.assertRaisesRegex(ValueError, 'already claimed'):
        case.apply_original(claims)
    case.assertEqual(case.checkpoint(claims), before)
finally:
    case.doCleanups()
"""


class BootstrapCompositionTests(unittest.TestCase):
    def setUp(self):
        seed = fixtures.BootstrapTests()
        self.addCleanup(seed.doCleanups)
        seed.setUp()
        # Existing tiny byte-backed closure, with the production pin-bound store on a fake client.
        self.client = seed.install_transport().client
        self.prepared, self.store, self.pointer = seed.prepared, seed.store, seed.pointer
        self.cw0 = seed.seed.base
        self.staged_objects = {self.prepared.pin_path: self.prepared.pin_bytes, **dict(self.prepared.artifacts)}

        scratch = Path(self.enterContext(tempfile.TemporaryDirectory(prefix='ccrd-composition-', dir='/tmp')))
        self.repo = scratch / 'fixture.git'
        self.local_git(scratch, 'init', '--bare', '--template=', '--object-format=sha1',
                       '--initial-branch=main', str(self.repo))
        payload = b'tiny synthetic LFS payload\n'
        self.lfs_provider = {'vomebook/Search': payload}
        incumbent = {INDEX: self.prepared.index_activation, 'app.py': b'# incumbent\n',
                     LFS_PATH: self.lfs_pointer(payload),
                     '.gitattributes': b'asset.bin filter=lfs diff=lfs merge=lfs -text\n'}
        self.parent, _ = self.commit(incumbent)
        failed = {**incumbent, RAW: self.prepared.raw_activation}
        self.failed, self.failed_tree = self.commit(failed, self.parent)
        fixed = {**failed, 'app.py': b'# forward fix\n'}
        self.fixed, self.fixed_tree = self.commit(fixed, self.failed)
        self.files = {self.parent: incumbent, self.failed: failed, self.fixed: fixed}
        pack = scratch / 'fixture.pack'
        pack.write_bytes(self.local_git(self.repo, 'pack-objects', '--stdout', '--revs',
                                        input=f'{self.fixed}\n'.encode()))
        self.git = self.enterContext(adapter.GitQuarantine(pack, scratch_dir=scratch))
        self.main, self.runtime = self.parent, ('RUNNING', self.parent)
        self.dispatch_events, self.consumer_reads = [], []
        self.land, self.ack = False, False
        self.enterContext(patch.object(self.git, '_run', new=self.git_recorder(self.git._run)))
        self.readers = dict(hub=self.hub_reader(), pointer_store=self.pointer, store=self.store)
        self.original = bootstrap.make_plan(self.prepared, **self.failed_tree, pointer_etag=fixtures.ETAG)
        self.original_sha = digest(self.original)

    @staticmethod
    def local_git(repo, *args, input=None):
        return git(repo, *args, input=input, identity={
            'GIT_ALLOW_PROTOCOL': '', 'GIT_AUTHOR_DATE': '1700000000 +0000',
            'GIT_COMMITTER_DATE': '1700000000 +0000'})

    def commit(self, files, parent=None):
        entries = []
        for path, raw in files.items():
            oid = self.local_git(self.repo, 'hash-object', '-w', '--stdin', input=raw).strip()
            entries.append(b'100644 ' + oid + b'\t' + path.encode() + b'\n')
        self.local_git(self.repo, 'update-index', '--index-info', input=b''.join(entries))
        tree = self.local_git(self.repo, 'write-tree').strip().decode()
        parents = () if parent is None else ('-p', parent)
        revision = self.local_git(self.repo, 'commit-tree', tree, *parents, input=b'synthetic\n').strip().decode()
        return revision, dict(parent_revision=parent, revision=revision, tree=tree, files=len(files))

    def hub_reader(self):
        # Only the read endpoints are routed; POST paths-info is a metadata query.
        routes = {('GET', '/api/whoami-v2'): Response({'name': 'fixture'}),
                  ('GET', API + '/variables'): Response({}), ('GET', API + '/secrets'): Response({})}
        for revision, files in self.files.items():
            routes['GET', f'{API}/revision/{revision}?expand=sha'] = Response({'id': wire.SPACE, 'sha': revision})
            entries = []
            for path in (INDEX, RAW):
                if path in files:
                    raw = files[path]
                    entries.append(dict(path=path, type='file', size=len(raw), oid=record(path, raw)['git_blob']))
                    routes['GET', f'/api/resolve-cache/spaces/{wire.SPACE}/{revision}/{quote(path, safe="")}'] = (
                        Response(raw, **{'X-Repo-Commit': revision}))
            routes['POST', f'{API}/paths-info/{revision}'] = Response(entries)

        client = Mock()

        def request(method, path, **_):
            if (method, path) == ('GET', f'{API}/revision/main?expand=sha'):
                response = Response({'id': wire.SPACE, 'sha': self.main})
            elif (method, path) == ('GET', API + '/runtime'):
                stage, revision = self.runtime
                response = Response({'stage': stage, 'sha': revision, 'devMode': False})
            else:
                response = routes[method, path]
            client.getresponse.return_value = response

        client.request.side_effect = request
        self.enterContext(patch.object(http.client, 'HTTPSConnection', return_value=client))
        return wire.HubRead(token=TOKEN, expected_actor='fixture', git=self.git)

    def git_recorder(self, run):
        def invoke(*args, https_env=None, **kwargs):
            if https_env is None:
                self.assertNotIn('push', args)
                self.assertFalse(any(arg.startswith(('https://', 'http://')) for arg in args))
                return run(*args, **kwargs)
            options = args[args.index('push') + 1:]
            lease, = (arg for arg in options if arg.startswith('--force-with-lease='))
            url, refspec = options[options.index('--') + 1:]
            self.dispatch_events.append(('git', lease, url, refspec))
            parent, revision = lease.rsplit(':', 1)[1], refspec.split(':', 1)[0]
            landed = self.land and self.main == parent
            if landed:
                self.main = revision
            if not self.ack or not landed:
                raise TimeoutError('synthetic lost dispatch response')
            return f'To {url}\n \t{refspec}\t{parent}..{revision}\nDone\n'.encode()
        return invoke

    @staticmethod
    def lfs_pointer(payload):
        return (f'version https://git-lfs.github.com/spec/v1\n'
                f'oid sha256:{digest(payload)}\nsize {len(payload)}\n').encode()

    def verify_lfs(self, *, space, revision, tree):
        self.dispatch_events.append(('lfs', space, revision, tree))
        # Model independent presence with a synthetic provider payload, not a live LFS read.
        pointer = self.lfs_pointer(self.lfs_provider[space])
        return self.git.read_exact(revision, LFS_PATH, len(pointer)) == pointer

    def consumer_get(self, url, _limit):
        self.consumer_reads.append(url)
        selectors = self.files[self.runtime[1]]
        if url == bootstrap.consumer.BASE + '/api/download/CW:0':
            return self.cw0
        self.assertEqual(url, bootstrap.consumer.BASE + '/api/index-status')
        names = sorted(bootstrap.consumer.SOURCES)
        index, raw = selectors[INDEX], selectors[RAW]
        manifest = self.client.objects[json.loads(index)['path']]
        bucket = dict(generation=json.loads(manifest)['generation'], index_manifest_sha256=digest(manifest),
                      raw_activation_sha256=digest(raw), base_metadata_sha256=json.loads(raw)['base_metadata']['sha256'],
                      sources=names, state='ready', source='space-activation', pointer_error=None)
        return canonical(dict(ready=True, state='ready', loaded_sources=names, building_sources=[],
                              ocr_release=None, bucket=bucket))

    def stage(self):
        incumbent = dict(self.client.objects)
        result = bootstrap.stage(self.prepared, self.original, approved_plan_sha256=self.original_sha,
                                 git=self.git, check_writers=lambda: True, **self.readers)
        self.assertEqual(result['members_verified'], len(self.prepared.members))
        self.assertEqual([put['Key'] for put in self.client.puts], list(self.staged_objects))
        self.assertEqual(self.client.objects, {**incumbent, **self.staged_objects})

    def claim_store(self):
        # /tmp is intentionally forbidden for claims. Provision a private,
        # separate test directory and sync its entry on the real local mount.
        home = Path.home().resolve()
        path = self.enterContext(tempfile.TemporaryDirectory(prefix='.ccrd-composition-claims-', dir=home))
        fd = os.open(home, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        return Path(path)

    def dispatch(self, claims, sha, tree):
        claim = adapter.ParentClaim(claims, parent_revision=tree['parent_revision'])
        job = adapter.SpaceDispatch(self.git, claim=claim, approved_plan_sha256=sha, approved_tree=tree,
                                    token=TOKEN, verify_lfs=self.verify_lfs)
        return dict(git=self.git, check_writers=lambda: True, claim_once=job.claim_once, promote=job.promote)

    def apply_original(self, claims):
        return bootstrap.apply_once(self.prepared, self.original, approved_plan_sha256=self.original_sha,
                                    **self.dispatch(claims, self.original_sha, self.failed_tree), **self.readers)

    def observe_original(self):
        return bootstrap.observe(self.prepared, self.original, approved_plan_sha256=self.original_sha,
                                 get_consumer=self.consumer_get, **self.readers)

    def assert_dispatches(self, *trees):
        expected = []
        for tree in trees:
            expected.extend((('lfs', 'vomebook/Search', tree['revision'], tree['tree']),
                             ('git', f"--force-with-lease={MAIN}:{tree['parent_revision']}", URL,
                              f"{tree['revision']}:{MAIN}")))
        self.assertEqual(self.dispatch_events, expected)

    def checkpoint(self, claims):
        return (dict(self.client.objects), self.client.put_wire_attempts, self.pointer.read_for_update(),
                list(self.dispatch_events), {p.name: (p.stat().st_ino, p.read_bytes()) for p in claims.iterdir()})

    def assert_claim(self, claims, parent, sha):
        path = claims / f'vomebook-Search-main-{parent}.claim'
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(path.read_bytes(), f'ccrd-space-dispatch-v1\n{URL}\n{MAIN}\n{parent}\n{sha}\n'.encode())

    def assert_observed_closure(self, log_start):
        paths = {self.prepared.pin_path, *(ref[0] for ref in self.prepared.members)}
        self.assertEqual(set(self.client.log[log_start:]), {('GetObject', path) for path in paths})
        self.assertEqual(self.consumer_reads, [bootstrap.consumer.BASE + path for path in
                         ('/api/index-status', '/api/download/CW:0', '/api/index-status')])
        self.assertEqual(self.pointer.read_for_update(), (self.prepared.index_manifest, fixtures.ETAG))

    def test_lost_dispatch_on_parent_is_observe_only_across_invocations(self):
        claims = self.claim_store()
        self.stage()
        with patch.object(self.pointer, 'etag', '"same-bytes-new-etag"'):
            with self.assertRaisesRegex(ValueError, 'ETag changed'):
                self.apply_original(claims)
        self.assertEqual(list(claims.iterdir()), [])
        self.assert_dispatches()

        with self.assertRaisesRegex(bootstrap.ObservationRequired, 'inspect without replay'):
            self.apply_original(claims)
        self.assert_dispatches(self.failed_tree)
        self.assert_claim(claims, self.parent, self.original_sha)
        checkpoint = self.checkpoint(claims)
        self.assertEqual(len(checkpoint[-1]), 1)
        subprocess.run([sys.executable, '-B', '-c', REOPEN, str(claims), self.original_sha], check=True, timeout=30,
                       cwd=Path(__file__).resolve().parents[1],
                       env={'PATH': '/usr/bin:/bin', 'HOME': str(Path.home()), 'TMPDIR': '/tmp'})
        self.assertEqual(self.checkpoint(claims), checkpoint)

        self.main, self.runtime = self.failed, ('RUNNING', self.failed)  # Delayed landing, no second send.
        start = len(self.client.log)
        expected = canonical({**json.loads(self.original), 'kind': bootstrap.RECEIPT_KIND,
                              'plan_sha256': self.original_sha})
        self.assertEqual(self.observe_original(), expected)
        self.assert_observed_closure(start)
        self.assertEqual(self.checkpoint(claims), checkpoint)

    def test_attributed_failed_child_repairs_only_to_exact_direct_child(self):
        claims = self.claim_store()
        self.stage()
        self.land = True
        with self.assertRaises(bootstrap.ObservationRequired):
            self.apply_original(claims)  # P -> F landed, response lost.
        self.assertEqual(self.main, self.failed)
        self.assert_dispatches(self.failed_tree)
        diff = ('app.py',)
        plan = repair.make_plan(self.prepared, self.original, approved_original_sha256=self.original_sha,
                                **self.fixed_tree, failed_stage='RUNTIME_ERROR', changed_paths=diff)
        sha = digest(plan)
        approvals = dict(approved_original_sha256=self.original_sha, approved_repair_sha256=sha)
        inputs = (self.prepared, self.original, plan)
        self.runtime = ('RUNTIME_ERROR', self.parent)
        before = self.checkpoint(claims)
        with self.assertRaisesRegex(ValueError, 'exact settled failure'):
            repair.apply_once(*inputs, **approvals, **self.readers, **self.dispatch(claims, sha, self.fixed_tree))
        self.assertEqual(self.checkpoint(claims), before)

        observe = dict(**approvals, **self.readers, check_writers=lambda: True, get_consumer=self.consumer_get)
        self.runtime = ('RUNTIME_ERROR', self.failed)
        self.assertIsNone(repair.observe(*inputs, **observe))  # Exact F is settled; no repair receipt yet.
        self.assertEqual(self.checkpoint(claims), before)
        self.ack = True
        sent = repair.apply_once(*inputs, **approvals, **self.readers, **self.dispatch(claims, sha, self.fixed_tree))
        self.assertEqual((sent['revision'], sent['runtime_verified'], sent['pointer_written']), (self.fixed, False, False))
        self.assert_dispatches(self.failed_tree, self.fixed_tree)
        self.assert_claim(claims, self.parent, self.original_sha)
        self.assert_claim(claims, self.failed, sha)
        after = self.checkpoint(claims)
        self.assertEqual(after[:3], before[:3])  # F -> R adds only one claim and one recorded send.
        self.assertEqual(len(after[-1]), 2)
        self.assertEqual({name: after[-1][name] for name in before[-1]}, before[-1])

        self.runtime = ('RUNNING_BUILDING', self.failed)
        with self.assertRaises(bootstrap.recovery.RuntimePending):
            repair.observe(*inputs, **observe)
        self.assertEqual(self.consumer_reads, [])
        self.runtime = ('RUNNING', self.fixed)
        start = len(self.client.log)
        raw = repair.observe(*inputs, **observe)
        expected = canonical({**json.loads(plan), 'kind': repair.RECEIPT_KIND, 'plan_sha256': sha})
        receipt = repair.read_receipt(raw, approved_receipt_sha256=digest(expected), prepared=self.prepared,
                                      original_raw=self.original, repair_raw=plan, **approvals)
        self.assertEqual({key: receipt[key] for key in self.fixed_tree}, self.fixed_tree)
        self.assertEqual((receipt['original_plan_sha256'], receipt['changed_paths']), (self.original_sha, list(diff)))
        original = json.loads(self.original)
        retained = dict(pin={'path': self.prepared.pin_path, 'bytes': len(self.prepared.pin_bytes),
                             'sha256': digest(self.prepared.pin_bytes)},
                        index_activation_sha256=digest(self.prepared.index_activation),
                        index_manifest_sha256=digest(self.prepared.index_manifest),
                        raw_activation_sha256=digest(self.prepared.raw_activation), pointer_etag=fixtures.ETAG)
        self.assertEqual({key: original[key] for key in retained}, retained)
        self.assertEqual({key: receipt[key] for key in retained}, retained)
        self.assert_observed_closure(start)
        self.assertEqual(self.checkpoint(claims), after)


if __name__ == '__main__':
    unittest.main()
