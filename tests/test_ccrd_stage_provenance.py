import copy
import hashlib
import io
import json
import stat
import subprocess
import unittest
import zipfile
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from scripts import ccrd_stage_provenance as subject


SHA = 'a' * 40
OTHER_SHA = 'b' * 40
RUN_ID = 42
ROOT = Path(__file__).resolve().parents[1]


class StageProvenanceTests(unittest.TestCase):
    def setUp(self):
        self.run = {'id': RUN_ID, 'status': 'completed', 'conclusion': 'success', 'head_branch': 'main',
                    'head_sha': SHA, 'event': 'schedule', 'path': subject.STAGE_WORKFLOW, 'run_attempt': 1}
        self.jobs = {'total_count': 1, 'jobs': [
            {'run_id': RUN_ID, 'head_sha': SHA, 'name': 'stage', 'run_attempt': 1, 'steps': [
                {'name': name, 'number': number, 'status': 'completed', 'conclusion': 'success'}
                for number, name in enumerate(subject.STAGE_STEPS, 6)
            ]}]}
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.zip = self.root / 'artifact.zip'
        self.bundle = self.root / 'bundle'
        self.files = {name: name.encode() for name in subject.BUNDLE_LIMITS}
        self.artifact = {'name': subject.ARTIFACT_NAME, 'id': 123, 'expired': False,
                         'workflow_run': {'id': RUN_ID, 'head_sha': SHA, 'head_branch': 'main'}}
        self.inventory = {'total_count': 2, 'artifacts': [self.artifact, {'name': 'stage-report'}]}

    def validate(self, *, fresh=False):
        return subject.validate(self.run, self.jobs, run_id=RUN_ID, sha=SHA, require_success=fresh)

    def make_archive(self, files=None, *, symlink=False):
        with zipfile.ZipFile(self.zip, 'w') as archive:
            for name, raw in (self.files if files is None else files).items():
                info = zipfile.ZipInfo(name)
                info.external_attr = ((stat.S_IFLNK if symlink and name == 'new-source.txt' else stat.S_IFREG) | 0o644) << 16
                archive.writestr(info, raw, compress_type=zipfile.ZIP_DEFLATED)
        raw = self.zip.read_bytes()
        self.artifact.update(size_in_bytes=len(raw), digest='sha256:' + hashlib.sha256(raw).hexdigest())

    def test_only_recovery_permits_a_later_failure(self):
        self.assertTrue(self.validate(fresh=True)['staging_verified'])
        for conclusion in ('failure', 'timed_out', 'cancelled'):
            with self.subTest(conclusion=conclusion):
                self.run['conclusion'] = conclusion
                self.assertEqual(self.validate()['publication_conclusion'], conclusion)
                with self.assertRaises(ValueError):
                    self.validate(fresh=True)

    def test_neither_mode_accepts_foreign_or_rerun_provenance(self):
        mutations = ((self.run, 'run_attempt', 2), (self.run, 'run_attempt', True),
                     (self.run, 'head_sha', OTHER_SHA), (self.run, 'head_branch', 'other'),
                     (self.run, 'event', 'pull_request'), (self.run, 'id', float(RUN_ID)),
                     (self.run, 'status', 'in_progress'), (self.run, 'path', subject.STAGE_WORKFLOW + '@other'),
                     (self.jobs, 'total_count', 2), (self.jobs, 'jobs', []),
                     (self.jobs['jobs'][0], 'head_sha', OTHER_SHA), (self.jobs['jobs'][0], 'run_attempt', 2))
        for target, field, value in mutations:
            with self.subTest(field=field, value=value), patch.dict(target, {field: value}):
                for fresh in (False, True):
                    with self.assertRaises(ValueError):
                        self.validate(fresh=fresh)

    def test_exact_successful_stage_then_upload_required_in_both_modes(self):
        job = self.jobs['jobs'][0]
        steps = job['steps']
        for invalid in (steps[:1], steps[1:], steps + steps[:1], [None, steps[1]],
                        [{**steps[0], 'number': 8}, steps[1]],
                        [{**steps[0], 'conclusion': 'failure'}, steps[1]],
                        [steps[0], {**steps[1], 'conclusion': 'skipped'}],
                        [steps[0], {**steps[1], 'status': 'in_progress'}]):
            with self.subTest(steps=invalid), patch.dict(job, steps=invalid):
                for fresh in (False, True):
                    with self.assertRaises(ValueError):
                        self.validate(fresh=fresh)

    def test_unique_unexpired_bounded_artifact_from_exact_run(self):
        self.make_archive()
        original = copy.deepcopy(self.artifact)
        self.assertEqual(subject.validate_artifact(self.inventory, run_id=RUN_ID, sha=SHA), original)
        for overrides in ({'expired': True}, {'expired': 0}, {'id': True}, {'id': 0},
                          {'name': 'wrong'}, {'digest': None}, {'digest': 'sha256:abc'},
                          {'size_in_bytes': subject.MAX_ARCHIVE + 1}, {'size_in_bytes': 0},
                          {'workflow_run': {**original['workflow_run'], 'id': RUN_ID + 1}},
                          {'workflow_run': {**original['workflow_run'], 'head_sha': OTHER_SHA}}):
            with self.subTest(overrides=overrides), patch.dict(self.artifact, overrides):
                with self.assertRaises(ValueError):
                    subject.validate_artifact(self.inventory, run_id=RUN_ID, sha=SHA)
        for invalid in ({**self.inventory, 'total_count': 3},
                        {**self.inventory, 'artifacts': [self.artifact, {**self.artifact, 'id': 124}]}):
            with self.assertRaises(ValueError):
                subject.validate_artifact(invalid, run_id=RUN_ID, sha=SHA)

    def test_download_is_verified_before_extraction(self):
        self.make_archive()
        with patch.dict(self.artifact, size_in_bytes=self.artifact['size_in_bytes'] + 1):
            with self.assertRaisesRegex(ValueError, 'size differs'):
                subject.extract_artifact(self.zip, self.bundle, self.artifact)
        raw = self.zip.read_bytes()
        self.zip.write_bytes(b'X' + raw[1:])
        with self.assertRaisesRegex(ValueError, 'digest differs'):
            subject.extract_artifact(self.zip, self.bundle, self.artifact)
        self.assertFalse(self.bundle.exists())
        self.zip.write_bytes(raw)
        subject.extract_artifact(self.zip, self.bundle, self.artifact)
        self.assertEqual({entry.name: entry.read_bytes() for entry in self.bundle.iterdir()}, self.files)
        with self.assertRaises(FileExistsError):
            subject.extract_artifact(self.zip, self.bundle, self.artifact)

    def test_digest_alone_never_admits_raw_or_unsafe_archive(self):
        for name in ('raw-binding.json', '../outside', 'wrapped/new-source.txt'):
            with self.subTest(name=name):
                self.make_archive({**self.files, name: b'foreign'})
                with self.assertRaisesRegex(ValueError, 'flat index-only bundle'):
                    subject.extract_artifact(self.zip, self.bundle, self.artifact)
        self.make_archive(symlink=True)
        with self.assertRaisesRegex(ValueError, 'invalid bundle entry'):
            subject.extract_artifact(self.zip, self.bundle, self.artifact)
        self.make_archive()
        with patch.dict(subject.BUNDLE_LIMITS, {'new-source.txt': 1}):
            with self.assertRaisesRegex(ValueError, 'invalid bundle entry'):
                subject.extract_artifact(self.zip, self.bundle, self.artifact)
        self.assertFalse(self.bundle.exists())
        self.assertFalse((self.root / 'outside').exists())

    def test_cli_supports_existing_proof_and_exact_artifact_id_then_unpack(self):
        self.make_archive()
        for name, value in (('run', self.run), ('jobs', self.jobs), ('artifacts', self.inventory)):
            (self.root / name).write_text(json.dumps(value), encoding='utf-8')
        base = ['--run', str(self.root / 'run'), '--jobs', str(self.root / 'jobs'),
                '--run-id', str(RUN_ID), '--sha', SHA]
        with redirect_stdout(io.StringIO()) as out:
            subject.main(base)
        self.assertTrue(json.loads(out.getvalue())['staging_verified'])
        evidence = base + ['--artifacts', str(self.root / 'artifacts'), '--require-success']
        with redirect_stdout(io.StringIO()) as out:
            subject.main(evidence)
        self.assertEqual(out.getvalue().strip(), str(self.artifact['id']))
        with redirect_stdout(io.StringIO()) as out:
            subject.main(evidence + ['--archive', str(self.zip), '--bundle', str(self.bundle)])
        self.assertEqual(json.loads(out.getvalue())['artifact_digest'], self.artifact['digest'])
        with patch.object(subject, 'MAX_API_JSON', 1), redirect_stderr(io.StringIO()) as err:
            with self.assertRaises(SystemExit):
                subject.main(base)
        self.assertIn('response exceeds the size limit', err.getvalue())


class StageWorkflowTests(unittest.TestCase):
    def workflows(self):
        import yaml

        for kind, job in (('activate', 'activate'), ('finalize', 'reconcile')):
            path = f'.github/workflows/ccrd-{kind}-staged.yml'
            flow = yaml.load((ROOT / path).read_text(encoding='utf-8'), Loader=yaml.BaseLoader)
            yield kind, path, flow, flow['jobs'][job]

    def shell(self, commands, env, *, syntax_only=False):
        args = ['-n', '-s'] if syntax_only else ['-c', commands]
        return subprocess.run(['/bin/bash', '--noprofile', '--norc', *args], input=commands if syntax_only else None,
                              text=True, capture_output=True, env={'PATH': '/usr/bin:/bin', **env}, timeout=5)

    def test_secret_order_and_provenance_contract(self):
        for kind, path, flow, job in self.workflows():
            with self.subTest(path=path):
                inputs = flow['on']['workflow_dispatch']['inputs']
                self.assertEqual(inputs['execution_sha']['required'], 'true')
                self.assertNotIn('default', inputs['execution_sha'])
                self.assertEqual('stage_sha' in inputs, kind == 'finalize')
                self.assertEqual(flow['permissions'], {'contents': 'read', 'actions': 'read'})
                self.assertIn("github.ref == 'refs/heads/main'", job['if'])
                gate, checkout, head = job['steps'][:3]
                provenance, writer = job['steps'][-2:]
                self.assertEqual(checkout['with'], {'ref': '${{ inputs.execution_sha }}', 'persist-credentials': 'false'})
                for step in (gate, head, provenance, writer):
                    self.assertEqual(step['env']['APPROVED_EXECUTION_SHA'], '${{ inputs.execution_sha }}')
                self.assertIn('git rev-parse --verify HEAD', head['run'])
                self.assertTrue(all('${{ secrets.' not in str(step) for step in job['steps'][:-1]))
                self.assertEqual(writer['if'], f"steps.{provenance['id']}.outcome == 'success'")
                self.assertIn('${{ secrets.HF_TOKEN }}', str(writer['env']))
                for command in ('/attempts/1/jobs', '/artifacts?per_page=100', 'actions/artifacts/$artifact_id/zip',
                                'scripts/ccrd_stage_provenance.py', '--archive', '--bundle'):
                    self.assertIn(command, provenance['run'])
                self.assertEqual('--require-success' in provenance['run'], kind == 'activate')
                expected_sha = 'APPROVED_EXECUTION_SHA' if kind == 'activate' else 'STAGE_SHA'
                self.assertIn(f'--sha "${expected_sha}"', provenance['run'])
                writer_script = 'ccrd_release_driver' if kind == 'activate' else 'ccrd_auto_finalize'
                self.assertIn(f'scripts/{writer_script}.py', writer['run'])
                for step in job['steps']:
                    if 'run' in step:
                        self.assertEqual(self.shell(step['run'], {}, syntax_only=True).returncode, 0, step['name'])

    def test_execution_checks_reject_disagreement_and_wrong_context(self):
        for kind, path, _, job in self.workflows():
            gate, _, head = job['steps'][:3]
            writer = job['steps'][-1]
            env = {'APPROVED_EXECUTION_SHA': SHA, 'GITHUB_SHA': SHA, 'GITHUB_WORKFLOW_SHA': SHA,
                   'GITHUB_WORKFLOW_REF': f'anftm/pipeline/{path}@refs/heads/main',
                   'GITHUB_REF': 'refs/heads/main', 'GITHUB_REPOSITORY': 'anftm/pipeline',
                   'GITHUB_EVENT_NAME': 'workflow_dispatch', 'GITHUB_RUN_ATTEMPT': '1',
                   'WRITERS': 'true', 'STAGE_RUN': str(RUN_ID), 'STAGE_SHA': OTHER_SHA,
                   'TRANSACTION': 'c' * 32, 'MODE': 'observe-space', 'RUNNER_TEMP': '/tmp', 'FIXTURE_HEAD': SHA}
            git_stub = 'git() { printf "%s\\n" "$FIXTURE_HEAD"; }\n'
            writer_stub = git_stub + 'python() { printf "%s\\n" writer-called; }\n'
            self.assertEqual(self.shell(gate['run'], env).returncode, 0)
            self.assertNotEqual(self.shell(gate['run'], {**env, 'WRITERS': 'false'}).returncode, 0)
            self.assertNotEqual(self.shell(gate['run'], {**env, 'STAGE_RUN': '42?foreign'}).returncode, 0)
            self.assertEqual(self.shell(git_stub + head['run'], env).returncode, 0)
            self.assertEqual(self.shell(writer_stub + writer['run'], env).stdout, 'writer-called\n')
            cases = {'APPROVED_EXECUTION_SHA': '', 'GITHUB_SHA': OTHER_SHA, 'GITHUB_WORKFLOW_SHA': OTHER_SHA,
                     'GITHUB_REF': 'refs/tags/main', 'GITHUB_REPOSITORY': 'foreign/pipeline',
                     'GITHUB_WORKFLOW_REF': 'wrong-workflow@refs/heads/main', 'GITHUB_EVENT_NAME': 'push'}
            if kind == 'activate':
                cases['GITHUB_RUN_ATTEMPT'] = '2'
            for key, value in cases.items():
                with self.subTest(path=path, key=key):
                    mismatch = {**env, key: value}
                    self.assertNotEqual(self.shell(gate['run'], mismatch).returncode, 0)
                    result = self.shell(writer_stub + writer['run'], mismatch)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertEqual(result.stdout, '')
            mismatch = {**env, 'FIXTURE_HEAD': OTHER_SHA}
            self.assertNotEqual(self.shell(git_stub + head['run'], mismatch).returncode, 0)
            result = self.shell(writer_stub + writer['run'], mismatch)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, '')
