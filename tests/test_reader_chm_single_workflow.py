"""Exercise the actual central workflow guard and command dispatch without network access."""
from pathlib import Path
import json
import os
import subprocess
import tempfile
import unittest

import yaml


ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = '.github/workflows/reader-v3-publish.yml'
SHA = '1' * 40
PREPARE = 'prepare-single-chm'
ACK = 'acknowledge-exact-promotion'


class ExactCentralWorkflow(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.wf = yaml.load((ROOT / WORKFLOW).read_text(), Loader=yaml.BaseLoader)
        job = cls.wf['jobs']['publish']
        cls.steps = {step.get('name'): step for step in job['steps']}
        cls.guard = cls.steps['Check exact CHM and promotion operation boundary']
        cls.prepare = cls.steps['Prepare the exact single CHM addition']
        cls.ack = cls.steps['Observe both deployed Reader projections and acknowledge only the pinned promotion']

    def test_manual_choices_share_serial_writer_without_generic_publication_side_effects(self):
        self.assertEqual(set(self.wf['on']), {'workflow_dispatch'})
        options = self.wf['on']['workflow_dispatch']['inputs']['operation']['options']
        self.assertTrue({PREPARE, ACK} <= set(options))
        self.assertEqual(self.wf['concurrency']['group'], 'reader-sidecar')
        self.assertEqual(self.wf['jobs']['publish']['concurrency']['group'], 'daily-sync')
        for op in (PREPARE, ACK):
            self.assertIn(f"inputs.operation != '{op}'", self.steps['Verify and execute the central v3 operation']['if'])
        self.assertEqual(self.prepare['if'], f"inputs.operation == '{PREPARE}'")
        self.assertEqual(self.ack['if'], f"inputs.operation == '{ACK}'")
        self.assertNotIn('READER_PAGES_DISPATCH_TOKEN', self.ack['env'])

    def test_shell_boundary_enforces_context_and_holds(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            for name in ('gh', 'git'):
                (path/name).write_text('#!/bin/sh\nprintf "%s\\n" "$FAKE_SHA"\n'); (path/name).chmod(0o700)
            env = dict(PATH=f'{path}:/usr/bin:/bin', FAKE_SHA=SHA, GITHUB_SHA=SHA,
                       GITHUB_EVENT_NAME='workflow_dispatch', GITHUB_REF='refs/heads/main', GITHUB_RUN_ATTEMPT='1',
                       GITHUB_WORKFLOW_SHA=SHA, GITHUB_WORKFLOW_REF=f'anftm/pipeline/{WORKFLOW}@refs/heads/main',
                       RECOVERY_PHASE='inspect', READER_PAUSED='true', GC_APPLY='false', OPERATION=PREPARE, APPLY='false')
            def rc(**changes):
                return subprocess.run(['bash','-ec',self.guard['run']],cwd=path,env=env | changes,
                                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode
            self.assertEqual(rc(), 0); self.assertEqual(rc(OPERATION=ACK, APPLY='true'),0)
            for changes in ({'GITHUB_REF':'refs/heads/other'}, {'GITHUB_RUN_ATTEMPT':'2'},
                            {'GITHUB_EVENT_NAME':'schedule'}, {'GITHUB_WORKFLOW_SHA':'bad'}, {'FAKE_SHA':'moved'},
                            {'RECOVERY_PHASE':'pages'}, {'READER_PAUSED':'false'}, {'GC_APPLY':'true'}, {'APPLY':'true'}):
                with self.subTest(changes=changes): self.assertNotEqual(rc(**changes),0)

    def test_commands_use_exact_mode_and_do_not_evaluate_resource_json(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp); python=path/'python'; python.write_text('#!/bin/sh\nprintf "%s\\0" "$@" > argv\n');python.chmod(0o700)
            value=json.dumps({'test':'$(touch bad)\n; echo bad'})
            for step,module,apply in ((self.prepare,'reader_chm_single_publish',False),
                                      (self.ack,'reader_exact_promotion_ack',False),(self.ack,'reader_exact_promotion_ack',True)):
                subprocess.run(['bash','-ec',step['run']],cwd=path,env={'PATH':f'{path}:/usr/bin:/bin',
                               'RESOURCE_JSON':value,'APPLY':str(apply).lower()},check=True)
                args=(path/'argv').read_bytes().decode().split('\0')[:-1]
                self.assertEqual(args[:5],['-B','-m','scripts.'+module,'--resource-json',value])
                self.assertEqual('--apply' in args,apply);self.assertFalse((path/'bad').exists())
                self.assertNotIn('gc', args)

if __name__ == '__main__': unittest.main()
