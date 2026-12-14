"""Pin the producer boundary and its contract with manual CCRD recovery."""
import subprocess
import unittest
from pathlib import Path

import yaml

from scripts.ccrd_stage_provenance import ARTIFACT_NAME, STAGE_STEPS, STAGE_WORKFLOW


ROOT = Path(__file__).resolve().parents[1]


class StageProducerWorkflowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.flow = yaml.load((ROOT / STAGE_WORKFLOW).read_text(encoding='utf-8'), Loader=yaml.BaseLoader)
        cls.job = cls.flow['jobs']['stage']
        cls.steps = cls.job['steps']

    def test_trusted_first_attempt_gate_covers_the_entire_job(self):
        self.assertEqual(list(self.flow['jobs']), ['stage'])
        self.assertEqual(
            self.job.get('if'),
            "github.repository == 'anftm/pipeline' && github.ref == 'refs/heads/main' && github.run_attempt == '1'",
        )
        self.assertEqual(self.flow['on'], {'schedule': [{'cron': '41 */6 * * *'}], 'workflow_dispatch': ''})
        self.assertEqual(self.flow['concurrency'], {
            'group': 'publish-ccrd-index', 'cancel-in-progress': 'false', 'queue': 'max',
        })

    def test_exact_context_gate_runs_before_checkout(self):
        gate, checkout = self.steps[:2]
        self.assertEqual(set(gate), {'id', 'name', 'shell', 'run'})
        self.assertEqual(gate['id'], 'producer_context')
        self.assertEqual(gate['shell'], 'bash')
        self.assertNotIn('${{', gate['run'])
        self.assertTrue(checkout['uses'].startswith('actions/checkout@'))
        self.assertNotIn('if', checkout)

        workflow_ref = f'anftm/pipeline/{STAGE_WORKFLOW}'
        context = {
            'PATH': '/usr/bin:/bin',
            'GITHUB_REPOSITORY': 'anftm/pipeline',
            'GITHUB_REF': 'refs/heads/main',
            'GITHUB_RUN_ATTEMPT': '1',
            'GITHUB_WORKFLOW_REF': f'{workflow_ref}@refs/heads/main',
            'GITHUB_EVENT_NAME': 'workflow_dispatch',
        }

        def run_gate(**overrides):
            return subprocess.run(
                ['/bin/bash', '--noprofile', '--norc', '-s'], input=gate['run'],
                env={**context, **overrides}, text=True, capture_output=True, timeout=5,
            )

        for event in ('schedule', 'workflow_dispatch'):
            with self.subTest(event=event):
                result = run_gate(GITHUB_EVENT_NAME=event)
                self.assertEqual(result.returncode, 0, result.stderr)

        mismatches = {
            'GITHUB_REPOSITORY': ('foreign/pipeline', 'Anftm/Pipeline'),
            'GITHUB_REF': ('refs/heads/Main', 'refs/heads/MAIN', 'refs/heads/topic', 'refs/tags/main'),
            'GITHUB_RUN_ATTEMPT': ('2', '01'),
            'GITHUB_WORKFLOW_REF': (f'{workflow_ref}@refs/heads/Main',
                                    'anftm/pipeline/.github/workflows/other.yml@refs/heads/main'),
            'GITHUB_EVENT_NAME': ('push', 'Schedule'),
        }
        for field, values in mismatches.items():
            for value in values:
                with self.subTest(field=field, value=value):
                    self.assertNotEqual(run_gate(**{field: value}).returncode, 0)

    def test_staging_and_exact_recovery_upload_do_not_require_automation(self):
        pair = [step for step in self.steps if step.get('name') in STAGE_STEPS]
        self.assertEqual(tuple(step['name'] for step in pair), STAGE_STEPS)
        stage, upload = pair
        self.assertEqual(stage['id'], 'stage')
        self.assertNotIn('if', stage)
        self.assertIn('scripts/ccrd_auto_stage.py --stage --work "$RUNNER_TEMP/ccrd-stage"', stage['run'])
        self.assertIn('--report "$RUNNER_TEMP/ccrd-stage-report.json"', stage['run'])
        self.assertEqual(upload['if'], "steps.stage.outputs.status == 'staged'")
        self.assertEqual(upload['uses'], 'actions/upload-artifact@v7')
        self.assertEqual(upload['with'], {
            'name': ARTIFACT_NAME,
            'path': '${{ runner.temp }}/ccrd-stage/bundle/',
            'retention-days': '30',
            'if-no-files-found': 'error',
        })
        publish = next(step for step in self.steps if 'scripts/ccrd_release_driver.py' in step.get('run', ''))
        self.assertLess(self.steps.index(upload), self.steps.index(publish))
        self.assertEqual(publish['if'], "steps.stage.outputs.status == 'staged' && vars.CCRD_AUTOMATION_ENABLED == 'true'")
        self.assertIn('--bundle "$RUNNER_TEMP/ccrd-stage/bundle"', publish['run'])

    def test_report_remains_separate_from_the_exact_candidate(self):
        checker = next(step for step in self.steps if 'scripts/check_ccrd_four_source.py' in step.get('run', ''))
        self.assertIn('--output "$RUNNER_TEMP/ccrd-four-source-check.json"', checker['run'])
        report = self.steps[-1]
        self.assertEqual(report['name'], 'Preserve stage report')
        # Preserve diagnostics after an admitted job fails, but never invoke an
        # artifact action when the exact producer context was rejected.
        self.assertEqual(report['if'], "always() && steps.producer_context.outcome == 'success'")
        self.assertEqual(report['uses'], 'actions/upload-artifact@v7')
        self.assertEqual(report['with'], {
            'name': 'ccrd-four-source-stage-report',
            'path': '${{ runner.temp }}/ccrd-stage-report.json\n${{ runner.temp }}/ccrd-four-source-check.json\n',
            'retention-days': '30',
            'if-no-files-found': 'error',
        })

    def test_producer_shell_blocks_parse_without_executing_them(self):
        for step in self.steps:
            if 'run' in step:
                with self.subTest(step=step['name']):
                    result = subprocess.run(
                        ['/bin/bash', '--noprofile', '--norc', '-n', '-s'],
                        input=step['run'], text=True, capture_output=True, timeout=5,
                        env={'PATH': '/usr/bin:/bin'},
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)
