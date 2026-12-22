"""Contract checks for the automatic Space static CDN asset workflow."""
from pathlib import Path
import unittest

import yaml


ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / '.github/workflows'


class SearchStaticWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.path = WORKFLOWS / 'search-static-assets.yml'
        self.flow = yaml.load(self.path.read_text(), Loader=yaml.BaseLoader)
        self.job = self.flow['jobs']['publish']
        self.steps = {step.get('name'): step for step in self.job['steps'] if step.get('name')}

    def test_workflow_is_scheduled_manual_and_serialized(self):
        self.assertEqual(set(self.flow['on']), {'schedule', 'workflow_dispatch'})
        self.assertEqual(self.flow['on']['schedule'], [{'cron': '17 */6 * * *'}])
        inputs = self.flow['on']['workflow_dispatch']['inputs']
        self.assertEqual(inputs['force_publish']['type'], 'boolean')
        self.assertEqual(inputs['force_publish']['default'], 'false')
        self.assertEqual(self.flow['permissions'], {'contents': 'read'})
        self.assertEqual(self.flow['concurrency'], {
            'group': 'search-static-assets', 'cancel-in-progress': 'false', 'queue': 'max'})
        self.assertEqual(self.job['if'], "github.repository == 'anftm/pipeline'")
        self.assertEqual(self.job['runs-on'], 'ubuntu-24.04')
        self.assertEqual(self.job['timeout-minutes'], '120')
        for step in self.job['steps']:
            self.assertNotIn('continue-on-error', step)

    def test_workflow_tests_then_observes_live_revision_and_generation(self):
        order = [step.get('name') for step in self.job['steps']]
        self.assertLess(order.index('Test static asset publish and GC contracts'),
                        order.index('Inspect live Space and static bucket state'))
        self.assertLess(order.index('Inspect live Space and static bucket state'),
                        order.index('Fetch exact running Space commit and LFS objects'))
        tests = self.steps['Test static asset publish and GC contracts']['run']
        for name in ('tests.test_search_static_assets', 'tests.test_search_static_gc',
                     'tests.test_search_static_workflow'):
            self.assertIn(name, tests)
        install = self.steps['Install static asset sync dependencies']['run']
        for pin in ('boto3==1.43.123', 'huggingface_hub==1.33.0', 'requests==2.32.5', 'PyYAML==6.0.3'):
            self.assertIn(pin, install)
        status = self.steps['Inspect live Space and static bucket state']
        self.assertEqual(status['id'], 'status')
        self.assertEqual(status['env']['HF_S3_ACCESS_KEY_ID'], '${{ secrets.HF_S3_ACCESS_KEY_ID }}')
        self.assertEqual(status['env']['HF_S3_SECRET_ACCESS_KEY'], '${{ secrets.HF_S3_SECRET_ACCESS_KEY }}')
        self.assertIn("FORCE_PUBLISH: ${{ inputs.force_publish == true }}", self.path.read_text())
        self.assertIn('scripts/search_static_assets.py status --github-output "$GITHUB_OUTPUT"', status['run'])
        self.assertIn('--force', status['run'])

    def test_build_clones_exact_commit_and_extracts_only_static_stage(self):
        state = "steps.status.outputs.ready == 'true' && steps.status.outputs.should_publish == 'true'"
        fetch = self.steps['Fetch exact running Space commit and LFS objects']
        self.assertEqual(fetch['if'], state)
        self.assertEqual(fetch['env']['SPACE_REVISION'], '${{ steps.status.outputs.revision }}')
        clone = fetch['run']
        self.assertIn('git clone --single-branch --branch main --no-checkout', clone)
        self.assertIn('https://huggingface.co/spaces/VoiceOfML/Search candidate-space', clone)
        self.assertIn('checkout --detach "$SPACE_REVISION"', clone)
        self.assertIn('test "$(git -C candidate-space rev-parse HEAD)" = "$SPACE_REVISION"', clone)
        self.assertIn('lfs pull', clone)
        self.assertIn('lfs fsck', clone)
        build = self.steps['Build exact production static asset stage']
        self.assertEqual(build['if'], state)
        self.assertEqual(build['timeout-minutes'], '75')
        self.assertEqual(build['env']['SEARCH_DATA_GENERATION'], '${{ steps.status.outputs.generation }}')
        run = build['run']
        self.assertIn('docker build --pull --target static-assets', run)
        self.assertIn('--build-arg "SEARCH_DATA_GENERATION=$SEARCH_DATA_GENERATION"', run)
        self.assertIn('docker cp "$cid:/out/." static-out/', run)
        self.assertIn('reader.html', run)
        live_check = self.steps['Recheck live Space before publishing']
        self.assertEqual(live_check['if'], state)
        self.assertIn('search_static_assets.py live-check', live_check['run'])
        self.assertIn('--revision "$EXPECTED_REVISION" --generation "$EXPECTED_GENERATION"', live_check['run'])
        self.assertIn('--wait-live-seconds 30', live_check['run'])
        self.assertLess(
            [step.get('name') for step in self.job['steps']].index('Fetch exact running Space commit and LFS objects'),
            [step.get('name') for step in self.job['steps']].index('Recheck live Space before publishing'),
        )

    def test_publish_verify_and_bounded_gc_use_exact_revision_and_readback(self):
        state = "steps.status.outputs.ready == 'true' && steps.status.outputs.should_publish == 'true'"
        publish = self.steps['Publish and read back static bucket objects']
        self.assertEqual(publish['if'], state)
        for secret in ('HF_S3_ACCESS_KEY_ID', 'HF_S3_SECRET_ACCESS_KEY'):
            self.assertEqual(publish['env'][secret], f'${{{{ secrets.{secret} }}}}')
        self.assertEqual(publish['env']['SPACE_REVISION'], '${{ steps.status.outputs.revision }}')
        self.assertEqual(publish['env']['SEARCH_GENERATION'], '${{ steps.status.outputs.generation }}')
        self.assertIn('scripts/search_static_assets.py publish', publish['run'])
        self.assertIn('--out static-out', publish['run'])
        self.assertIn('--receipt "$RUNNER_TEMP/search-static-publish.json"', publish['run'])
        verify = self.steps['Verify live Space signed-CDN shell bytes']
        self.assertEqual(verify['if'], "steps.status.outputs.ready == 'true'")
        self.assertEqual(verify['env']['EXPECTED_REVISION'], '${{ steps.status.outputs.revision }}')
        self.assertEqual(verify['env']['EXPECTED_GENERATION'], '${{ steps.status.outputs.generation }}')
        self.assertIn('scripts/search_static_assets.py verify', verify['run'])
        self.assertIn('--receipt "$RUNNER_TEMP/search-static-verify.json"', verify['run'])
        self.assertIn('--wait-live-seconds 60', verify['run'])
        self.assertIn('--wait-cdn-seconds 330', verify['run'])
        gc = self.steps['Apply bounded static bucket GC']
        self.assertEqual(gc['if'], "steps.status.outputs.ready == 'true'")
        self.assertEqual(gc['timeout-minutes'], '20')
        self.assertIn('scripts/search_static_gc.py --mode apply', gc['run'])
        self.assertIn('--expected-revision "$EXPECTED_REVISION"', gc['run'])
        self.assertIn('--receipt "$RUNNER_TEMP/search-static-gc.json"', gc['run'])
        artifact = self.steps['Upload static asset receipts']
        self.assertEqual(artifact['if'], 'always()')
        self.assertEqual(artifact['uses'], 'actions/upload-artifact@v7')
        self.assertEqual(artifact['with']['retention-days'], '14')
        self.assertIn('${{ runner.temp }}/search-static-*.json', artifact['with']['path'])


if __name__ == '__main__':
    unittest.main()
