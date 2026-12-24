"""A dispatched workflow is only a correlated run, not a site receipt."""
import unittest
from unittest.mock import Mock, patch

from scripts import search_pages_deploy as pages

OP = "a" * 32
SHA = "b" * 40
GEN = "c" * 64
TIME = "2026-01-01T00:00:00Z"


def idle_session():
    session = Mock()
    branch = Mock()
    branch.json.return_value = {"commit": {"sha": SHA}}
    idle = Mock()
    idle.json.return_value = {"total_count": 0, "workflow_runs": []}
    idle.links = {}
    session.get.side_effect = lambda url, **_kwargs: branch if url.endswith("/branches/main") else idle
    return session


def run(**changes):
    return {"id": 100, "run_attempt": 1, "display_title": pages.run_name(OP), "created_at": TIME,
            "event": "workflow_dispatch", "head_branch": "main", "head_sha": SHA,
            "path": ".github/workflows/static.yml@refs/heads/main", "status": "in_progress",
            "conclusion": None, **changes}


class PagesDeployTests(unittest.TestCase):
    def test_exactly_one_matching_run_and_no_false_receipt(self):
        value = run()
        self.assertEqual(pages.matching_run([value], operation=OP, not_before=TIME, expected_sha=SHA), value)
        self.assertIsNone(pages.matching_run([], operation=OP, not_before=TIME, expected_sha=SHA))
        with self.assertRaisesRegex(ValueError, "duplicate"):
            pages.matching_run([value, value], operation=OP, not_before=TIME, expected_sha=SHA)

    def test_mismatch_drift_and_unknown_status_are_rejected(self):
        variants = ({"head_sha": "d" * 40}, {"event": "push"}, {"head_branch": "feature"},
                    {"path": None}, {"status": "surprise"}, {"id": True},
                    {"run_attempt": 2}, {"run_attempt": None}, {"run_attempt": True},
                    {"status": "completed", "conclusion": None}, {"created_at": "2025-01-01T00:00:00Z"})
        for patch in variants:
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                pages.matching_run([run(**patch)], operation=OP, not_before=TIME, expected_sha=SHA)

    def test_dispatch_is_one_attempt_even_for_unknown_outcome(self):
        session = idle_session()
        session.post.return_value.status_code = 204
        pages.dispatch(session, generation=GEN, operation=OP, expected_sha=SHA)
        self.assertEqual(session.post.call_count, 1)
        self.assertEqual(session.post.call_args.kwargs["json"]["inputs"],
                         {"search_generation": GEN, "search_transition": OP})
        self.assertEqual([request.kwargs["params"]["status"] for request in session.get.call_args_list[1:]],
                         ["in_progress", "queued", "waiting", "pending", "requested"])
        session.reset_mock()
        session.post.side_effect = TimeoutError("lost")
        with self.assertRaises(TimeoutError):
            pages.dispatch(session, generation=GEN, operation=OP, expected_sha=SHA)
        self.assertEqual(session.post.call_count, 1)
        session.post.side_effect = None
        session.post.return_value.status_code = 500
        with self.assertRaisesRegex(RuntimeError, "inspect before any retry"):
            pages.dispatch(session, generation=GEN, operation=OP, expected_sha=SHA)

    def test_bounded_run_lookup_rejects_pagination(self):
        response = Mock()
        response.links = {}
        response.json.return_value = {"total_count": 1, "workflow_runs": [run()]}
        session = Mock()
        session.get.return_value = response
        self.assertEqual(pages.inspect_runs(session, operation=OP, not_before=TIME, expected_sha=SHA)["id"], 100)
        response.links = {"next": {"url": "other"}}
        with self.assertRaisesRegex(ValueError, "paginated"):
            pages.inspect_runs(session, operation=OP, not_before=TIME, expected_sha=SHA)
        response.json.return_value = {"total_count": 0, "workflow_runs": []}
        with self.assertRaisesRegex(ValueError, "paginated"):
            pages.assert_idle(session)
        response.links = {}
        response.json.return_value = {"total_count": 0, "workflow_runs": None}
        with self.assertRaisesRegex(TypeError, "invalid Pages"):
            pages.inspect_runs(session, operation=OP, not_before=TIME, expected_sha=SHA)

    def test_idle_and_run_lookup_require_an_exact_integer_count(self):
        session = Mock()
        response = session.get.return_value
        response.links = {}
        empty = {"workflow_runs": []}
        invalid = [empty, *({**empty, "total_count": count} for count in (None, False, 0.0, "0", -1, 1)),
                   {"workflow_runs": [run()], "total_count": 0}]
        with patch.object(pages, 'RUN_LIST_RETRY_SECONDS', 0):
            for body in invalid:
                response.json.return_value = body
                with self.subTest(body=body):
                    with self.assertRaisesRegex(ValueError, "incomplete"):
                        pages.assert_idle(session)
                    with self.assertRaisesRegex(ValueError, "incomplete"):
                        pages.inspect_runs(session, operation=OP, not_before=TIME, expected_sha=SHA)

    def test_different_main_or_any_active_deploy_stops_before_dispatch(self):
        session = idle_session()
        session.get.side_effect = None
        session.get.return_value.json.return_value = {"commit": {"sha": "d" * 40}}
        with self.assertRaisesRegex(ValueError, "main changed"):
            pages.dispatch(session, generation=GEN, operation=OP, expected_sha=SHA)
        session.post.assert_not_called()
        session = idle_session()
        branch, active = Mock(), Mock()
        branch.json.return_value = {"commit": {"sha": SHA}}
        active.json.return_value = {"total_count": 1, "workflow_runs": [run()]}
        active.links = {}
        session.get.side_effect = [branch, active]
        with self.assertRaisesRegex(ValueError, "active, queued"):
            pages.dispatch(session, generation=GEN, operation=OP, expected_sha=SHA)
        session.post.assert_not_called()

    def test_failed_before_deploy_requires_complete_exact_skipped_job(self):
        source = {'name': 'source-checks', 'status': 'completed', 'conclusion': 'failure'}
        deploy = {'name': 'deploy', 'status': 'completed', 'conclusion': 'skipped',
                  'started_at': '2026-01-01T00:00:00Z', 'steps': []}
        response, metadata, session = Mock(), Mock(), Mock()
        response.links = {}
        response.json.return_value = {'total_count': 2, 'jobs': [source, deploy]}
        metadata.json.return_value = {'type': 'file', 'sha': next(iter(pages.RECOVERY_WORKFLOW_BLOBS))}
        session.get.side_effect = lambda url, **_kw: metadata if '/contents/' in url else response
        pages.failed_before_deploy(session, run(status='completed', conclusion='failure'), expected_sha=SHA)
        self.assertIn('/actions/runs/100/attempts/1/jobs', session.get.call_args.args[0])
        invalid = [
            {'total_count': 3, 'jobs': [source, deploy]},
            {'total_count': 1, 'jobs': [source]},
            {'total_count': 2, 'jobs': [source, {**deploy, 'name': 'something-else'}]},
            {'total_count': 2, 'jobs': [source, {**deploy, 'conclusion': 'failure'}]},
            {'total_count': 2, 'jobs': [source, {**deploy, 'steps': [{'conclusion': 'success'}]}]},
            {'total_count': 2, 'jobs': [source, {**deploy, 'steps': None}]},
            {'total_count': 2, 'jobs': [{**source, 'conclusion': 'success'}, deploy]},
        ]
        for value in invalid:
            with self.subTest(value=value), self.assertRaises(ValueError):
                response.json.return_value = value
                pages.failed_before_deploy(session, run(), expected_sha=SHA)
        response.json.return_value = {'total_count': 2, 'jobs': [source, deploy]}
        response.links = {'next': {'url': 'more'}}
        with self.assertRaisesRegex(ValueError, 'incomplete'):
            pages.failed_before_deploy(session, run(), expected_sha=SHA)
        with self.assertRaisesRegex(ValueError, 'identity'):
            pages.failed_before_deploy(session, run(run_attempt=2), expected_sha=SHA)
        metadata.json.return_value = {'type': 'file', 'sha': 'f' * 40}
        with self.assertRaisesRegex(ValueError, 'not reviewed'):
            pages.failed_before_deploy(session, run(), expected_sha=SHA)

    def test_prepare_topology_only_recovers_a_reviewed_skipped_deployment(self):
        source = {'name':'prepare','status':'completed','conclusion':'failure'}
        deploy = {'name':'deploy','status':'completed','conclusion':'skipped','steps':[]}
        response, metadata, session = Mock(), Mock(), Mock()
        response.links={}
        response.json.return_value={'total_count':2,'jobs':[source,deploy]}
        reviewed='4'*40
        metadata.json.return_value={'type':'file','sha':reviewed}
        session.get.side_effect=lambda url, **_kw: metadata if '/contents/' in url else response
        with patch.object(pages,'PREPARE_RECOVERY_WORKFLOW_BLOBS',{reviewed}):
            pages.failed_before_deploy(session,run(status='completed',conclusion='failure'),expected_sha=SHA)
            deploy['conclusion']='failure'
            with self.assertRaisesRegex(ValueError,'may have started'):
                pages.failed_before_deploy(session,run(),expected_sha=SHA)
        with self.assertRaisesRegex(ValueError,'not reviewed'):
            pages.failed_before_deploy(session,run(),expected_sha=SHA)

    def test_failed_without_deployment_accepts_only_skipped_deploy_action(self):
        source = {'name': 'prepare', 'status': 'completed', 'conclusion': 'success'}
        steps = [
            {'name': 'Set up job', 'status': 'completed', 'conclusion': 'success'},
            {'name': 'Check final promotion', 'status': 'completed', 'conclusion': 'failure'},
            {'name': 'Deploy to GitHub Pages', 'status': 'completed', 'conclusion': 'skipped'},
            {'name': 'Read back the public Pages release', 'status': 'completed', 'conclusion': 'skipped'},
            {'name': 'Complete job', 'status': 'completed', 'conclusion': 'success'}]
        deploy = {'name': 'deploy', 'status': 'completed', 'conclusion': 'failure', 'steps': steps}
        response, metadata, session = Mock(), Mock(), Mock()
        response.links = {}
        response.json.return_value = {'total_count': 2, 'jobs': [source, deploy]}
        metadata.json.return_value = {'type': 'file', 'sha': next(iter(pages.PREPARE_RECOVERY_WORKFLOW_BLOBS))}
        session.get.side_effect = lambda url, **_kw: metadata if '/contents/' in url else response
        pages.failed_without_deployment(session, run(status='completed', conclusion='failure'), expected_sha=SHA)
        variants = [
            [*steps[:2], {**steps[2], 'conclusion': 'success'}, *steps[3:]],
            [*steps[:2], {**steps[2], 'conclusion': 'failure'}, *steps[3:]],
            [*steps[:2], {**steps[3], 'conclusion': 'success'}, steps[2], steps[4]],
            [*steps[:1], {'name': 'Check final promotion', 'status': 'completed', 'conclusion': 'success'},
             steps[2], steps[3], steps[4]],
            [steps[0], steps[2], steps[3], steps[4]],
            [{**steps[0], 'status': 'in_progress'}, steps[1], steps[2], steps[3], steps[4]]]
        for variant in variants:
            with self.subTest(variant=variant), self.assertRaises(ValueError):
                response.json.return_value = {'total_count': 2, 'jobs': [source, {**deploy, 'steps': variant}]}
                pages.failed_without_deployment(session, run(), expected_sha=SHA)
        response.json.return_value = {'total_count': 2, 'jobs': [{**source, 'conclusion': 'failure'}, deploy]}
        with self.assertRaisesRegex(ValueError, 'did not fail before deployment'):
            pages.failed_without_deployment(session, run(), expected_sha=SHA)

    def test_reviewed_data_neutral_push_and_reader_activity_do_not_block_finalize_observation(self):
        blob = next(iter(pages.DATA_NEUTRAL_WORKFLOW_BLOBS))
        neutral = run(event='push', display_title='Deploy static content to Pages',
                      path='.github/workflows/static.yml')
        metadata, idle, empty = Mock(), Mock(), Mock()
        metadata.links = {}
        metadata.json.return_value = {'type': 'file', 'sha': blob}
        idle.links = {}
        idle.json.return_value = {'total_count': 1, 'workflow_runs': [neutral]}
        empty.links = {}
        empty.json.return_value = {'total_count': 0, 'workflow_runs': []}

        def get(url, **kwargs):
            if '/contents/' in url:
                return metadata
            return idle if kwargs.get('params', {}).get('status') == 'in_progress' else empty

        session = Mock(); session.get.side_effect = get
        with patch.object(pages, 'RUN_LIST_RETRY_SECONDS', 0):
            pages.assert_idle(session, allow_data_neutral=True)
            with self.assertRaisesRegex(ValueError, 'active, queued'):
                pages.assert_idle(session)
            reader = run(event='workflow_dispatch', display_title='reader-refresh/' + 'f' * 32,
                         path='.github/workflows/static.yml')
            idle.json.return_value = {'total_count': 1, 'workflow_runs': [reader]}
            pages.assert_idle(session, allow_data_neutral=True)
            for bad in ({'event': 'workflow_dispatch', 'display_title': 'search-transition/' + OP},
                        {'event': 'workflow_dispatch', 'display_title': 'Deploy static content to Pages'},
                        {'event': 'push', 'head_branch': 'feature'}):
                idle.json.return_value = {'total_count': 1, 'workflow_runs': [{**neutral, **bad}]}
                with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, 'active, queued'):
                    pages.assert_idle(session, allow_data_neutral=True)
            metadata.json.return_value = {'type': 'file', 'sha': 'f' * 40}
            idle.json.return_value = {'total_count': 1, 'workflow_runs': [neutral]}
            with self.assertRaisesRegex(ValueError, 'active, queued'):
                pages.assert_idle(session, allow_data_neutral=True)

    def test_inputs_cannot_change_repo_or_inject_operation(self):
        session = Mock()
        for generation, operation in (("bad", OP), (GEN, "a" * 31), (GEN, "A" * 32)):
            with self.subTest(generation=generation, operation=operation), self.assertRaises(ValueError):
                pages.dispatch(session, generation=generation, operation=operation, expected_sha=SHA)
        session.post.assert_not_called()
        with self.assertRaises(ValueError):
            pages.matching_run([], operation=OP, not_before="yesterday", expected_sha=SHA)
        with self.assertRaises(ValueError):
            pages.matching_run([], operation=OP, not_before=TIME, expected_sha="main")


if __name__ == "__main__":
    unittest.main()
