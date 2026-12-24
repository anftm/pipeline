"""Pages search rollout separates intent, run and actual deployed bytes."""
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import yaml

from scripts import search_pages_transition as subject
from tests.test_search_transition import A, B, C, MemoryStore, default_receipt, receipt

REV, TIME, OP = 'd' * 40, '2026-11-08T00:00:00Z', '3' * 32


class PagesTransitionTests(unittest.TestCase):
    def setUp(self):
        self.s = MemoryStore()
        current = subject.tx.begin(self.s, parent_pointer=self.s.pointer, candidate=B, source_revisions_sha256=C,
                                   pages_receipt=receipt('pages', A), space_receipt=receipt('space', A),
                                   pages_default=default_receipt('pages', A), space_default=default_receipt('space', A),
                                   transition='1' * 32)
        current = subject.tx.start_site(self.s, current, site='space', operation_id='4' * 32,
                                        expected_revision=REV, created_at=TIME,
                                        config_before={'generation': A, 'updated_at': TIME})
        subject.tx.observe_site(self.s, current, site='space', generation=B, receipt=receipt('space', B))
        self.session, self.api, self.hub = Mock(), Mock(), Mock()
        self.session.get.side_effect = self.pages_get
        self.session.post.return_value.status_code = 204
        self.patches = [patch.object(subject, '_space_loaded', return_value={'runtime_revision':REV,'receipt':{'generation':B}}),
                        patch.object(subject, '_verify_candidate_sources'),
                        patch.object(subject.deploy, 'failed_before_deploy'),
                        patch.object(subject.defaults, 'observe_pages', return_value=default_receipt('pages', A)),
                        patch.object(subject.adoption, 'validate_generation', return_value={}),
                        patch.object(subject.receipts, 'observe', side_effect=lambda site, generation, *_a, **_k: receipt(site, generation))]
        for item in self.patches: item.start(); self.addCleanup(item.stop)

    def pages_get(self, url, *, timeout, params=None):
        response = Mock(links={})
        if url == f'{subject.deploy.BASE}/branches/main':
            response.json.return_value = {'commit': {'sha': REV}}
        elif url == f'{subject.deploy.BASE}/actions/workflows/{subject.deploy.WORKFLOW}/runs':
            response.json.return_value = {'total_count': 0, 'workflow_runs': []}
        else:
            raise AssertionError(url)
        return response

    def prepare_pages(self):
        return subject.prepare(self.s, session=self.session, api=self.api, hub=self.hub, get=lambda *_: b'',
                               expected_revision=REV, operation_id=OP, created_at=TIME)

    def test_successful_apply_superseded_by_exact_parent_deploy_is_recoverable(self):
        current = self.prepare_pages()
        subject.tx.claim_write(self.s, current, site='pages', operation='apply', operation_id=OP)
        original={'id':10,'head_sha':REV,'status':'completed','conclusion':'success','run_attempt':1,'created_at':TIME}
        successor={'id':11,'head_sha':'e'*40,'head_branch':'main','event':'push','run_attempt':1,
                   'path':'.github/workflows/static.yml','status':'completed','conclusion':'success',
                   'created_at':'2026-11-08T01:00:00Z'}
        def get_response(url,**kwargs):
            response=Mock();response.links={}
            if '/contents/' in url: response.json.return_value={'sha':next(iter(subject.SUPERSESSION_WORKFLOW_BLOBS))}
            elif '/jobs' in url:
                old='/runs/10/' in url
                response.json.return_value={'total_count':1,'jobs':[{'id':20 if old else 21,'name':'deploy',
                    'status':'completed','conclusion':'success','steps':[{'name':'Deploy to GitHub Pages',
                    'conclusion':'success','started_at':TIME if old else '2026-11-08T01:00:00Z',
                    'completed_at':'2026-11-08T00:10:00Z' if old else '2026-11-08T01:10:00Z'}]}]}
            elif url.endswith('/actions/runs/11'): response.json.return_value=successor
            else: return self.pages_get(url,**kwargs)
            return response
        self.session.get.side_effect=get_response
        kwargs=dict(session=self.session,api=self.api,hub=self.hub,get=lambda *_:b'', operation_id=OP,
                    successor_revision='e'*40,successor_run_id=11)
        with patch.object(subject.deploy,'inspect_runs',return_value=original), patch.object(subject,'_main',return_value='e'*40):
            prior=subject.tx.load(self.s)
            preview=subject.recover_superseded_apply(self.s,inspect_only=True,**kwargs)
            self.assertFalse(preview['journal_advanced']);self.assertEqual(prior,subject.tx.load(self.s))
            def overlapping(url,**options):
                response=get_response(url,**options)
                if '/runs/11/' in url and '/jobs' in url:
                    response.json.return_value['jobs'][0]['steps'][0]['started_at']=TIME
                return response
            self.session.get.side_effect=overlapping
            with self.assertRaisesRegex(ValueError,'order'):
                subject.recover_superseded_apply(self.s,**kwargs)
            self.assertEqual(prior,subject.tx.load(self.s))
            self.session.get.side_effect=get_response
        with patch.object(subject.deploy,'inspect_runs',return_value=original), patch.object(subject,'_main',return_value='e'*40), \
                patch.object(subject.deploy,'dispatch') as send:
            result=subject.recover_superseded_apply(self.s,session=self.session,api=self.api,hub=self.hub,get=lambda *_:b'',
                                                     operation_id=OP,successor_revision='e'*40,successor_run_id=11)
        self.assertEqual(result['original_run'],10)
        recovered=subject.tx.load(self.s)
        self.assertEqual(recovered.record['state'],'rolling-back')
        subject.tx.audit_history(self.s, recovered)
        import json
        evidence=next(v['details']['supersession_recovery'] for v in map(json.loads,self.s.receipts.values())
                      if 'supersession_recovery' in v.get('details',{}))
        self.assertEqual(evidence['successor_run']['event'],'push')
        self.assertEqual(evidence['original_run']['run_attempt'],1)
        self.assertEqual(evidence['successor_deploy']['job_id'],21)
        self.assertEqual(evidence['pages_default_after']['generation'],A)
        send.assert_not_called()

    def test_superseded_recovery_rejects_failed_or_retried_successor(self):
        current=self.prepare_pages()
        subject.tx.claim_write(self.s,current,site='pages',operation='apply',operation_id=OP)
        original={'id':10,'head_sha':REV,'status':'completed','conclusion':'success','run_attempt':1,'created_at':TIME}
        self.session.get.side_effect = None
        for changes in ({'conclusion':'failure'},{'run_attempt':2},{'event':'workflow_dispatch'},{'head_sha':'f'*40}):
            successor={'id':11,'head_sha':'e'*40,'head_branch':'main','event':'push','run_attempt':1,
                       'path':'.github/workflows/static.yml','status':'completed','conclusion':'success',
                       'created_at':'2026-11-08T01:00:00Z',**changes}
            self.session.get.return_value.json.return_value=successor
            with patch.object(subject.deploy,'inspect_runs',return_value=original), patch.object(subject,'_main',return_value='e'*40):
                with self.assertRaisesRegex(ValueError,'successor'):
                    subject.recover_superseded_apply(self.s,session=self.session,api=self.api,hub=self.hub,get=lambda *_:b'',
                                                     operation_id=OP,successor_revision='e'*40,successor_run_id=11)
        self.assertIsNotNone(subject.tx.load(self.s).record['pending'])

    def test_successful_apply_survives_advanced_main_without_a_later_deploy(self):
        current = self.prepare_pages()
        subject.tx.claim_write(self.s, current, site='pages', operation='apply', operation_id=OP)
        original = {'id': 10, 'head_sha': REV, 'head_branch': 'main', 'path': '.github/workflows/static.yml',
                    'display_title': 'search-transition/' + OP, 'event': 'workflow_dispatch',
                    'status': 'completed', 'conclusion': 'success', 'run_attempt': 1, 'created_at': TIME}
        later = {'id': 11, 'head_sha': 'e' * 40, 'head_branch': 'main', 'path': '.github/workflows/static.yml',
                 'display_title': 'Deploy static content to Pages', 'event': 'push',
                 'status': 'completed', 'conclusion': 'failure', 'run_attempt': 1,
                 'created_at': '2026-11-08T01:00:00Z'}

        def get_response(url, *, timeout, params=None):
            if url.endswith('/workflows/static.yml/runs') and (params or {}).get('created'):
                response = Mock(links={})
                response.json.return_value = {'total_count': 2, 'workflow_runs': [original, later]}
                return response
            return self.pages_get(url, timeout=timeout, params=params)

        self.session.get.side_effect = get_response
        with patch.object(subject.deploy, 'inspect_runs', return_value=original), \
                patch.object(subject, '_main', return_value='e' * 40), \
                patch.object(subject, '_deployment_evidence', return_value={}):
            result = subject.recover_unchanged_apply(self.s, session=self.session, api=self.api, hub=self.hub,
                                                     get=lambda *_: b'', operation_id=OP)
            self.assertEqual(result['status'], 'candidate-loaded')
            recovered = subject.tx.load(self.s)
            self.assertEqual(recovered.record['state'], 'verified')
            self.assertIsNone(recovered.record['pending'])
            self.assertEqual(recovered.record['observed']['pages']['generation'], B)
            self.session.post.assert_not_called()

    def test_unchanged_apply_recovery_requires_advanced_main(self):
        current = self.prepare_pages()
        subject.tx.claim_write(self.s, current, site='pages', operation='apply', operation_id=OP)
        original = {'id': 10, 'status': 'completed', 'conclusion': 'success',
                    'path': '.github/workflows/static.yml', 'created_at': TIME}
        with patch.object(subject.deploy, 'inspect_runs', return_value=original), \
                patch.object(subject, '_main', return_value=REV), \
                patch.object(subject, '_deployment_evidence', return_value={}):
            with self.assertRaisesRegex(ValueError, 'not advanced'):
                subject.recover_unchanged_apply(self.s, session=self.session, api=self.api, hub=self.hub,
                                                get=lambda *_: b'', operation_id=OP)
        self.assertIsNotNone(subject.tx.load(self.s).record['pending'])

    def test_prepare_and_dispatch_require_exact_durable_intent(self):
        current = self.prepare_pages()
        self.assertEqual(current.record['pending']['operation_id'], OP)
        parent = self.s.read_pointer()
        result = subject.apply_once(self.s, session=self.session, api=self.api, hub=self.hub,
                                    get=lambda *_: b'', operation_id=OP)
        self.assertTrue(result['dispatch_confirmed']); self.assertFalse(result['loaded_verified'])
        self.session.post.assert_called_once()
        self.assertEqual(self.session.post.call_args.kwargs['json']['inputs'],
                         {'search_generation': B, 'search_transition': OP})
        self.assertEqual(parent, self.s.read_pointer())
        with patch.object(subject.deploy, 'inspect_runs', return_value={'id': 4}):
            with self.assertRaisesRegex(ValueError, 'reconcile instead'):
                subject.apply_once(self.s, session=self.session, api=self.api, hub=self.hub,
                                   get=lambda *_: b'', operation_id=OP)
        self.session.post.assert_called_once()

    def test_preclaim_refusal_leaves_intent_unclaimed(self):
        current = self.prepare_pages()
        cases = [
            ('main', {'commit': {'sha': 'e' * 40}}, 'main changed'),
            ('requested', {'total_count': 1, 'workflow_runs': [{'status': 'requested'}]}, 'active, queued'),
            ('requested', {'total_count': 1, 'workflow_runs': []}, 'incomplete'),
        ]
        for blocker, body, error in cases:
            def refuse(url, *, timeout, params=None):
                response = self.pages_get(url, timeout=timeout, params=params)
                if (blocker == 'main' and url.endswith('/branches/main')) or (params or {}).get('status') == blocker:
                    response.json.return_value = body
                return response

            with patch.object(subject.deploy, 'RUN_LIST_RETRY_SECONDS', 0), self.subTest(blocker=blocker, error=error):
                self.session.get.side_effect = refuse
                with self.assertRaisesRegex(ValueError, error):
                    subject.apply_once(self.s, session=self.session, api=self.api, hub=self.hub,
                                       get=lambda *_: b'', operation_id=OP)
                pending = subject.tx.load(self.s)
                self.assertEqual(pending, current)
                self.assertIsNone(pending.record['pending']['write_claim'])
                self.session.post.assert_not_called()

    def test_active_prepare_after_claim_spends_once_without_dispatch_or_replay(self):
        current = self.prepare_pages()

        def prepare_after_claim(url, *, timeout, params=None):
            response = self.pages_get(url, timeout=timeout, params=params)
            if (params or {}).get('status') == 'requested' and subject.tx.load(self.s).record['pending']['write_claim']:
                response.json.return_value = {'total_count': 1, 'workflow_runs': [{'status': 'requested'}]}
            return response

        self.session.get.side_effect = prepare_after_claim
        with self.assertRaisesRegex(ValueError, 'active, queued'):
            subject.apply_once(self.s, session=self.session, api=self.api, hub=self.hub,
                               get=lambda *_: b'', operation_id=OP)
        claimed = subject.tx.load(self.s)
        self.assertIsNotNone(claimed.record['pending']['write_claim'])
        self.assertEqual(claimed.record['sequence'], current.record['sequence'] + 1)
        self.session.get.side_effect = self.pages_get  # Queue is idle again, but the claim is spent.
        with self.assertRaisesRegex(ValueError, 'already claimed'):
            subject.apply_once(self.s, session=self.session, api=self.api, hub=self.hub,
                               get=lambda *_: b'', operation_id=OP)
        self.assertEqual(claimed, subject.tx.load(self.s))
        self.session.post.assert_not_called()

    def test_changed_source_or_missing_candidate_fails_before_dispatch_claim(self):
        self.prepare_pages()
        with patch.object(subject.deploy, 'inspect_runs', return_value=None), \
                patch.object(subject, '_verify_candidate_sources', side_effect=ValueError('sources changed')), \
                patch.object(subject.deploy, 'dispatch') as send:
            with self.assertRaisesRegex(ValueError, 'sources changed'):
                subject.apply_once(self.s, session=self.session, api=self.api, hub=self.hub,
                                   get=lambda *_: b'', operation_id=OP)
            send.assert_not_called()
        self.assertIsNone(subject.tx.load(self.s).record['pending']['write_claim'])

    def test_unclaimed_pages_intent_can_be_safely_abandoned(self):
        self.prepare_pages()
        with patch.object(subject.deploy, 'inspect_runs', return_value=None), patch.object(subject.deploy, 'dispatch') as send:
            result = subject.abandon_unclaimed_apply(self.s, session=self.session, api=self.api, hub=self.hub,
                                                      get=lambda *_: b'', operation_id=OP)
        self.assertEqual(result['kind'], 'search-pages-unclaimed-abandonment')
        current = subject.tx.load(self.s)
        self.assertEqual(current.record['state'], 'rolling-back')
        self.assertIsNone(current.record['pending'])
        self.assertEqual(current.record['observed']['space']['generation'], B)
        send.assert_not_called()

    def test_unclaimed_abandon_rejects_claim_or_visible_run(self):
        current = self.prepare_pages()
        with patch.object(subject.deploy, 'inspect_runs', return_value={'id': 5}):
            with self.assertRaisesRegex(ValueError, 'run exists'):
                subject.abandon_unclaimed_apply(self.s, session=self.session, api=self.api, hub=self.hub,
                                                get=lambda *_: b'', operation_id=OP)
        subject.tx.claim_write(self.s, current, site='pages', operation='apply', operation_id=OP)
        with self.assertRaisesRegex(ValueError, 'unclaimed'):
            subject.abandon_unclaimed_apply(self.s, session=self.session, api=self.api, hub=self.hub,
                                            get=lambda *_: b'', operation_id=OP)

    def test_unclaimed_rollback_whose_main_advanced_is_recovered_from_live_parent(self):
        store = MemoryStore()
        current = subject.tx.begin(store, parent_pointer=store.pointer, candidate=B,
                                   source_revisions_sha256=C, pages_receipt=receipt('pages', A),
                                   space_receipt=receipt('space', A),
                                   pages_default=default_receipt('pages', A),
                                   space_default=default_receipt('space', A), transition='2' * 32)
        current = subject.tx.start_site(store, current, site='pages', operation_id='4' * 32,
                                        expected_revision=REV, created_at=TIME)
        current = subject.tx.observe_site(store, current, site='pages', generation=B,
                                          receipt=receipt('pages', B))
        subject.tx.start_site(store, current, site='pages', operation_id=OP,
                              expected_revision=REV, created_at=TIME, rollback=True)
        successor = {'id': 77, 'head_sha': 'e' * 40, 'head_branch': 'main', 'event': 'push',
                     'run_attempt': 1, 'path': '.github/workflows/static.yml', 'status': 'completed',
                     'conclusion': 'success', 'created_at': '2026-11-08T01:00:00Z'}
        with patch.object(subject, '_main', return_value='e' * 40), \
                patch.object(subject.deploy, 'assert_idle'), \
                patch.object(subject.deploy, 'inspect_runs', return_value=None), \
                patch.object(subject.deploy, '_complete_runs', return_value=[successor]), \
                patch.object(subject, '_deployment_evidence', return_value={'job_id': 1}), \
                patch.object(subject.deploy, 'dispatch') as send:
            result = subject.recover_unclaimed_rollback(
                store, session=self.session, api=self.api, hub=self.hub, get=lambda *_: b'',
                operation_id=OP)
        self.assertEqual(result['kind'], 'search-pages-unclaimed-rollback-recovery')
        self.assertEqual(result['main_revision'], 'e' * 40)
        recovered = subject.tx.load(store)
        self.assertEqual(recovered.record['state'], 'rolling-back')
        self.assertIsNone(recovered.record['pending'])
        self.assertEqual(recovered.record['observed']['pages']['generation'], A)
        send.assert_not_called()

    def test_lost_dispatch_is_not_replayed_when_run_is_not_yet_visible(self):
        self.prepare_pages()
        with patch.object(subject.deploy, 'inspect_runs', return_value=None), \
                patch.object(subject.deploy, 'dispatch', side_effect=TimeoutError('response lost')) as send:
            with self.assertRaises(TimeoutError):
                subject.apply_once(self.s, session=self.session, api=self.api, hub=self.hub,
                                   get=lambda *_: b'', operation_id=OP)
            with self.assertRaisesRegex(ValueError, 'already claimed'):
                subject.apply_once(self.s, session=self.session, api=self.api, hub=self.hub,
                                   get=lambda *_: b'', operation_id=OP)
            result = subject.reconcile(self.s, session=self.session, api=self.api, hub=self.hub,
                                       get=lambda *_: b'', operation_id=OP)
        send.assert_called_once()
        self.assertEqual(result['status'], 'run-not-visible')
        self.assertFalse(result['journal_advanced'])
        self.assertIsNotNone(subject.tx.load(self.s).record['pending']['write_claim'])

    def test_lost_dispatch_followed_by_exact_live_success_reconciles_without_a_second_send(self):
        self.prepare_pages()
        with patch.object(subject.deploy, 'inspect_runs', return_value=None), \
                patch.object(subject.deploy, 'dispatch', side_effect=TimeoutError('response lost')) as send:
            with self.assertRaises(TimeoutError):
                subject.apply_once(self.s, session=self.session, api=self.api, hub=self.hub,
                                   get=lambda *_: b'', operation_id=OP)
        run = {'id': 7, 'status': 'completed', 'conclusion': 'success'}
        with patch.object(subject.deploy, 'inspect_runs', return_value=run):
            result = subject.reconcile(self.s, session=self.session, api=self.api, hub=self.hub,
                                       get=lambda *_: b'', operation_id=OP)
        send.assert_called_once()
        self.assertEqual(result['status'], 'candidate-loaded')
        self.assertEqual(subject.tx.load(self.s).record['state'], 'verified')

    def test_reconcile_waits_for_actual_success_and_fresh_pages_bytes(self):
        self.prepare_pages()
        with patch.object(subject.deploy, 'inspect_runs', return_value=None):
            self.assertEqual(subject.reconcile(self.s, session=self.session, api=self.api, hub=self.hub,
                                               get=lambda *_: b'', operation_id=OP)['status'], 'run-not-visible')
        run = {'id': 7, 'status': 'completed', 'conclusion': 'success'}
        with patch.object(subject.deploy, 'inspect_runs', return_value=run):
            result = subject.reconcile(self.s, session=self.session, api=self.api, hub=self.hub,
                                       get=lambda *_: b'', operation_id=OP)
        self.assertEqual(result['status'], 'candidate-loaded'); self.assertTrue(result['journal_advanced'])
        self.assertEqual(subject.tx.load(self.s).record['state'], 'verified')
        self.assertEqual(subject.tx.load(self.s).record['observed']['pages']['generation'], B)

    def test_reconcile_accepts_live_candidate_after_unrelated_main_advance(self):
        current = self.prepare_pages()
        subject.tx.claim_write(self.s, current, site='pages', operation='apply', operation_id=OP)

        def advanced_get(url, *, timeout, params=None):
            response = Mock(links={})
            if url.endswith('/branches/main'):
                response.json.return_value = {'commit': {'sha': 'e' * 40}}
            elif url.endswith('/actions/workflows/' + subject.deploy.WORKFLOW + '/runs'):
                response.json.return_value = {'total_count': 0, 'workflow_runs': []}
            else:
                raise AssertionError(url)
            return response

        self.session.get.side_effect = advanced_get
        with patch.object(subject.deploy, 'inspect_runs', return_value={'id': 7, 'status': 'completed', 'conclusion': 'success'}):
            result = subject.reconcile(self.s, session=self.session, api=self.api, hub=self.hub,
                                       get=lambda *_: b'', operation_id=OP)
        self.assertEqual(result['status'], 'candidate-loaded')
        current = subject.tx.load(self.s)
        self.assertIsNone(current.record['pending'])
        self.assertEqual(current.record['observed']['pages']['generation'], B)

    def test_failed_run_changed_main_or_unknown_space_cannot_advance(self):
        self.prepare_pages()
        with patch.object(subject.deploy, 'inspect_runs', return_value={'id': 7, 'status': 'completed', 'conclusion': 'failure'}), \
                self.assertRaisesRegex(ValueError, 'deployment failed'):
            subject.reconcile(self.s, session=self.session, api=self.api, hub=self.hub,
                              get=lambda *_: b'', operation_id=OP)
        self.assertEqual(subject.tx.load(self.s).record['state'], 'applying')

    def test_failed_apply_requires_exact_terminal_run_and_live_parent(self):
        self.prepare_pages()
        run = {'id': 7, 'status': 'completed', 'conclusion': 'failure', 'run_attempt': 1}
        for invalid in (None, {'id': 7, 'status': 'in_progress', 'conclusion': None},
                        {'id': 7, 'status': 'completed', 'conclusion': 'success'},
                        {'id': 7, 'status': 'completed', 'conclusion': 'action_required'}):
            with self.subTest(invalid=invalid), patch.object(subject.deploy, 'inspect_runs', return_value=invalid):
                with self.assertRaisesRegex(ValueError, 'terminal failed'):
                    subject.recover_failed_apply(self.s, session=self.session, hub=self.hub,
                                                 get=lambda *_: b'', operation_id=OP)
        with patch.object(subject.deploy, 'inspect_runs', return_value=run), \
                patch.object(subject.receipts, 'observe', side_effect=ValueError('not parent')):
            with self.assertRaisesRegex(ValueError, 'not parent'):
                subject.recover_failed_apply(self.s, session=self.session, hub=self.hub,
                                             get=lambda *_: b'', operation_id=OP)
        self.assertEqual(subject.tx.load(self.s).record['pending']['operation_id'], OP)
        with patch.object(subject.deploy, 'inspect_runs', return_value=run), \
                patch.object(subject.deploy, 'failed_before_deploy', side_effect=ValueError('deploy may have started')):
            with self.assertRaisesRegex(ValueError, 'deploy may have started'):
                subject.recover_failed_apply(self.s, session=self.session, hub=self.hub,
                                             get=lambda *_: b'', operation_id=OP)
        self.assertEqual(subject.tx.load(self.s).record['pending']['operation_id'], OP)
        with patch.object(subject.deploy, 'inspect_runs', return_value=run):
            result = subject.recover_failed_apply(self.s, session=self.session, hub=self.hub,
                                                   get=lambda *_: b'', operation_id=OP)
        self.assertEqual(result['status'], 'parent-loaded')
        self.assertFalse(result['external_writers_verified'])
        current = subject.tx.load(self.s)
        self.assertIsNone(current.record['pending'])
        self.assertEqual(current.record['state'], 'rolling-back')
        self.assertEqual(current.record['observed']['space']['generation'], B)
        self.assertGreater(subject.tx.audit_history(self.s, current), 1)
        self.session.post.assert_not_called()

    def test_retarget_failed_apply_requires_predeploy_failure_and_advances_main(self):
        current = self.prepare_pages()
        claimed = subject.tx.claim_write(self.s, current, site='pages', operation='apply', operation_id=OP)
        failed = {'id': 7, 'run_attempt': 1, 'status': 'completed', 'conclusion': 'failure'}
        new_main = 'e' * 40
        def inspect(session, *, operation, not_before, expected_sha):
            if operation == OP and expected_sha == REV:
                return failed
            if expected_sha == new_main and operation != OP:
                return None
            raise AssertionError((operation, expected_sha))
        with patch.object(subject.deploy, 'inspect_runs', side_effect=inspect), \
                patch.object(subject.deploy, 'failed_without_deployment') as proof, \
                patch.object(subject, '_main', return_value=new_main):
            result = subject.retarget_failed_apply(self.s, session=self.session, api=self.api, hub=self.hub,
                                                    get=lambda *_: b'', operation_id=OP)
        self.assertEqual(result['previous_revision'], REV)
        self.assertEqual(result['expected_revision'], new_main)
        self.assertEqual(result['run_id'], 7)
        self.assertEqual(result['previous_operation'], OP)
        self.assertRegex(result['operation'], r'^[0-9a-f]{32}$')
        self.assertNotEqual(result['operation'], OP)
        self.assertEqual(proof.call_count, 2)
        retargeted = subject.tx.load(self.s)
        self.assertIsNone(retargeted.record['pending']['write_claim'])
        self.assertEqual(retargeted.record['pending']['expected_revision'], new_main)
        self.assertEqual(retargeted.record['pending']['operation_id'], result['operation'])
        self.assertEqual(retargeted.record['state'], 'applying')
        self.assertGreater(retargeted.record['sequence'], claimed.record['sequence'])
        subject.tx.audit_history(self.s, retargeted)
        self.session.post.assert_not_called()
        new_op = result['operation']
        re_claimed = subject.tx.claim_write(self.s, retargeted, site='pages', operation='apply', operation_id=new_op)
        with patch.object(subject.deploy, 'inspect_runs', return_value={'id': 8, 'status': 'in_progress', 'conclusion': None}):
            with self.assertRaisesRegex(ValueError, 'terminal failed'):
                subject.retarget_failed_apply(self.s, session=self.session, api=self.api, hub=self.hub,
                                              get=lambda *_: b'', operation_id=new_op)
        with patch.object(subject.deploy, 'inspect_runs', return_value=failed), \
                patch.object(subject.deploy, 'failed_without_deployment'), \
                patch.object(subject, '_main', return_value=new_main):
            with self.assertRaisesRegex(ValueError, 'not advanced'):
                subject.retarget_failed_apply(self.s, session=self.session, api=self.api, hub=self.hub,
                                              get=lambda *_: b'', operation_id=new_op)

    def test_failed_apply_changed_run_or_pointer_never_clears_pending(self):
        self.prepare_pages()
        run = {'id': 7, 'status': 'completed', 'conclusion': 'failure', 'run_attempt': 1}
        changed = {**run, 'run_attempt': 2}
        with patch.object(subject.deploy, 'inspect_runs', side_effect=[run, changed]):
            with self.assertRaisesRegex(ValueError, 'run changed'):
                subject.recover_failed_apply(self.s, session=self.session, hub=self.hub,
                                             get=lambda *_: b'', operation_id=OP)
        self.assertIsNotNone(subject.tx.load(self.s).record['pending'])
        from scripts.search_publication_pointer import make_pointer
        self.s.pointer = make_pointer(C, A, '2' * 32)
        with self.assertRaisesRegex(ValueError, 'pointer changed'):
            subject.recover_failed_apply(self.s, session=self.session, hub=self.hub,
                                         get=lambda *_: b'', operation_id=OP)
        self.assertIsNotNone(subject.tx.load(self.s).record['pending'])

    def test_failed_apply_does_not_require_healthy_space_for_parent_acceptance(self):
        self.prepare_pages()
        run = {'id': 7, 'status': 'completed', 'conclusion': 'failure', 'run_attempt': 1}
        with patch.object(subject.deploy, 'inspect_runs', return_value=run), \
                patch.object(subject, '_space_loaded', side_effect=AssertionError('Space is unavailable')):
            result = subject.recover_failed_apply(self.s, session=self.session, hub=self.hub,
                                                   get=lambda *_: b'', operation_id=OP)
        self.assertEqual(result['status'], 'parent-loaded')
        self.assertEqual(subject.tx.load(self.s).record['state'], 'rolling-back')

    def test_pages_rollback_uses_parent_and_no_space_dependency(self):
        self.prepare_pages()
        run = {'id': 7, 'status': 'completed', 'conclusion': 'success'}
        with patch.object(subject.deploy, 'inspect_runs', return_value=run):
            subject.reconcile(self.s, session=self.session, api=self.api, hub=self.hub,
                              get=lambda *_: b'', operation_id=OP)
        with patch.object(subject, '_space_loaded', side_effect=AssertionError('should not block recovery')):
            c = subject.prepare(self.s, session=self.session, api=self.api, hub=self.hub, get=lambda *_: b'',
                                expected_revision=REV, operation_id='5' * 32, created_at=TIME, rollback=True)
            self.assertEqual(c.record['pending']['operation'], 'rollback')
            self.session.post.side_effect = TimeoutError('lost')
            with self.assertRaises(TimeoutError):
                subject.apply_once(self.s, session=self.session, api=self.api, hub=self.hub,
                                   get=lambda *_: b'', operation_id='5' * 32)
            self.assertEqual(self.session.post.call_args.kwargs['json']['inputs'],
                             {'search_generation': A, 'search_transition': '5' * 32})
            with self.assertRaisesRegex(ValueError, 'already claimed'):
                subject.apply_once(self.s, session=self.session, api=self.api, hub=self.hub,
                                   get=lambda *_: b'', operation_id='5' * 32)
            self.session.post.assert_called_once()
            with patch.object(subject.deploy, 'inspect_runs', return_value=run):
                result = subject.reconcile(self.s, session=self.session, api=self.api, hub=self.hub,
                                           get=lambda *_: b'', operation_id='5' * 32)
        self.assertEqual(result['status'], 'parent-loaded')
        self.assertEqual(subject.tx.load(self.s).record['state'], 'rolling-back')
        self.assertEqual(subject.tx.load(self.s).record['observed']['pages']['generation'], A)

    def test_workflow_is_manual_and_serialized_with_daily(self):
        path = Path(__file__).resolve().parents[1] / '.github/workflows/search-promotion-pages.yml'
        flow = yaml.load(path.read_text(), Loader=yaml.BaseLoader)
        self.assertEqual(set(flow['on']), {'workflow_dispatch'})
        self.assertEqual(flow['permissions'], {'contents': 'read'})
        self.assertEqual(flow['concurrency']['group'], 'daily-sync')
        self.assertEqual(flow['on']['workflow_dispatch']['inputs']['mode']['options'],
                         ['prepare', 'rollback-prepare', 'apply', 'reconcile', 'recover-failed-apply', 'retarget-failed-apply', 'recover-unchanged-apply', 'abandon-unclaimed', 'recover-unclaimed-rollback', 'recover-superseded', 'inspect-superseded'])
        self.assertEqual(flow['on']['workflow_dispatch']['inputs']['known_writers_coordinated']['default'], 'false')


if __name__ == '__main__': unittest.main()
