"""Offline contract tests; no credentials, network, or shared fixtures."""
from copy import deepcopy
from hashlib import sha256
import json
import unittest

from scripts import reader_web_hold_admission as admission, reader_web_hold_cleanup as cleanup
from scripts import reader_web_hold_dispatch as dispatch, reader_web_hold_live as live
from scripts import reader_web_batch_plan as plan, reader_web_index_guard as index
from types import SimpleNamespace
from unittest.mock import Mock, patch


def digest(raw):
    return sha256(raw).hexdigest()


def encode(obj):
    return json.dumps(obj, ensure_ascii=False).encode('utf-8')


def registry(obj):
    raw = encode(obj)
    return admission.parse(raw, digest(raw))


class HoldAdmissionTests(unittest.TestCase):
    def setUp(self):
        self.make_batch('replay_holds', 21)

    def make_batch(self, scope, count, *, extension='html', reason='reader_replay_mismatch',
                   first_size=6 * 1024**2):
        self.source = {'version': 1, 'scope': scope, 'search_generation': '9'*64,
                       'pages_commit': '8'*40, 'space_commit': '7'*40,
                       'reader_parent': {'generation': '6'*64, 'catalog_sha256': '5'*64}, 'rows': []}
        self.pointer = {'version': 1, 'kind': 'reader-reading-pointer', 'generation': '6'*64,
                        'catalog': {'sha256': '5'*64, 'path': 'catalog.json'}}
        self.before = {'version': 1, 'kind': 'web-document-stream-index', 'files': [{'key': 'unrelated'}],
                       'failures': [{'key': 'not-in-cohort', 'error': 'unrelated'}]}
        self.report = {site: {'sha': self.source[field], 'documents': {}} for site, field in
                       [('search', 'pages_commit'), ('hf-search', 'space_commit')]}
        self.review = {'kind': 'reader-web-managed-v1', 'selected': count, 'rows': [], 'parent_pointer': self.pointer}
        self.approval = {'version': 1, 'expected_generation': '6'*64, 'rows': [], 'timestamp': '2026-11-23T00:00:00+00:00'}
        self.routes = {}
        for i in range(count):
            path = f'目录/{i}.{extension}'
            source, target = digest(path.encode()), digest(f'new:{i}'.encode())
            identity = {'key': 'example/books\0'+path, 'repo': 'example/books', 'path': path, 'extension': extension,
                        'source_sha256': source}
            failure = {**identity, 'source_revision': '1'*40, 'profile': admission.PROFILE,
                       'error': reason, 'profile_upgrade_hold': True}
            # The preparation, canonical, and historical failure revisions are independent.
            size = first_size if i == 0 else i + 10
            candidate = {'source_revision': '2'*40, 'source_sha256': source, 'sha256': target, 'bytes': size}
            require_clean = i < 19
            self.source['rows'].append({'failure': failure, 'candidate': candidate,
                                        'old_source_sha256': source, 'require_clean': require_clean})
            old_root = f'documents/web/{extension}/'+digest(f'old-root:{i}'.encode())
            object_base = {**identity, 'source_revision': '3'*40, 'mode': 'document-stream',
                           'bucket': 'vomebook/reader-assets-v2'}
            old = {**object_base, 'object': old_root+'/document.html', 'manifest': old_root+'/document-manifest.json',
                   'sha256': digest(f'old:{i}'.encode()), 'bytes': 100, 'checkpointed_at': 'old'}
            new_root = f'documents/web/{extension}/'+digest(f'{source}\0{target}'.encode())
            new = {**object_base, 'object': new_root+'/document.html', 'manifest': new_root+'/document-manifest.json',
                   'sha256': target, 'bytes': size, 'profile': admission.PROFILE}
            r = {'id': f'{i:04}', 'new': new}
            self.approval['rows'].append({**r, 'expected_old_object': old['object']})
            self.review['rows'].append({**r, 'old': old, 'old_manifest_sha256': '4'*64, 'new_manifest_sha256': '3'*64})
            self.before['files'].append(deepcopy(old))
            self.before['failures'].append(deepcopy(failure))
            self.routes[old['key']] = {'s': 2, 'm': 'h', 'p': old['object'], 'b': old['bucket']}
            facts = {'mismatch': [], 'images': 2, 'decoded': 2, 'width': 390, 'scroll': 391,
                     'blocked_requests': 0, 'passed': True}
            if require_clean:
                facts['clean'] = {'posts': 3, 'rendered': 3, 'exact': True, 'images': 1, 'decoded': 1,
                                  'width': 390, 'scroll': 390}
            for site in self.report.values():
                site['documents'][target] = deepcopy(facts)
        self.registry = registry(self.source)
        self.review[admission.DIGEST_FIELD] = self.registry.sha256
        self.parents = self.seal(self.before, self.review, extension)

    @staticmethod
    def seal(before, review, extension='html'):
        raw = encode(before)
        review['canonical'] = {'path': f'documents/web/{extension}/index.json', 'before_sha256': digest(raw)}
        return {extension: raw}

    def proof(self, **overrides):
        observations = {k: self.source[k] for k in ('search_generation', 'pages_commit', 'space_commit')}
        observations.update(reader_pointer=self.pointer, routes=self.routes, report=self.report)
        return admission.validate_proof(self.registry, self.review, self.parents, **(observations | overrides))

    def test_exact_rows_approval_review_replay_and_repeated_proof(self):
        self.approval['rows'].reverse()
        admission.validate_approval(self.registry, self.approval)
        admission.validate_review(self.registry, self.review, self.parents)
        admission.validate_replay(self.registry, self.report)
        before = deepcopy((self.source, self.approval, self.review, self.parents, self.report))
        proof = self.proof()
        self.assertEqual(self.proof(prior_proof=json.loads(encode(proof))), proof)
        for site in self.report.values():
            site['documents'] = dict(reversed(list(site['documents'].items())))
        self.assertEqual(self.proof(prior_proof=proof), proof)
        self.assertEqual(before, (self.source, self.approval, self.review, self.parents, self.report))
        self.review['canonical'] = {'html': {'path': 'documents/web/html/index.json',
                                             'parent_sha256': digest(self.parents['html'])}}
        admission.validate_review(self.registry, self.review, self.parents)

    def test_cleanup_preserves_routed_rows_and_unrelated_notices_after_readback(self):
        self.check_cleanup()

    def test_residual_cleanup_requires_exact_readback_and_preserves_other_notices(self):
        self.make_batch('residual_replay_holds', 17)
        self.check_cleanup()

    def test_cleanup_keeps_each_canonical_extension_and_cas_bound(self):
        for extension in ('htm', 'mht'):
            with self.subTest(extension=extension):
                self.make_batch(f'remaining_{extension}_parity_anchors', 1,
                                extension=extension, reason='parity_anchors')
                self.check_cleanup()

    def check_cleanup(self):
        count = self.review['selected']
        extension = self.registry.extension
        path = f'documents/web/{extension}/index.json'
        self.review['target_pointer'] = {'generation': 'e'*64}
        pairs = [(r['old'], r['new']) for r in self.review['rows']]
        raw = plan.canonical(self.parents, pairs, 'a'*32, managed=True)[extension]
        self.review['canonical'] = {extension: {'path': path, 'parent_sha256': digest(self.parents[extension]),
                                               'target_sha256': digest(raw), 'changed_rows': count}}
        member = f'target-{extension}.json'
        data = {admission.MEMBER: encode(self.source), member: raw}
        publication = {'generation': 'e'*64, 'failure_notices_retained': True, 'hold_admission': self.proof()}
        rb = {'generation': 'e'*64, 'both_projections_verified': True, 'old_and_new_verified': count, 'deleted_objects': 0}
        state = [raw]
        cps, hub, journal = Mock(), Mock(), Mock()
        journal.read.return_value = None
        journal.claim.return_value = True
        cps.read.side_effect = lambda *_: SimpleNamespace(raw=state[0], etag='"etag"')
        hub.read_bytes.side_effect = lambda *_: state[0]

        def write(_bucket, _path, value, _etag, **_kwargs):
            state[0] = index._encode(value)
            return 'written'

        cps.write_once.side_effect = write
        with patch.object(cleanup.v3, 'current', return_value=(self.review['target_pointer'],)):
            for wrong in ({'both_projections_verified': False}, {'old_and_new_verified': count+1},
                          {'old_and_new_verified': float(count)}, {'deleted_objects': False}):
                with self.assertRaisesRegex(ValueError, 'exact sealed hold publication and readback'):
                    cleanup.cleanup(self.review, data, publication, rb | wrong, cps, hub, journal, guard=lambda: True)
            with self.assertRaisesRegex(ValueError, 'canonical target differs'):
                cleanup.cleanup(self.review, data | {member: raw+b' '}, publication, rb, cps, hub, journal, guard=lambda: True)
            cps.read.assert_not_called()
            journal.claim.assert_not_called()
            state[0] = raw+b' '
            with self.assertRaisesRegex(RuntimeError, 'parent changed'):
                cleanup.cleanup(self.review, data, publication, rb, cps, hub, journal, guard=lambda: True)
            journal.claim.assert_not_called()
            state[0] = raw
            result = cleanup.cleanup(self.review, data, publication, rb, cps, hub, journal, guard=lambda: True)
            journal.read.return_value = journal.claim.call_args.args[1]
            self.assertEqual(cleanup.cleanup(self.review, data, publication, rb, cps, hub, journal,
                                             guard=lambda: True)['outcome'], 'observed')
        self.assertEqual(result['removed_count'], count)
        self.assertEqual(json.loads(state[0])['files'], json.loads(raw)['files'])
        self.assertEqual(json.loads(state[0])['failures'], [self.before['failures'][0]])
        self.assertEqual(journal.claim.call_count, 1)
        permit = json.loads(journal.claim.call_args.args[1])
        self.assertEqual(permit['path'], path)
        # The daily-controller call retains its existing permit and operation ID.
        pins = {'hold_admission': self.registry.sha256, 'public_readback': digest(cleanup.v3.encode(rb))}
        self.assertEqual(permit['prerequisites'], pins)
        self.assertEqual(cps.write_once.call_args.kwargs['operation_id'], digest(cleanup.v3.encode(pins))[:32])
        cps.write_once.assert_called_once()
        self.assertEqual(cps.write_once.call_args.args[0:2], (cleanup.B, path))
        self.assertEqual(cps.write_once.call_args.args[3], '"etag"')
        self.assertTrue(all(call.args == (cleanup.B, path) for call in cps.read.call_args_list + hub.read_bytes.call_args_list))

    def test_scoped_daily_title_and_call_bind_this_approval(self):
        sha='1'*40; approval='2'*64; title='reader-web-hold/'+approval
        good={'name':dispatch.daily.DAILY_NAME,'display_title':title,'head_sha':sha,'head_branch':'main',
              'event':'workflow_dispatch','path':'.github/workflows/'+dispatch.daily.DAILY,'id':23,'run_attempt':1}
        dispatch.validate_parent(good,sha,approval)
        for other in (good|{'run_attempt':2}, good|{'display_title':'Reader format backlog / workflow_dispatch'},
                      good|{'event':'schedule'}, good|{'head_sha':'3'*40}):
            with self.assertRaises(RuntimeError):dispatch.validate_parent(other,sha,approval)
        base={dispatch.FIELD:approval,'parent_run_id':23,'search_generation':'a'*64,'extension':'html'}
        self.assertEqual(dispatch.parse_resource(base),base)
        self.assertNotEqual(dispatch.automation_id(23,approval),dispatch.automation_id(24,approval))
        for bad in (base|{'extension':'mhtml'}, base|{'external_writers_stopped':True},base|{'parent_run_id':True}):
            with self.assertRaises(ValueError):dispatch.parse_resource(bad)
        self.make_batch('remaining_mht_source_decoding', 1, extension='mht', reason='source_decoding')
        proof = {'hold_admission': self.proof()}
        with patch.object(dispatch, 'load_authority', return_value=proof):
            resource = base | {'extension': 'mht', 'search_generation': self.source['search_generation']}
            self.assertEqual(dispatch.existing_apply_inputs(resource, Mock()), proof)
            for delta in ({'extension':'html'}, {'extension':'htm'}, {'search_generation':'c'*64}):
                with self.assertRaisesRegex(ValueError, 'differs from owner'):
                    dispatch.existing_apply_inputs(resource | delta, Mock())

    def test_live_proof_checks_source_extension_and_bytes_before_replay(self):
        for extension in ('htm', 'mht'):
            with self.subTest(extension=extension):
                self.make_batch(f'remaining_{extension}_parity_anchors', 1,
                                extension=extension, reason='parity_anchors', first_size=len(b'new:0'))
                row = self.review['rows'][0]
                key = row['new']['key']
                original = row['new']['path'].encode()
                record = {k: row['old'][k] for k in ('repo', 'path', 'extension')}
                record['revision'] = self.source['rows'][0]['candidate']['source_revision']
                data = {admission.MEMBER: encode(self.source), row['id']+'/document.html': b'new:0'}
                rendered = {name: {'code': self.report[site]['sha'], 'documents': self.report[site]['documents']}
                            for name, site in (('pages', 'search'), ('space', 'hf-search'))}
                hub = Mock()
                hub.read_bytes.return_value = b'search-pointer'
                pages = {'search_generation': self.source['search_generation'], 'code_sha': self.source['pages_commit']}
                with (patch.object(live.backlog, 'capture_search', return_value=(b'search-pointer', None, {}, {}, None)),
                      patch.object(live.backlog.search_publication_pointer, 'decode_pointer',
                                   return_value={'desired': self.source['search_generation']}),
                      patch.object(live.backlog, 'source_records', return_value={key: record}),
                      patch.object(live.convert, 'Downloads') as downloads,
                      patch.object(live.v3, 'current', return_value=(self.pointer, {})),
                      patch.object(live.v3, 'pinned_base', return_value={}),
                      patch.object(live.v3, 'project_sidecar', return_value={'f': self.routes}),
                      patch.object(live.replay, 'verify', return_value=rendered) as verify,
                      patch.object(live, 'pins')):
                    record['extension'] = 'html'
                    with self.assertRaisesRegex(ValueError, 'source absent or preparation revision changed'):
                        live.prove(self.review, data, self.parents, hub, pages)
                    downloads.assert_not_called()
                    record['extension'] = extension
                    downloads.return_value.get.return_value = b'wrong'
                    with self.assertRaisesRegex(ValueError, 'source bytes differ'):
                        live.prove(self.review, data, self.parents, hub, pages)
                    verify.assert_not_called()
                    downloads.return_value.get.return_value = original
                    proof, report = live.prove(self.review, data, self.parents, hub, pages, prior=self.proof())
                    self.assertEqual((proof, report), (self.proof(), self.report))
                    verify.assert_called_once_with({row['new']['sha256']: b'new:0'}, pages['code_sha'])

    def test_budget_scope_is_separate_and_cannot_admit_combined_batch(self):
        budget = deepcopy(self.source['rows'][0])
        budget['failure']['error'] = 'output_budget'
        budget_scope = self.source | {'scope': 'output_budget', 'rows': [budget]}
        approved = registry(budget_scope)
        for mixed in (self.source | {'rows': [budget]+self.source['rows'][1:]},
                      self.source | {'rows': [budget]+self.source['rows']},
                      budget_scope | {'rows': [budget, self.source['rows'][1]]},
                      self.source | {'rows': self.source['rows'][:1]}):
            with self.assertRaises(ValueError):
                registry(mixed)
        key, sha = budget['failure']['key'], budget['candidate']['sha256']
        approval = self.approval | {'rows': self.approval['rows'][:1]}
        review = self.review | {'rows': self.review['rows'][:1], 'selected': 1, admission.DIGEST_FIELD: approved.sha256}
        parents = self.seal(self.before | {'failures': [budget['failure'], *self.before['failures'][2:]]}, review)
        report = {name: site | {'documents': {sha: site['documents'][sha]}} for name, site in self.report.items()}
        admission.validate_approval(approved, approval)
        admission.validate_review(approved, review, parents)
        admission.validate_replay(approved, report)
        with self.assertRaises(ValueError):
            admission.validate_replay(approved, self.report)
        with self.assertRaises(ValueError):
            admission.validate_replay(self.registry, report)
        proof = admission.validate_proof(approved, review, parents, search_generation=self.source['search_generation'],
                                         pages_commit=self.source['pages_commit'], space_commit=self.source['space_commit'],
                                         reader_pointer=self.pointer, routes={key: self.routes[key]}, report=report)
        self.assertEqual((proof['scope'], proof['selected']), ('output_budget', 1))

    def test_residual_scope_is_exact_and_separate(self):
        previous = self.source
        self.make_batch('residual_replay_holds', 17)
        admission.validate_approval(self.registry, self.approval)
        proof = self.proof()
        self.assertEqual((proof['scope'], proof['selected']), ('residual_replay_holds', 17))
        self.assertEqual(self.proof(prior_proof=proof), proof)
        with self.assertRaisesRegex(ValueError, 'prior proof'):
            self.proof(prior_proof=proof | {'scope': 'replay_holds'})
        with self.assertRaisesRegex(ValueError, 'candidate SHA set'):
            self.proof(report=self.report | {'hf-search': self.report['hf-search'] | {'documents': {}}})
        report = deepcopy(self.report)
        next(iter(report['hf-search']['documents'].values())).pop('clean')
        with self.assertRaisesRegex(ValueError, 'clean replay failed'):
            self.proof(report=report)
        for scope, rows, count in [
            ('residual_replay_holds', self.source['rows'][:-1], 17),
            ('residual_replay_holds', self.source['rows'] + previous['rows'][17:18], 17),
            ('residual_replay_holds', previous['rows'], 17),
            ('replay_holds', self.source['rows'], 21),
            ('output_budget', self.source['rows'], 1),
        ]:
            with self.subTest(scope=scope, rows=len(rows)), self.assertRaisesRegex(ValueError, f'exactly {count} rows'):
                registry(self.source | {'scope': scope, 'rows': rows})
        for fields in ({'error': 'output_budget'}, {'extension': 'htm'}):
            bad = deepcopy(self.source)
            bad['rows'][0]['failure'].update(fields)
            with self.subTest(fields=fields), self.assertRaisesRegex(ValueError, 'invalid exact profile-upgrade hold'):
                registry(bad)

    def test_reviewed_large_htm_uses_the_exact_identity_and_manual_lane(self):
        large = {'source_sha256': digest('目录/0.htm'.encode()), 'sha256': digest(b'new:0'),
                 'bytes': 10_231_436}
        with patch.object(plan, 'REVIEWED_LARGE_HTM_NEW', large, create=True), \
             patch.object(plan, 'reviewed_large_htm', create=True, return_value=True) as exact:
            self.make_batch(admission.LARGE_HTM_SCOPE, 1, extension='htm', reason='old_web_readback_size',
                            first_size=large['bytes'])
            row = self.review['rows'][0]
            row['old']['bytes'] = self.before['files'][1]['bytes'] = 10_296_371
            self.parents = self.seal(self.before, self.review, 'htm')
            admission.validate_approval(self.registry, self.approval)
            proof = self.proof()
            exact.assert_called_once_with(row['old'], row['new'])
            exact.return_value = False
            with self.assertRaisesRegex(ValueError, 'exact large HTM replacement'):
                self.proof(prior_proof=proof)
            for field, value in (('sha256', 'f'*64), ('bytes', large['bytes']+1), ('source_sha256', 'f'*64)):
                bad = deepcopy(self.source)
                candidate = bad['rows'][0]['candidate']
                candidate[field] = value
                if field == 'source_sha256':
                    bad['rows'][0]['old_source_sha256'] = bad['rows'][0]['failure']['source_sha256'] = value
                with self.subTest(field=field), self.assertRaisesRegex(ValueError, 'pinned hold candidate'):
                    registry(bad)
            bad = deepcopy(self.source)
            bad['scope'] = 'remaining_htm_reader_replay_mismatch'
            bad['rows'][0]['failure']['error'] = 'reader_replay_mismatch'
            with self.assertRaisesRegex(ValueError, 'pinned hold candidate'):
                registry(bad)
        resource = {dispatch.FIELD: 'a'*64, 'extension': 'htm', 'parent_run_id': 23,
                    'search_generation': self.source['search_generation']}
        with patch.object(dispatch, 'load_authority', return_value={'hold_admission': proof}):
            with self.assertRaisesRegex(ValueError, 'manual managed lane'):
                dispatch.existing_apply_inputs(resource, Mock())
            api = Mock()
            api.get_run.return_value = {'id': 23, 'status': 'in_progress'}
            with patch.object(dispatch, 'validate_parent'), patch.object(dispatch.daily, 'Controller') as controller:
                with self.assertRaisesRegex(ValueError, 'manual managed lane'):
                    dispatch.controller('a'*64, None, None, api=api, head='1'*40, parent_id=23, store=Mock())
                controller.assert_not_called()

    def test_remaining_scopes_bind_extension_reason_and_keep_historical_scopes_fixed(self):
        cases = [
            ('remaining_html_reader_replay_mismatch', 'html', 'reader_replay_mismatch', 65),
            ('remaining_html_output_budget', 'html', 'output_budget', 3),
            ('remaining_html_parity_text', 'html', 'parity_text', 1),
            ('remaining_htm_parity_anchors', 'htm', 'parity_anchors', 1),
            ('remaining_htm_parity_text', 'htm', 'parity_text', 1),
            ('remaining_htm_reader_replay_mismatch', 'htm', 'reader_replay_mismatch', 1),
            ('remaining_mht_parity_anchors', 'mht', 'parity_anchors', 2),
            ('remaining_mht_reader_replay_mismatch', 'mht', 'reader_replay_mismatch', 1),
            ('remaining_mht_source_decoding', 'mht', 'source_decoding', 1),
        ]
        for scope, extension, reason, maximum in cases:
            with self.subTest(scope=scope):
                self.make_batch(scope, 1, extension=extension, reason=reason)
                self.assertEqual(self.registry.extension, extension)
                self.assertEqual(admission.scope_extension(scope), extension)
                admission.validate_approval(self.registry, self.approval)
                admission.validate_review(self.registry, self.review, self.parents)
                bad = deepcopy(self.source)
                bad['rows'][0]['failure']['error'] = 'output_budget' if reason != 'output_budget' else 'parity_text'
                with self.assertRaisesRegex(ValueError, 'invalid exact profile-upgrade hold'):
                    registry(bad)
                bad = deepcopy(self.source)
                bad['rows'][0]['failure']['extension'] = 'mht' if extension != 'mht' else 'html'
                with self.assertRaisesRegex(ValueError, 'invalid exact profile-upgrade hold'):
                    registry(bad)
                with self.assertRaisesRegex(ValueError, 'requires .* rows'):
                    registry(self.source | {'rows': self.source['rows'] * (maximum + 1)})
                with self.assertRaisesRegex(ValueError, 'requires .* rows'):
                    registry(self.source | {'rows': []})

    def test_residual_approved_identity_cannot_be_substituted(self):
        self.make_batch('residual_replay_holds', 17)
        for identity in ('key', 'original', 'body'):
            changed, approval = deepcopy((self.source, self.approval))
            row, new = changed['rows'][0], approval['rows'][0]['new']
            hold, candidate = row['failure'], row['candidate']
            if identity == 'key':
                new.update(path='other.html', key=new['repo']+'\0other.html')
                hold.update(path=new['path'], key=new['key'])
            elif identity == 'original':
                source = digest(b'different original')
                new['source_sha256'] = hold['source_sha256'] = candidate['source_sha256'] = row['old_source_sha256'] = source
            else:
                new['sha256'] = candidate['sha256'] = digest(b'different body')
            root = 'documents/web/html/'+digest(f"{new['source_sha256']}\0{new['sha256']}".encode())
            new.update(object=root+'/document.html', manifest=root+'/document-manifest.json')
            with self.subTest(identity=identity):
                # Each replacement is well-formed and matches its own registry, not the approved one.
                admission.validate_approval(registry(changed), approval)
                with self.assertRaisesRegex(ValueError, 'registry digest'):
                    admission.parse(encode(changed), self.registry.sha256)
                with self.assertRaisesRegex(ValueError, 'one-to-one|pinned hold candidate'):
                    admission.validate_approval(self.registry, approval)

    def test_registry_is_addressed_by_raw_digest_and_rows_are_copies(self):
        raw = encode(self.source)
        for tampered, pin in [(raw+b'\n', digest(raw)), (raw, '0'*64), (raw, digest(raw).upper()),
                              (bytearray(raw), digest(raw)), (raw, None)]:
            with self.subTest(pin=pin), self.assertRaisesRegex(ValueError, 'digest or size'):
                admission.parse(tampered, pin)
        self.registry['rows'][0]['failure']['error'] = 'changed'
        self.assertEqual(self.registry['rows'][0]['failure']['error'], 'reader_replay_mismatch')
        self.assertEqual(self.registry.sha256, digest(raw))
        with self.assertRaises(ValueError):
            admission.validate_review(self.source, self.review, self.parents)

    def test_strict_json_and_exact_size_bound(self):
        raw = encode(self.source)
        padded = raw.ljust(admission.MAX_REGISTRY, b' ')
        self.assertEqual(admission.parse(padded, digest(padded)).sha256, digest(padded))
        for bad in (b'', b'null', b'\xff', b'\xef\xbb\xbf'+raw, raw+b' true', padded+b' ',
                    b'['*10000+b']'*10000, raw.replace('目录/0.html'.encode(), b'\\ud800.html'),
                    raw.replace(b'"version": 1', b'"version": 1, "version": 1'),
                    raw.replace(b'"bytes":', b'"bytes": 0, "bytes":', 1),
                    raw.replace(b'"version": 1', b'"version": true'), raw.replace(b'"version": 1', b'"version": 1.0'),
                    raw.replace(b'"version": 1', b'"version": 1e99'), raw.replace(b'"version": 1', b'"version": NaN'),
                    raw.replace(b'"version": 1', b'"version": Infinity'),
                    raw.replace(b'"version": 1', b'"version": '+b'9'*30)):
            with self.subTest(raw_prefix=bad[:60], size=len(bad)), self.assertRaises(ValueError):
                admission.parse(bad, digest(bad))

    def test_registry_rejects_tampered_shape(self):
        edits = [
            lambda d: d.update(extra=True), lambda d: d.update(search_generation='missing'),
            lambda d: d.update(scope='all'), lambda d: d.update(scope=['replay_holds']),
            lambda d: d.update(pages_commit='8'*64), lambda d: d.update(space_commit='7'*39),
            lambda d: d['reader_parent'].pop('catalog_sha256'),
            lambda d: d['rows'].pop(), lambda d: d['rows'].append(deepcopy(d['rows'][0])),
            lambda d: d['rows'][1].update(failure=d['rows'][0]['failure'], old_source_sha256=d['rows'][0]['old_source_sha256'],
                                         candidate=d['rows'][1]['candidate'] | {'source_sha256': d['rows'][0]['old_source_sha256']}),
            lambda d: d['rows'][1]['candidate'].update(sha256=d['rows'][0]['candidate']['sha256']),
            lambda d: d['rows'][0].update(old_source_sha256='2'*64),
            lambda d: d['rows'][0].update(require_clean=1),
            lambda d: d['rows'][0]['candidate'].update(bytes=False),
            lambda d: d['rows'][0]['candidate'].update(bytes=admission.MAX_DOCUMENT+1),
            lambda d: d['rows'][1]['candidate'].update(bytes=admission.MAX_DOCUMENT),
            lambda d: d['rows'][0]['candidate'].update(source_sha256='2'*64),
            lambda d: d['rows'][0]['candidate'].update(source_revision='main'),
            lambda d: d['rows'][0]['failure'].update(source_revision='main'),
            lambda d: d['rows'][0]['failure'].update(extension='mht'),
            lambda d: d['rows'][0]['failure'].update(profile_upgrade_hold=1),
            lambda d: d['rows'][0]['failure'].pop('error'),
            lambda d: d['rows'][0]['failure'].update(error=''),
            lambda d: d['rows'][0]['failure'].update(path='../../invalid.html'),
            lambda d: d['rows'][0]['failure'].update(error='output_budget'),
            lambda d: d['rows'][0]['failure'].update(profile='web-utf8-typography-v3'),
        ]
        for i, edit in enumerate(edits):
            altered = deepcopy(self.source)
            edit(altered)
            with self.subTest(edit=i), self.assertRaises(ValueError):
                registry(altered)

    def test_content_budget_is_twelve_mib_even_with_valid_individual_sizes(self):
        exact = deepcopy(self.source)
        first, second, *rest = [r['candidate'] for r in exact['rows']]
        second['bytes'] = 12 * 1024**2 - first['bytes'] - sum(c['bytes'] for c in rest)
        registry(exact)
        second['bytes'] += 1
        with self.assertRaisesRegex(ValueError, 'aggregate byte limit'):
            registry(exact)

    def test_approval_rejects_tampered_candidates_or_cohort(self):
        edits = [
            lambda d: d.update(expected_generation='0'*64), lambda d: d.update(timestamp=None),
            lambda d: d['rows'].pop(), lambda d: d['rows'].append(deepcopy(d['rows'][0])),
            lambda d: d['rows'][0].update(id=d['rows'][1]['id']),
            lambda d: d['rows'][0].update(new=deepcopy(d['rows'][1]['new'])),
            lambda d: d['rows'][0].update(expected_old_object=d['rows'][0]['new']['object']),
            lambda d: d['rows'][0].update(expected_old_object='another/index.json'),
            lambda d: d['rows'][0]['new'].pop('profile'),
            lambda d: d['rows'][0]['new'].update(bytes=5),
        ]
        for i, edit in enumerate(edits):
            approval = deepcopy(self.approval)
            edit(approval)
            with self.subTest(edit=i), self.assertRaises(ValueError):
                admission.validate_approval(self.registry, approval)
        mixed = deepcopy(self.approval)
        new = mixed['rows'][0]['new']
        new.update(path='unregistered.html', key=new['repo']+'\0unregistered.html')
        with self.assertRaisesRegex(ValueError, 'one-to-one'):
            admission.validate_approval(self.registry, mixed)
        new.update(path=self.approval['rows'][0]['new']['path'], key=self.approval['rows'][0]['new']['key'])
        new['sha256'] = 'a'*64
        root = 'documents/web/html/'+digest(f"{new['source_sha256']}\0{new['sha256']}".encode())
        new.update(object=root+'/document.html', manifest=root+'/document-manifest.json')
        with self.assertRaisesRegex(ValueError, 'pinned hold candidate'):
            admission.validate_approval(self.registry, mixed)

    def test_review_checks_actual_full_failure_and_exact_old_route(self):
        for field, changed in [('error', 'output_budget'), ('profile_upgrade_hold', 1),
                               ('source_revision', 'c'*40), ('source_sha256', 'c'*64), ('extra', 'new')]:
            parent, review = deepcopy((self.before, self.review))
            parent['failures'][1][field] = changed
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, 'failure missing or changed'):
                admission.validate_review(self.registry, review, self.seal(parent, review))
        parent, review = deepcopy((self.before, self.review))
        parent['failures'].pop(1)
        with self.assertRaisesRegex(ValueError, 'failure missing or changed'):
            admission.validate_review(self.registry, review, self.seal(parent, review))
        for field, changed in [('source_revision', '2'*40), ('sha256', 'c'*64), ('bytes', 1)]:
            parent, review = deepcopy((self.before, self.review))
            parent['files'][1][field] = changed
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, 'old route'):
                admission.validate_review(self.registry, review, self.seal(parent, review))
        for review in (self.review | {admission.DIGEST_FIELD: '2'*64}, self.review | {'selected': 21.0},
                       self.review | {'parent_pointer': self.pointer | {'catalog': {'sha256': '2'*64}}}):
            with self.assertRaises(ValueError):
                admission.validate_review(self.registry, review, self.parents)
        with self.assertRaises(ValueError):
            admission.validate_review(self.registry, self.review, self.parents | {'mht': b'{}'})
        with self.assertRaisesRegex(ValueError, 'canonical parent pin'):
            admission.validate_review(self.registry, self.review, {'html': self.parents['html']+b' '})

    def test_replay_requires_both_exact_sites_and_candidate_hashes(self):
        for edit in [lambda d: d.pop('search'), lambda d: d.update(space=d['hf-search']),
                     lambda d: d['search'].update(sha='0'*40),
                     lambda d: d['hf-search']['documents'].popitem(),
                     lambda d: d['hf-search']['documents'].update(extra={}),
                     lambda d: d['search']['documents'].update({'0'*64: d['search']['documents'].popitem()[1]})]:
            report = deepcopy(self.report)
            edit(report)
            with self.assertRaises(ValueError):
                admission.validate_replay(self.registry, report)

    def test_replay_checks_archive_and_clean_facts_not_just_passed(self):
        digest = self.source['rows'][0]['candidate']['sha256']
        for mode, field, value in [
            ('archive', 'passed', 1), ('archive', 'mismatch', ['body']), ('archive', 'mismatch', None),
            ('archive', 'blocked_requests', 1), ('archive', 'blocked_requests', False),
            ('archive', 'decoded', 1), ('archive', 'images', True), ('archive', 'scroll', 392),
            ('archive', 'scroll', 389), ('archive', 'width', 390.0), ('archive', 'clean', None),
            ('clean', 'exact', False), ('clean', 'posts', 0), ('clean', 'rendered', 2),
            ('clean', 'decoded', 0), ('clean', 'width', 389), ('clean', 'scroll', 400),
        ]:
            report = deepcopy(self.report)
            facts = report['hf-search']['documents'][digest]
            (facts if mode == 'archive' else facts['clean'])[field] = value
            with self.subTest(mode=mode, field=field, value=value), self.assertRaises(ValueError):
                admission.validate_replay(self.registry, report)
        report = deepcopy(self.report)
        report['search']['documents'][digest].pop('clean')
        with self.assertRaisesRegex(ValueError, 'clean replay failed'):
            admission.validate_replay(self.registry, report)

    def test_positive_proof_rejects_drift_and_cannot_be_reused_for_new_parents(self):
        proof = self.proof()
        changes = [{'search_generation': 'a'*64}, {'pages_commit': 'a'*40}, {'space_commit': 'a'*40},
                   {'reader_pointer': self.pointer | {'other': True}}, {'routes': {}}]
        for delta in changes:
            with self.subTest(delta=delta), self.assertRaises(ValueError):
                self.proof(prior_proof=proof, **delta)
        for bad in (None, proof | {'replay_sha256': '0'*64}, proof | {'scope': 'output_budget'}):
            with self.assertRaisesRegex(ValueError, 'prior proof'):
                self.proof(prior_proof=bad)
        report = deepcopy(self.report)
        next(iter(report['search']['documents'].values()))['scroll'] = 390
        with self.assertRaisesRegex(ValueError, 'prior proof'):
            self.proof(prior_proof=proof, report=report)
        self.before['failures'][0]['error'] = 'changed outside cohort'
        self.parents = self.seal(self.before, self.review)
        with self.assertRaisesRegex(ValueError, 'prior proof'):
            self.proof(prior_proof=proof)
        self.before['failures'][1]['error'] = 'changed inside cohort'
        self.parents = self.seal(self.before, self.review)
        with self.assertRaisesRegex(ValueError, 'failure missing or changed'):
            self.proof(prior_proof=proof)


if __name__ == '__main__':
    unittest.main()
