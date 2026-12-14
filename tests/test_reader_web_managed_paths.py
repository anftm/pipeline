"""Managed preparation admits bounded cohorts without extending old gates."""
import copy,hashlib,io,json,os,unittest
from collections import Counter
from threading import Barrier, Lock
from unittest.mock import Mock, call, patch
from zipfile import ZipFile,ZIP_DEFLATED
from scripts import reader_web_batch_plan as plan,reader_web_managed_review as schema,reader_web_managed_pages as pages
from scripts import reader_web_batch_publish as publish,reader_web_managed_prepare as prepare
import httpx
from scripts import publish_reader_v3 as v3,reader_web_exact_plan as web,reader_gc_graph as gc
from scripts.reader_web_batch_cli import MAX_PUBLIC_WEB_BYTES, live
from tests.test_reader_gc_graph import MemoryStore,ASSETS

S=lambda b:hashlib.sha256(b).hexdigest()

# Required phase names in Search's static.yml order, independent of the verifier.
PAGES_UPLOAD = ('Verify tested artifact fingerprint', 'Upload artifact', 'Verify uploaded candidate fingerprint')
PAGES_FULL_PREPARE = ('Run production Pages source gates', 'Check content-addressed PDF opening',
                      'Require exact Reader matrix and current source before deployment', *PAGES_UPLOAD)
PAGES_REFRESH_PREPARE = ('Prove active code and Search for Reader refresh', *PAGES_UPLOAD)
PAGES_OPERATOR = ('Verify Reader publisher claim', 'Wait for exact Reader promotion')
PAGES_DEPLOY = ('Wait for the uploaded Pages artifact', 'Check final promotion',
                'Deploy to GitHub Pages', 'Read back the public Pages release')


def numbered_steps(names):
    return [dict(name=name, number=3*i, status='completed', conclusion='success') for i, name in enumerate(names, 1)]


def fixture(n,ext='mhtml',*,sizes=None,old_size=2):
    rows=[]; members={}; kept={'key':'unrelated','source_sha256':'a'*64}
    for j in range(n):
        path=f'entry-{j}.{ext}'; raw=f'<!doctype html><p>new {j}</p>'.encode()
        if sizes is not None:raw=raw.ljust(sizes[j],b' ')
        h=S(raw); src=S(path.encode()); name=f'{j:04d}'
        def root(d):return f'documents/web/{ext}/{d}'
        old_base=root(S(('old-root:'+path).encode())); new_base=root(S(f'{src}\0{h}'.encode()))
        old={'key':'org/books\0'+path,'repo':'org/books','path':path,'extension':ext,'source_revision':'3'*40,
            'source_sha256':src,'mode':'document-stream','bucket':web.BUCKET,'object':old_base+'/document.html',
            'manifest':old_base+'/document-manifest.json','bytes':old_size,'sha256':S(('old:'+path).encode()),'checkpointed_at':'old'}
        new={k:v for k,v in old.items() if k!='checkpointed_at'}|{'object':new_base+'/document.html','manifest':new_base+'/document-manifest.json','bytes':len(raw),'sha256':h}
        doc=v3.encode({'kind':'web-document-stream','version':1,'path':'document.html','source_extension':ext,'source_sha256':src,'bytes':len(raw),'sha256':h})
        members[name+'/document.html']=raw;members[name+'/document-manifest.json']=doc
        rows.append({'id':name,'old':old,'new':new,'old_manifest_sha256':'f'*64,'new_manifest_sha256':S(doc)})
    parent=v3.encode({'version':1,'kind':web.KIND,'files':[r['old'] for r in rows]+[kept],'failures':[{'key':'failure'}]})
    pairs=[(r['old'],r['new']) for r in rows]; op='b'*32; target=plan.canonical({ext:parent},pairs,op,managed=True)[ext]
    pin=v3.encode({'version':1,'kind':'reader-web-retained-objects','resources':[{'bucket':web.BUCKET,'path':path} for path in sorted({r['manifest'] for pair in pairs for r in pair})]}); h=S(pin)
    ptr={'generation':'c'*64}; before=b'fake-side-before';after=b'fake-side-after'
    review={'kind':'reader-web-managed-v1','publication_ready':False,'remote_writes':0,'operation':op,'selected':n,
        'parent_pointer':ptr,'target_pointer':{'generation':'d'*64},'timestamp':'2026-01-01T00:00:00+00:00',
        'canonical':{'path':f'documents/web/{ext}/index.json','before_sha256':S(parent),'after_sha256':S(target)},'unchanged_indexes':{},
        'sidecar':{'before_sha256':S(before),'after_sha256':S(after)},'legacy':{},'pages_parent':{},'rows':rows,
        'producer_bytes':sum(r['new']['bytes'] for r in rows),'retention':{'path':f'reader-index/retained-web-managed-{h}.json','manifest_count':2*n,'sha256':h}}
    members.update({'canonical-before.json':parent,'canonical-after.json':target,'retention.json':pin,'pointer.json':v3.encode(ptr),
                    'sidecar-before.gz':before,'sidecar-after.gz':after})
    return pairs,members,review


def packed(members,review):
    out=io.BytesIO();r=v3.encode(review)
    with ZipFile(out,'w',ZIP_DEFLATED) as z:
        for p,b in {**members,'review.json':r}.items():z.writestr(p,b)
    value=out.getvalue();return value,S(value),S(r)


class ManagedPathsTests(unittest.TestCase):
    def test_bounds_and_all_four_extensions(self):
        for n,ext in [(1,'mhtml'),(16,'htm'),(128,'html'),(200,'mht')]:
            with self.subTest(n=n,ext=ext):
                pairs,m,r=fixture(n,ext);p,s,parents,p2=schema.parse(*packed(m,r));self.assertEqual((p['selected'],p2),(n,pairs))
                with self.assertRaises(ValueError):plan.canonical(parents,pairs,r['operation'])
        with self.assertRaises(ValueError):fixture(201)

    def test_managed_new_and_aggregate_size_boundaries(self):
        mib=1024**2
        self.assertEqual((schema.MAX_DOC,MAX_PUBLIC_WEB_BYTES,schema.MAX_CONTENT,schema.MAX_PACKED,plan.MAX_MANAGED_ROWS),
                         (8*mib,8*mib,12*mib,16*mib,200))
        _, m, r=fixture(2,sizes=[8*mib,4*mib],old_size=8*mib)
        self.assertEqual(schema.parse(*packed(m,r))[0]['producer_bytes'],12*mib)
        for sizes, message in (([8*mib+1],'member exceeds limit'),([8*mib,4*mib+1],'invalid reviewed HTML')):
            with self.subTest(sizes=sizes), self.assertRaisesRegex(ValueError,message):
                _, m, r=fixture(len(sizes),sizes=sizes)
                schema.parse(*packed(m,r))

    def test_oversize_managed_old_is_rejected_by_review_and_prepare(self):
        _, m, r=fixture(1,'html')
        old=r['rows'][0]['old']; old['bytes']=MAX_PUBLIC_WEB_BYTES+1
        path=r['canonical']['path']; parent=json.loads(m['canonical-before.json']); parent['files'][0]=old
        m['canonical-before.json']=v3.encode(parent)
        error='managed old web document exceeds public readback cap'
        # Standalone apply is denied before parsing. Exercise the unchanged
        # size check at its review/prepare entry points without mocking the gate.
        with self.assertRaisesRegex(ValueError,error):
            schema.parse(*packed(m,r))

        row=r['rows'][0]; generation=r['parent_pointer']['generation']
        approval={'version':1,'expected_generation':generation,'timestamp':r['timestamp'],
                  'rows':[{'id':row['id'],'new':row['new'],'expected_old_object':old['object']}]}
        out=io.BytesIO()
        with ZipFile(out,'w',ZIP_DEFLATED) as archive:
            archive.writestr('approval.json',v3.encode(approval))
            for name in ('0000/document.html','0000/document-manifest.json'):
                archive.writestr(name,m[name])
        blob=out.getvalue()
        hub=Mock(); hub.read_bytes.side_effect=[m['sidecar-before.gz'],m['pointer.json'],m['canonical-before.json']]
        legacy=Mock()
        with self.assertRaisesRegex(ValueError,error):
            prepare.prepare(blob,S(blob),hub,legacy,None)
        self.assertEqual([call.args[1] for call in hub.read_bytes.call_args_list],[prepare.SIDECAR,v3.POINTER,path])
        legacy.observe.assert_not_called()

    def test_exact_large_htm_exception_is_identity_bound(self):
        old = copy.deepcopy(plan.REVIEWED_LARGE_HTM_OLD)
        repo, path = old['key'].split('\0', 1)
        old.update(repo=repo, path=path, mode='document-stream', bucket=web.BUCKET)
        new = old | plan.REVIEWED_LARGE_HTM_NEW
        self.assertTrue(plan.reviewed_large_htm(old, new))
        plan.validate_managed_old(old, new=new)
        for kind, entry in (('old', old), ('new', new)):
            for field in ('key', 'source_revision', 'source_sha256', 'object', 'manifest', 'sha256', 'bytes'):
                value = entry[field]
                bad = entry | {field: value+1 if isinstance(value, int) else 'x'+value}
                with self.subTest(kind=kind, field=field):
                    pair = (bad, new) if kind=='old' else (old, bad)
                    self.assertFalse(plan.reviewed_large_htm(*pair))
        with self.assertRaisesRegex(ValueError, 'public readback cap'):
            plan.validate_managed_old(old, new=new | {'bytes': new['bytes']+1})
        with self.assertRaisesRegex(ValueError, 'public readback cap'):
            plan.validate_managed_old(old)

    def test_large_htm_public_readback_uses_separate_exact_lengths(self):
        from scripts import reader_web_hold_admission as admission

        _, members, fixture_review = fixture(1, 'htm', sizes=[10_231_436])
        row, = fixture_review['rows']
        old, new = row['old'], row['new']
        old['bytes'] = 10_296_371
        old_raw, new_raw = b'o'*old['bytes'], members['0000/document.html']
        old['sha256'] = S(old_raw)
        old_manifest, new_manifest = b'old manifest', members['0000/document-manifest.json']
        row['old_manifest_sha256'] = S(old_manifest)
        paths = {old['object']: old_raw, new['object']: new_raw,
                 old['manifest']: old_manifest, new['manifest']: new_manifest}
        generation = 'a'*64
        consumer = {'generation': generation, 'complete': True, 'consumers': {
            site: {'generation': generation, 'projection_verified': True} for site in ('hf', 'pages')}}
        pin = {admission.DIGEST_FIELD: 'b'*64}
        sealed = {'target_pointer': {'generation': generation}, 'rows': [row], **pin}
        publication = {'generation': generation, 'hold_admission': {'scope': admission.LARGE_HTM_SCOPE, **pin}}

        def serve(req):
            key = req.url.params.get('path') or req.url.path.split('/resolve/', 1)[1]
            return httpx.Response(200, content=paths[key])

        manifest_pins = {f'{kind}_manifest_sha256': row[f'{kind}_manifest_sha256'] for kind in ('old', 'new')}
        with (patch.object(plan, 'REVIEWED_LARGE_HTM_OLD', old),
              patch.object(plan, 'REVIEWED_LARGE_HTM_NEW', new),
              patch.object(plan, 'LARGE_HTM_MANIFEST_DIGESTS', manifest_pins),
              httpx.Client(transport=httpx.MockTransport(serve)) as client):
            self.assertEqual(live(sealed, consumer, publication, client)['old_and_new_verified'], 1)
            with self.assertRaisesRegex(ValueError, 'exceeds reviewed cap'):
                live(sealed, consumer, {'generation': generation}, client)
            for kind in ('old', 'new'):
                key = row[kind]['object']
                valid = paths[key]
                paths[key] += b'x'
                with self.subTest(kind=kind), self.assertRaisesRegex(ValueError, 'exceeds reviewed cap'):
                    live(sealed, consumer, publication, client)
                paths[key] = valid
            altered = row | {'old_manifest_sha256': 'c'*64}
            with self.assertRaisesRegex(ValueError, 'manifest digests differ'):
                live(sealed | {'rows': [altered]}, consumer, publication, client)

    def test_scope_and_extra_zip_member(self):
        pairs,m,r=fixture(4); bad=copy.deepcopy(r);bad['rows'][0]['new']['source_revision']='f'*40
        with self.assertRaisesRegex(ValueError,'exact same-source'):schema.parse(*packed(m,bad))
        bad=copy.deepcopy(r);bad['rows'][1]['id']=bad['rows'][0]['id']
        with self.assertRaises(ValueError):schema.parse(*packed(m,bad))
        with self.assertRaises(ValueError):schema.parse(*packed(m|{'../extra':b'x'},r))
        with self.assertRaises(ValueError):schema.parse(*packed(m|{'0000/document.html':b'(wrong)'},r))

    def test_gc_pin_reaches_old_and_new_without_a_catalog(self):
        pairs,m,r=fixture(8,'html'); st=MemoryStore(); root=r['retention']['path'];st.put(ASSETS,root,m['retention.json'])
        for pair in pairs:
            for row in pair:
                st.put(ASSETS,row['manifest'],{'kind':'web-document-stream','version':1,'path':'document.html'});st.put(ASSETS,row['object'],b'file')
        graph=gc.ReferenceGraph(st);self.assertTrue(gc.is_root(root,ASSETS))
        for b in gc.BUCKETS:graph.set_inventory(b,set(st.objects[b]))
        graph.process((ASSETS,root),json.loads(m['retention.json']))
        for pair in pairs:
            for row in pair:
                ref=ASSETS,row['manifest'];self.assertIn(ref,graph.references)
                graph.process(ref,json.loads(st.read_bytes(*ref)));self.assertIn((ASSETS,row['object']),graph.references)
        self.assertFalse(graph.blockers)

    def test_old_readback_uses_bucket_bytes_not_the_compatibility_alias(self):
        old='documents/web/html/'+'1'*64
        new='documents/web/html/'+'2'*64
        row={k:{'object':p+'/document.html','manifest':p+'/document-manifest.json','sha256':S(k.encode()),'bytes':3}
             for k,p in [('old',old),('new',new)]}
        row.update(old_manifest_sha256=S(b'm'),new_manifest_sha256=S(b'm'))
        def serve(req):
            if req.url.host=='huggingface.co':
                if req.url.path.endswith('/document-manifest.json'):
                    return httpx.Response(200,content=b'm')
                self.assertTrue(req.url.path.endswith('/'+row['old']['object']))
                return httpx.Response(200,content=b'old')
            self.assertEqual(req.url.host,'voiceofml-search.hf.space')
            self.assertEqual(req.url.params['path'],row['new']['object'])
            return httpx.Response(200,content=b'new')
        g='a'*64
        receipt={'generation':g,'complete':True,'consumers':{k:{'generation':g,'projection_verified':True} for k in ('hf','pages')}}
        sealed={'target_pointer':{'generation':g},'rows':[row]}
        with httpx.Client(transport=httpx.MockTransport(serve)) as client:
            self.assertEqual(live(sealed,receipt,{'generation':g},client)['old_and_new_verified'],1)
        for failed, message in (([502], None), ([502,503,504], httpx.HTTPStatusError),
                                ([404], httpx.HTTPStatusError), ([200], ValueError)):
            with self.subTest(failed=failed):
                attempts=iter(failed); seen=[]; waits=[]
                def transient(req):
                    if req.url.host!='voiceofml-search.hf.space':return serve(req)
                    status=next(attempts,None);seen.append(status)
                    return serve(req) if status is None else httpx.Response(status,content=b'bad')
                with httpx.Client(transport=httpx.MockTransport(transient)) as client:
                    if message is None:
                        self.assertEqual(live(sealed,receipt,{'generation':g},client,sleep=waits.append)['old_and_new_verified'],1)
                        self.assertEqual((seen,waits),([502,None],[1]))
                    else:
                        with self.assertRaises(message):live(sealed,receipt,{'generation':g},client,sleep=waits.append)
                        self.assertEqual((seen,waits),(failed,[1,2] if failed[0]==502 else []))

    def test_parallel_public_readback_is_bounded_and_checks_every_member(self):
        g='a'*64
        proof={'generation':g,'complete':True,'consumers':{k:{'generation':g,'projection_verified':True}
                                                               for k in ('hf','pages')}}
        rows=[]; expected={}
        for i in range(8):
            row={}
            for kind in ('old','new'):
                digest=S(f'{i}/{kind}'.encode())
                prefix=f'documents/web/html/{digest}'
                obj,manifest=prefix+'/document.html',prefix+'/document-manifest.json'
                body=f'{kind}{i}'.encode(); manifest_body=f'manifest{i}{kind}'.encode()
                row[kind]={'object':obj,'manifest':manifest,'bytes':len(body),'sha256':S(body)}
                row[kind+'_manifest_sha256']=S(manifest_body)
                expected[obj]=body; expected[manifest]=manifest_body
            rows.append(row)
        wave=Barrier(4, timeout=5); lock=Lock(); calls=Counter()
        def serve(req):
            key=req.url.params.get('path') or req.url.path.split('/resolve/',1)[1]
            with lock: calls[key]+=1
            if key in {r['old']['object'] for r in rows[:4]}:wave.wait()
            return httpx.Response(200,content=expected[key])
        scope={'target_pointer':{'generation':g},'rows':rows}
        with httpx.Client(transport=httpx.MockTransport(serve)) as client:
            self.assertEqual(live(scope,proof,{'generation':g},client,workers=4)['old_and_new_verified'],8)
            self.assertEqual(calls,Counter({key:1 for key in expected}))
            with self.assertRaisesRegex(ValueError,'concurrency'):
                live(scope,proof,{'generation':g},client,workers=5)
            calls.clear(); expected[rows[0]['old']['object']]=b'BAD!'
            with self.assertRaisesRegex(ValueError,'differs from sealed bytes'):
                live(scope,proof,{'generation':g},client,workers=4)
            self.assertTrue(all(r['old']['object'] not in calls for r in rows[4:]))

    def test_pages_gate_rejects_wrong_parent_and_attempt(self):
        c='a'*40; g='f'*64; ptr={'generation':g,'catalog':{'sha256':'1'*64}}
        state={'status':'completed','conclusion':'success'}
        receipt={'code_sha':c,'workflow_sha':c,'search_generation':'2'*64,'reader_generation':g,'reader_catalog_sha256':'1'*64,
                 'run_id':41,'run_attempt':1,'code_proof_run_id':41,'code_proof_run_attempt':1,'reader_refresh_id':None}
        run=dict(state,id=41,head_sha=c,run_attempt=1,head_branch='main',event='push',display_title='Deploy static content to Pages',path='.github/workflows/static.yml')
        jobs=[dict(state,id=i,name=k,head_sha=c,run_id=41,run_attempt=1,steps=[dict(state,name=n) for n in w])
              for i,(k,w) in enumerate((('prepare',PAGES_FULL_PREPARE),('deploy',PAGES_DEPLOY)),1)]
        routes={'/git/ref/heads/main':{'object':{'sha':c}},'/deployments':[{'id':9,'sha':c,'environment':'github-pages'}],
                '/deployments/9/statuses':[{'state':'success','environment':'github-pages','log_url':'https://github.com/vomebook/search/actions/runs/41/attempts/1'}],
                '/actions/runs/41/attempts/1':run,'/actions/runs/41/attempts/1/jobs':{'total_count':2,'jobs':jobs}}
        api=lambda path,params=None:(routes[path],False)
        public=lambda path:receipt if path.endswith('receipt.json') else {'version':1,'kind':'search-snapshot-local','generation':'2'*64}
        proof=pages.verify(api,public,ptr);self.assertEqual(proof['full_attempt'],1)
        self.assertEqual(pages.verify(api,public,ptr,proof,expected_receipt=receipt.copy()),proof)
        with self.assertRaisesRegex(ValueError,'did not observe the exact release receipt'):
            pages.verify(api,public,ptr,proof,expected_receipt=receipt|{'version':True})
        reads=iter((receipt,receipt|{'version':True}))
        def changing_public(path):
            return next(reads) if path.endswith('receipt.json') else public(path)
        with self.assertRaisesRegex(ValueError,'Pages receipt or Search data changed'):
            pages.verify(api,changing_public,ptr,proof,expected_receipt=receipt.copy())
        with self.assertRaises(ValueError):pages.verify(api,public,ptr,proof|{'full_run':12})
        with self.assertRaises(ValueError):pages.verify(api,public,ptr|{'generation':'0'*64})
        receipt['code_proof_run_attempt']=2
        with self.assertRaisesRegex(ValueError,'first-attempt'):pages.verify(api,public,ptr)


class FakeEffectivePages:
    ref = '/git/ref/heads/main'
    attempt = '/actions/runs/41/attempts/1'
    receipt_path = 'data/pages_release_receipt.json'
    manifest_path = 'data/generation-manifest.json'
    code, search, reader, catalog, operation = 'a'*40, 'b'*64, 'c'*64, 'd'*64, 'e'*32
    actions = 'https://github.com/vomebook/search/actions/runs/41'
    passed = {'status': 'completed', 'conclusion': 'success'}

    def __init__(self, *, refresh=False, event='push', title=None):
        self.routes, self.calls = {}, []
        self.pointer = {'generation': self.reader, 'catalog': {'sha256': self.catalog}}
        self.receipt = dict(version=1, code_sha=self.code, workflow_sha=self.code, run_id=41, run_attempt=1,
                            event='workflow_dispatch' if refresh else event, reader_refresh_id=self.operation if refresh else None,
                            search_generation=self.search, reader_generation=self.reader, reader_catalog_sha256=self.catalog,
                            code_proof_run_id=40 if refresh else 41, code_proof_run_attempt=1)
        self.manifest = {'version': 1, 'kind': 'search-snapshot-local', 'generation': self.search}
        self.run, self.prepare, self.deploy = self.add_run(41, self.receipt['event'], refresh, title)
        if refresh:
            self.full, self.full_prepare, self.full_deploy = self.add_run(40, 'push')
        self.deployments = [dict(id=90, sha=self.code, environment='github-pages')]
        self.status = dict(id=800, state='success', environment='github-pages', log_url=self.actions + '/job/4102',
                           target_url=self.actions + '?attempt=1', deployment_url=pages.API + '/deployments/90')
        self.routes.update({self.ref: (dict(ref='refs/heads/main', object={'sha': self.code, 'type': 'commit'}), False),
                            '/deployments': (self.deployments, False), '/deployments/90/statuses': ([self.status], False)})

    def add_run(self, rid, event, refresh=False, title=None):
        run = dict(self.passed, id=rid, run_attempt=1, event=event, head_sha=self.code, head_branch='main',
                   path='.github/workflows/static.yml@refs/heads/main' if rid == 41 else '.github/workflows/static.yml',
                   repository={'full_name': 'vomebook/search'}, head_repository={'full_name': 'vomebook/search'},
                   display_title=title or ('reader-refresh/' + self.operation if refresh else 'Deploy static content to Pages'))
        path = f'/actions/runs/{rid}'
        self.routes[path] = self.routes[path + '/attempts/1'] = run, False
        jobs = []
        prepare = PAGES_REFRESH_PREPARE if refresh else PAGES_FULL_PREPARE
        for i, (name, phases) in enumerate((('prepare', prepare), ('deploy', PAGES_DEPLOY)), 1):
            # Jobs have run IDs and attempt numbers, not nested run repositories.
            job = dict(self.passed, id=rid*100+i, name=name, run_id=rid, run_attempt=1, head_sha=self.code,
                       steps=numbered_steps(phases))
            self.routes[f'/actions/jobs/{job["id"]}'] = copy.deepcopy(job), False
            jobs.append(job)
        self.routes[path + '/attempts/1/jobs'] = {'total_count': 2, 'jobs': jobs}, False
        return run, *jobs

    def add_operator_steps(self, conclusion='success'):
        steps = self.prepare['steps']
        steps[1:1] = [dict(name=name, number=n, status='completed', conclusion=conclusion)
                      for n, name in enumerate(PAGES_OPERATOR, steps[0]['number'] + 1)]

    def api(self, path, params=None):
        self.calls.append((path, params))
        return copy.deepcopy(self.routes[path])

    def public(self, path):
        return copy.deepcopy({self.receipt_path: self.receipt, self.manifest_path: self.manifest}[path])

    def prove(self, **opts):
        return pages.verify(self.api, self.public, self.pointer, standalone=True, **opts)


class StandaloneEffectivePagesTests(unittest.TestCase):
    def test_push_search_and_six_field_refresh_keep_the_same_proof_shape(self):
        for fixture in (FakeEffectivePages(), FakeEffectivePages(event='workflow_dispatch', title='search-transition/' + 'a'*32),
                        FakeEffectivePages(refresh=True)):
            with self.subTest(event=fixture.receipt['event'], title=fixture.run['display_title']):
                if fixture.receipt['reader_refresh_id']:
                    fixture.add_operator_steps(conclusion='skipped')  # Legacy request on the newer workflow.
                self.assertEqual(fixture.prove(expected_receipt=fixture.receipt), {
                    'code_sha': fixture.code, 'search_generation': fixture.search, 'reader_generation': fixture.reader,
                    'catalog_sha256': fixture.catalog, 'release_run': 41, 'release_attempt': 1,
                    'full_run': fixture.receipt['code_proof_run_id'], 'full_attempt': 1, 'deployment': 90, 'deploy_job': 4102})
        self.assertEqual(FakeEffectivePages(refresh=True).prove()['full_run'], 40)  # Before operator steps existed.
        f = FakeEffectivePages()
        del f.receipt['reader_refresh_id']
        del f.routes['/actions/jobs/4102'][0]['steps']  # Association is separate from step evidence in the attempt inventory.
        self.assertEqual(f.prove()['release_run'], 41)

    def test_receipt_full_proof_does_not_use_the_receiptless_legacy_layout(self):
        # Search's pre-cutover bootstrap used source-checks and a single deploy job.
        legacy_deploy = ('Check content-addressed PDF opening', 'Verify tested artifact fingerprint',
                         'Upload artifact', 'Wait for the uploaded Pages artifact',
                         'Require exact Reader matrix and current source before deployment', 'Deploy to GitHub Pages')
        for refresh in (False, True):
            f = FakeEffectivePages(refresh=refresh)
            source, deploy = (f.full_prepare, f.full_deploy) if refresh else (f.prepare, f.deploy)
            source.update(name='source-checks', steps=numbered_steps(PAGES_FULL_PREPARE[:1]))
            deploy['steps'] = numbered_steps(legacy_deploy)
            with self.subTest(refresh=refresh), self.assertRaisesRegex(ValueError, 'exact Pages run or job inventory'):
                f.prove()

    def test_admitted_run_needs_both_successful_operator_steps_on_prepare(self):
        f = FakeEffectivePages(refresh=True)
        with self.assertRaisesRegex(ValueError, 'required Pages source/promotion step'):
            f.prove(admitted_run_id=41)
        f.add_operator_steps()
        self.assertEqual(f.prove(admitted_run_id=41)['release_run'], 41)
        for bad in (42, True, 41.0, '41'):
            with self.subTest(admitted=bad), self.assertRaisesRegex(ValueError, 'admitted'):
                f.prove(admitted_run_id=bad)
        with self.assertRaisesRegex(ValueError, 'not the admitted Reader refresh'):
            FakeEffectivePages().prove(admitted_run_id=41)
        wait = f.prepare['steps'].pop(2)
        f.deploy['steps'].append(wait | {'number': 31})
        with self.assertRaisesRegex(ValueError, 'required Pages source/promotion step'):
            f.prove(admitted_run_id=41)
        f.prepare['steps'].append(wait | {'conclusion': 'skipped'})
        with self.assertRaisesRegex(ValueError, 'required Pages source/promotion step'):
            f.prove(admitted_run_id=41)
        f.prepare['steps'].append(wait | {'number': 31})  # A failed/skipped duplicate cannot disappear from the proof.
        with self.assertRaisesRegex(ValueError, 'required Pages source/promotion step'):
            f.prove(admitted_run_id=41)

    def test_receipt_and_expected_proof_require_typed_pins(self):
        for key, bad in (('version', True), ('run_id', 41.0), ('run_attempt', True), ('code_proof_run_id', '41'),
                         ('code_proof_run_attempt', 1.0), ('search_generation', 'x'*64), ('event', None),
                         ('workflow_sha', '9'*40), ('reader_generation', 'f'*64), ('reader_refresh_id', '')):
            f = FakeEffectivePages()
            f.receipt[key] = bad
            with self.subTest(key=key), self.assertRaises(ValueError):
                f.prove()
        f = FakeEffectivePages()
        proof = f.prove()
        self.assertEqual(f.prove(expected=proof), proof)
        for key, bad in (('release_run', 41.0), ('release_attempt', True), ('deploy_job', 4102.0)):
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, 'proof changed from review'):
                f.prove(expected=proof | {key: bad})

    def test_refresh_needs_matching_event_title_and_distinct_full_first_attempt(self):
        for key, value in (('event', 'push'), ('run_attempt', 2), ('reader_refresh_id', '0'*32),
                           ('reader_refresh_id', 'f'*32), ('code_proof_run_id', 41)):
            f = FakeEffectivePages(refresh=True)
            f.receipt[key] = value
            with self.subTest(key=key, value=value), self.assertRaisesRegex(ValueError, 'refresh identity'):
                f.prove()
        f = FakeEffectivePages(refresh=True)
        f.receipt['code_proof_run_attempt'] = 2
        with self.assertRaisesRegex(ValueError, 'first-attempt full code proof'):
            f.prove()
        f.receipt['code_proof_run_attempt'] = 1
        f.full['display_title'] = f.run['display_title']
        with self.assertRaisesRegex(ValueError, 'full proof is a refresh'):
            f.prove()

    def test_run_and_job_inventory_bind_scope_and_all_typed_ids(self):
        for key, value in (('id', 41.0), ('run_attempt', True), ('head_sha', 'e'*40), ('head_branch', 'other'),
                           ('path', '.github/workflows/static.yml@refs/heads/other'), ('path', '.github/workflows/other.yml'),
                           ('repository', {'full_name': 'other/search'}), ('head_repository', None), ('conclusion', 'failure')):
            f = FakeEffectivePages()
            f.run[key] = value
            with self.subTest(run=key, value=value), self.assertRaisesRegex(ValueError, 'exact Pages run or job inventory'):
                f.prove()
        for key, value in (('id', True), ('id', 4102), ('id', 4101.0), ('run_id', 41.0), ('run_attempt', True),
                           ('head_sha', '8'*40), ('name', 'deploy'), ('conclusion', 'failure')):
            f = FakeEffectivePages()
            f.prepare[key] = value
            with self.subTest(job=key, value=value), self.assertRaisesRegex(ValueError, 'exact (Pages run|job)'):
                f.prove()
        f = FakeEffectivePages()
        f.prepare.update(name='deploy', conclusion='failure')
        with self.assertRaisesRegex(ValueError, 'job inventory'):
            f.prove()
        f = FakeEffectivePages(refresh=True)
        f.full_prepare['id'] = f.prepare['id']
        with self.assertRaisesRegex(ValueError, 'exact Pages run or job inventory'):
            f.prove()

    def test_required_steps_are_unique_even_with_failed_duplicates(self):
        for refresh, use in ((False, 'prepare'), (False, 'deploy'), (True, 'full_prepare')):
            for conclusion in ('success', 'failure', 'skipped'):
                f = FakeEffectivePages(refresh=refresh)
                steps = getattr(f, use)['steps']
                steps.append(steps[0] | {'number': 79, 'conclusion': conclusion})
                with self.subTest(job=use, conclusion=conclusion), self.assertRaisesRegex(ValueError, 'required Pages .*step'):
                    f.prove()

    def test_required_step_numbers_are_present_distinct_positive_ints(self):
        f = FakeEffectivePages()
        first, second, *_ = f.prepare['steps']
        del first['number']
        with self.assertRaisesRegex(ValueError, 'required Pages .*step'):
            f.prove()
        for number in (None, True, 3.0, 0, -1, '3', second['number']):
            first['number'] = number
            with self.subTest(number=number), self.assertRaisesRegex(ValueError, 'required Pages .*step'):
                f.prove()

    def test_required_step_order_uses_numbers_not_rest_array_order(self):
        for mode, name in (('full', 'prepare'), ('full', 'deploy'), ('refresh', 'prepare'),
                           ('refresh', 'full_prepare'), ('managed', 'prepare')):
            f = FakeEffectivePages(refresh=mode != 'full')
            admitted = 41 if mode == 'managed' else None
            if admitted is not None:
                f.add_operator_steps()
            job = getattr(f, name)
            steps = job['steps']
            with self.subTest(mode=mode, job=name, order='shuffled rows'):
                job['steps'] = [*reversed(steps), {'name': 'Set up job'}]
                self.assertEqual(f.prove(admitted_run_id=admitted)['release_run'], 41)
            job['steps'] = steps
            # Keep the names in YAML order in the array but reverse each pair's chronology.
            for early, late in zip(steps, steps[1:]):
                lo, hi = early['number'], late['number']
                early['number'], late['number'] = hi, lo
                with self.subTest(mode=mode, job=name, early=early['name']), self.assertRaisesRegex(
                        ValueError, 'required Pages .*step'):
                    f.prove(admitted_run_id=admitted)
                early['number'], late['number'] = lo, hi

    def test_shuffled_required_steps_still_need_completed_success(self):
        f = FakeEffectivePages(refresh=True)
        f.add_operator_steps()
        steps = f.prepare['steps']
        wait = steps[2]
        steps.reverse()
        self.assertEqual(f.prove(admitted_run_id=41)['release_run'], 41)
        for status, conclusion in (('completed', 'failure'), ('completed', 'skipped'), ('in_progress', 'success')):
            wait.update(status=status, conclusion=conclusion)
            with self.subTest(status=status, conclusion=conclusion), self.assertRaisesRegex(ValueError, 'required Pages .*step'):
                f.prove(admitted_run_id=41)

    def test_complete_detail_and_job_evidence_is_required(self):
        for path in (FakeEffectivePages.ref, FakeEffectivePages.attempt, FakeEffectivePages.attempt + '/jobs',
                     '/actions/jobs/4102', '/deployments/90/statuses', '/actions/runs/40/attempts/1/jobs'):
            f = FakeEffectivePages(refresh=True)
            f.routes[path] = f.routes[path][0], True
            with self.subTest(path=path), self.assertRaises(ValueError):
                f.prove()
        for count in (2.0, True, 3, 0):
            f = FakeEffectivePages()
            f.routes[f.attempt + '/jobs'][0]['total_count'] = count
            with self.subTest(count=count), self.assertRaisesRegex(ValueError, 'job inventory'):
                f.prove()

    def test_deployment_requires_one_unambiguous_attempt_and_the_exact_deploy_job(self):
        for url in ('/attempts/2', '/job/4101', '/attempts/1?attempt=2', '/job/4102?attempt=2'):
            f = FakeEffectivePages()
            f.status['target_url'] = f.actions + url
            with self.subTest(url=url), self.assertRaisesRegex(ValueError, 'run/attempt association'):
                f.prove()
        for url in ('https://github.com/other/search/actions/runs/41', 'https://github.com/vomebook/search/actions/runs/42'):
            f = FakeEffectivePages()
            f.status['target_url'] = url
            with self.subTest(url=url), self.assertRaisesRegex(ValueError, '(Actions URL|run/attempt association)'):
                f.prove()
        for key, value in (('id', 4102.0), ('run_id', 41.0), ('run_attempt', True), ('name', 'prepare'),
                           ('conclusion', 'failure'), ('head_sha', 'e'*40)):
            f = FakeEffectivePages()
            f.routes['/actions/jobs/4102'][0][key] = value
            with self.subTest(job=key), self.assertRaisesRegex(ValueError, 'deploy job association'):
                f.prove()
        f = FakeEffectivePages()
        f.deploy['id'] = 4103
        with self.assertRaisesRegex(ValueError, 'effective deployment job mismatch'):
            f.prove()

    def test_plain_run_url_requires_the_exact_latest_first_attempt(self):
        f = FakeEffectivePages()
        f.status.update(log_url=f.actions, target_url=pages.SITE)
        self.assertEqual(f.prove()['release_attempt'], 1)
        for drift in ({'id': 42}, {'run_attempt': 2}, {'run_attempt': True}, {'conclusion': 'cancelled'},
                      {'path': '.github/workflows/static.yml@refs/heads/other'}, {'repository': {'full_name': 'wrong/repo'}}):
            f.routes['/actions/runs/41'] = f.run | drift, False
            with self.subTest(drift=drift), self.assertRaisesRegex(ValueError, 'plain Pages run URL'):
                f.prove()
        f.routes['/actions/runs/41'] = f.run, True
        with self.assertRaisesRegex(ValueError, 'incomplete Pages identity evidence'):
            f.prove()
        f.routes['/actions/runs/41'] = f.run | {'run_attempt': 2}, False
        f.status['log_url'] += '/attempts/1'  # An explicit attempt link needs no inference from the latest run.
        self.assertEqual(f.prove()['release_attempt'], 1)

    def test_only_complete_failed_newer_history_can_be_skipped(self):
        f = FakeEffectivePages()
        f.deployments.insert(0, f.deployments[0] | {'id': 91})
        path = '/deployments/91/statuses'
        failed = f.status | {'id': 801, 'state': 'failure', 'deployment_url': pages.API + '/deployments/91'}
        f.routes[path] = [failed], False
        self.assertEqual(f.prove()['deployment'], 90)
        for statuses, more in (([failed], True), ([], False), ([failed | {'state': 'in_progress'}], False),
                               ([failed, failed | {'state': 'success', 'id': 802}], False)):
            f.routes[path] = statuses, more
            with self.subTest(statuses=statuses, more=more), self.assertRaisesRegex(ValueError, 'Pages .*deployment'):
                f.prove()
        f.routes[path] = [failed], False
        reviewed = f.prove()
        f.routes[path] = [failed | {'state': 'success'}], False
        with self.assertRaisesRegex(ValueError, 'proof changed from review'):
            f.prove(expected=reviewed)  # Never fall back to the requested older deployment.

    def test_deployment_history_may_have_an_older_tail_after_the_effective_release(self):
        f = FakeEffectivePages()
        f.routes['/deployments'] = f.deployments, True
        self.assertEqual(f.prove()['deployment'], 90)
        self.assertEqual([params['page'] for path, params in f.calls if path == '/deployments'], [1, 1])

    def test_deployment_and_status_ids_must_not_conflict(self):
        for key, value in (('id', False), ('id', -90), ('id', 90.0), ('environment', 'other'), ('sha', '0'*40)):
            f = FakeEffectivePages()
            f.deployments[0][key] = value
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, 'invalid or duplicate .* deployment identity'):
                f.prove()
        f = FakeEffectivePages()
        f.deployments.append(f.deployments[0].copy())
        with self.assertRaisesRegex(ValueError, 'duplicate .* deployment identity'):
            f.prove()
        for key, value in (('id', True), ('deployment_url', pages.API + '/deployments/91'), ('environment', 'other')):
            f = FakeEffectivePages()
            f.status[key] = value
            with self.subTest(status=key), self.assertRaisesRegex(ValueError, 'Pages .* deployment|Pages deployment'):
                f.prove()
        f = FakeEffectivePages()
        f.routes['/deployments/90/statuses'][0].append(f.status | {'state': 'failure'})
        with self.assertRaisesRegex(ValueError, 'invalid Pages deployment status ID'):
            f.prove()

    def test_historical_waiting_deployment_status_is_accepted_before_the_success(self):
        f = FakeEffectivePages()
        f.routes['/deployments/90/statuses'] = ([f.status, f.status | {'id': 801, 'state': 'waiting'}], False)
        self.assertEqual(f.prove()['deployment'], 90)

    def test_observations_reject_ref_effective_deployment_and_public_movement(self):
        for change in ('ref', 'deployment', 'status', 'receipt', 'manifest_version', 'manifest_generation', 'event'):
            f = FakeEffectivePages()

            def public(path):
                if path == f.manifest_path:
                    if change == 'ref':
                        f.routes[f.ref][0]['object']['sha'] = '8'*40
                    if change == 'deployment':
                        f.deployments[0]['id'] = 91
                        f.routes['/deployments/91/statuses'] = [f.status | {'deployment_url': pages.API + '/deployments/91'}], False
                    if change == 'status':
                        f.status['id'] += 1
                    if change == 'receipt':
                        f.receipt['run_attempt'] = True
                return f.public(path)

            if change == 'manifest_version':
                f.manifest['version'] = True
            if change == 'manifest_generation':
                f.manifest['generation'] = '8'*64
            if change == 'event':
                f.run['event'] = 'workflow_dispatch'
            with self.subTest(change=change), self.assertRaises(ValueError):
                pages.verify(f.api, public, f.pointer, standalone=True)

    def test_current_proves_only_complete_public_responses(self):
        for route in (None, FakeEffectivePages.receipt_path, FakeEffectivePages.manifest_path):
            f = FakeEffectivePages()

            def serve(req):
                if req.url.host == 'api.github.com':
                    body, more = f.api(req.url.path.removeprefix('/repos/vomebook/search'), req.url.params)
                else:
                    path = req.url.path.removeprefix('/search/')
                    body, more = f.public(path), path == route
                headers = {'Link': '<https://example.invalid/page2>; rel="next"'} if more else {}
                return httpx.Response(200, json=body, headers=headers)

            client = httpx.Client
            with (self.subTest(route=route), patch.object(pages, 'token', return_value='synthetic-read'),
                  patch.object(pages.httpx, 'Client', side_effect=lambda **opts: client(transport=httpx.MockTransport(serve), **opts))):
                if route is None:
                    self.assertEqual(pages.current(f.pointer, standalone=True)['release_run'], 41)
                else:
                    with self.assertRaisesRegex(ValueError, 'incomplete public Pages evidence'):
                        pages.current(f.pointer, standalone=True)


class ManagedPagesReadTests(unittest.TestCase):
    def test_standalone_token_never_falls_back_to_legacy(self):
        with patch.dict(os.environ, {'READER_PAGES_DISPATCH_TOKEN': 'legacy',
                                     'READER_WEB_PAGES_PROOF_TOKEN': 'legacy'}, clear=True):
            self.assertEqual(pages.token(), 'legacy')
            with self.assertRaisesRegex(ValueError, 'standalone Pages read credential is required'):
                pages.token(standalone=True)
            os.environ['READER_WEB_PAGES_READ_TOKEN'] = 'independent'
            self.assertEqual(pages.token(standalone=True), 'independent')
            self.assertEqual(pages.token(), 'legacy')
        with patch.dict(os.environ, {'READER_WEB_PAGES_READ_TOKEN': 'independent'}, clear=True):
            self.assertEqual(pages.token(standalone=True), 'independent')
            with self.assertRaisesRegex(ValueError, 'dedicated Pages proof credential is required'):
                pages.token()

    def test_standalone_rejects_an_exact_alias_for_either_legacy_token(self):
        for name in ('READER_PAGES_DISPATCH_TOKEN', 'READER_WEB_PAGES_PROOF_TOKEN'):
            with self.subTest(name=name), patch.dict(os.environ, {
                    'READER_WEB_PAGES_READ_TOKEN': 'synthetic-alias', name: 'synthetic-alias'}, clear=True):
                with self.assertRaisesRegex(ValueError, 'aliases a legacy Pages credential') as err:
                    pages.token(standalone=True)
                self.assertNotIn('synthetic-alias', str(err.exception))

    def test_malformed_standalone_credential_fails_before_client_creation(self):
        with (patch.dict(os.environ, {'READER_WEB_PAGES_READ_TOKEN': 'malformed\nexample'}, clear=True),
              patch.object(pages.httpx, 'Client') as client,
              self.assertRaisesRegex(ValueError, '^invalid standalone Pages read credential$')):
            pages.current({}, standalone=True)
        client.assert_not_called()

    def test_standalone_proof_uses_separate_hardened_clients(self):
        public = []
        github = []

        def response(req, host, seen):
            self.assertEqual((req.method, req.url.scheme, req.url.host), ('GET', 'https', host))
            self.assertEqual(req.headers['Accept-Encoding'], 'identity')
            self.assertEqual(req.headers['Cache-Control'], 'no-cache')
            self.assertEqual(req.extensions['timeout'], dict.fromkeys(('connect', 'read', 'write', 'pool'), 18))
            seen.append(req)
            return httpx.Response(200, json={}, headers={'Set-Cookie': 'test=public'})

        transports = iter((httpx.MockTransport(lambda req: response(req, 'vomebook.github.io', public)),
                           httpx.MockTransport(lambda req: response(req, 'api.github.com', github))))
        client = httpx.Client
        ptr, proof, receipt = {}, {'code_sha': 'a'*40}, {}

        def verify(api, pub, pointer, expected, *, expected_receipt, standalone, admitted_run_id):
            self.assertEqual((pointer, expected, expected_receipt), (ptr, proof, receipt))
            self.assertIs(standalone, True)
            self.assertEqual(admitted_run_id, 41)
            self.assertEqual(pub('data/pages_release_receipt.json'), {})
            self.assertEqual(api('/git/ref/heads/main'), ({}, False))
            self.assertEqual(pub('data/pages_release_receipt.json'), {})
            return proof

        with (patch.dict(os.environ, {'READER_WEB_PAGES_READ_TOKEN': 'only-read'}, clear=True),
              patch.object(pages, 'verify', side_effect=verify),
              patch.object(pages.httpx, 'Client', side_effect=lambda **opts: client(transport=next(transports), **opts)) as new_client):
            self.assertIs(pages.current(ptr, expected=proof, expected_receipt=receipt, standalone=True, admitted_run_id=41), proof)
        self.assertEqual(new_client.call_count, 2)
        for created in new_client.call_args_list:
            self.assertIs(created.kwargs['trust_env'], False)
            self.assertIs(created.kwargs['follow_redirects'], False)
        self.assertEqual(len(public), 2)
        self.assertNotEqual(public[0].url.params['reader_check'], public[1].url.params['reader_check'])
        for req in public:
            for credential in ('Authorization', 'Proxy-Authorization', 'Cookie'):
                self.assertNotIn(credential, req.headers)
        self.assertEqual([r.headers['Authorization'] for r in github], ['Bearer only-read'])

    def test_standalone_transport_rejects_duplicate_fields(self):
        def serve(req):
            return httpx.Response(200, content=b'{"id":true,"id":1}')

        with (httpx.Client(transport=httpx.MockTransport(serve)) as client,
              self.assertRaisesRegex(ValueError, 'duplicate JSON field')):
            pages.get(client, pages.SITE, standalone=True)

    def test_standalone_read_rejects_redirect_compression_and_oversize(self):
        for status, headers, body, error in (
                (302, {'Location': 'https://example.invalid/'}, b'', 'unexpected Pages evidence response'),
                (206, {}, b'{}', 'unexpected Pages evidence response'),
                (200, {'Content-Encoding': 'gzip'}, b'{}', 'unexpected Pages evidence response'),
                (200, {}, b'x'*(2*1024**2+1), 'Pages evidence exceeds size cap')):
            serve = Mock(side_effect=lambda _: httpx.Response(status, headers=headers, stream=httpx.ByteStream(body)))
            with (self.subTest(status=status, headers=headers),
                  httpx.Client(transport=httpx.MockTransport(serve), follow_redirects=True) as client,
                  self.assertRaisesRegex(ValueError, error)):
                pages.get(client, pages.SITE, standalone=True)
            serve.assert_called_once()


class ManagedPagesInventoryTests(unittest.TestCase):
    states = ('requested', 'queued', 'pending', 'waiting', 'in_progress')
    row = {'id': 41, 'run_attempt': 1, 'status': 'pending', 'conclusion': None, 'event': 'workflow_dispatch',
           'path': '.github/workflows/static.yml@refs/heads/main', 'head_branch': 'main',
           'repository': {'full_name': 'vomebook/search'}, 'head_repository': {'full_name': 'vomebook/search'}}

    def setUp(self):
        self.observations = {}
        self.session = object()
        self.get_json = self.enterContext(patch('scripts.reader_pages_release.get_json', side_effect=self.list_runs))

    def list_runs(self, session, path, *, params):
        return self.observations.get(params['status'], ({'total_count': 0, 'workflow_runs': []}, False))

    def set_listing(self, state, *rows, more=False, **overrides):
        self.observations[state] = ({'total_count': len(rows), 'workflow_runs': list(rows)} | overrides, more)

    def test_only_the_explicit_admitted_id_can_still_be_active(self):
        pages.assert_no_competing_deploy(self.session, None)
        self.assertEqual(self.get_json.call_args_list, [
            call(self.session, '/actions/workflows/static.yml/runs', params={'status': state, 'per_page': 100})
            for state in self.states])
        self.set_listing('pending', self.row)
        pages.assert_no_competing_deploy(self.session, 41)
        with self.assertRaisesRegex(ValueError, 'competing Pages static workflow run'):
            pages.assert_no_competing_deploy(self.session, None)

    def test_any_other_active_run_competes_across_branches_and_events(self):
        for state in self.states:
            self.set_listing(state, self.row | {'status': state, 'id': 42, 'event': 'push', 'head_branch': 'other',
                                               'path': '.github/workflows/static.yml@refs/heads/other'})
            with self.subTest(state=state), self.assertRaisesRegex(ValueError, 'competing Pages static workflow run'):
                pages.assert_no_competing_deploy(self.session, 41)
            self.observations.clear()

    def test_truncated_or_invalid_inventory_never_proves_absence(self):
        for overrides in ({'more': True}, {'total_count': 2}, {'total_count': True}, {'total_count': 1.0},
                          {'total_count': None}, {'workflow_runs': {}}):
            with self.subTest(overrides=overrides), self.assertRaisesRegex(ValueError, 'incomplete .* inventory'):
                self.set_listing('pending', self.row, **overrides)
                pages.assert_no_competing_deploy(self.session, 41)
        self.set_listing('pending', *[self.row | {'id': n} for n in range(1, 102)])
        with self.assertRaisesRegex(ValueError, 'incomplete .* inventory'):
            pages.assert_no_competing_deploy(self.session, 41)

    def test_run_ids_must_be_strict_positive_and_unique(self):
        for rows in ((self.row, self.row), *[(self.row | {'id': bad},) for bad in (True, 0, -1, '41', 41.0)]):
            with self.subTest(rows=rows), self.assertRaisesRegex(ValueError, 'invalid .* run identity'):
                self.set_listing('pending', *rows)
                pages.assert_no_competing_deploy(self.session, 41)
        self.get_json.reset_mock()
        for bad in (True, 0, -1, '41', 41.0):
            with self.subTest(admitted=bad), self.assertRaisesRegex(ValueError, 'invalid admitted Pages run ID'):
                pages.assert_no_competing_deploy(self.session, bad)
        self.get_json.assert_not_called()

    def test_a_rerun_does_not_inherit_the_admitted_id_exemption(self):
        for attempt in (2, True, None):
            with self.subTest(attempt=attempt), self.assertRaisesRegex(ValueError, 'not the exact first attempt'):
                self.set_listing('pending', self.row | {'run_attempt': attempt})
                pages.assert_no_competing_deploy(self.session, 41)

    def test_a_wrong_status_or_workflow_is_not_safe_to_exempt(self):
        for change in ({'status': 'completed'}, {'path': '.github/workflows/other.yml'},
                       {'path': '.github/workflows/static.yml@refs/heads/other'}, {'head_branch': 'other'},
                       {'event': 'push'}, {'repository': {'full_name': 'other/search'}}, {'head_repository': None},
                       {'conclusion': 'failure'}):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, 'unexpected .*run in Pages static workflow'):
                self.set_listing('pending', self.row | change)
                pages.assert_no_competing_deploy(self.session, 41)
        self.set_listing('pending', {k: v for k, v in self.row.items() if k != 'conclusion'})
        with self.assertRaisesRegex(ValueError, 'unexpected admitted run'):
            pages.assert_no_competing_deploy(self.session, 41)

    def test_admitted_run_seen_in_two_states_does_not_prove_a_stable_inventory(self):
        self.set_overlap()
        guard, validate = Mock(), Mock()
        for options in ({}, {'validate_admitted': validate, 'before_read': guard}):
            with self.subTest(options=bool(options)), self.assertRaisesRegex(ValueError, 'unresolved admitted run overlap'):
                pages.assert_no_competing_deploy(self.session, 41, **options)
        self.assertEqual(self.get_json.call_count, 15)  # 5 without and 10 with resample allowed.
        self.assertEqual(guard.call_count, 12)

    def set_overlap(self):
        row = self.row | {'created_at': '2026-12-07T17:00:00Z'}
        self.set_listing('pending', row)
        self.set_listing('in_progress', row | {'status': 'in_progress'})

    def test_fully_validated_overlap_can_only_resample_once_and_within_budget(self):
        validate = Mock()
        for expired in (False, True):
            with self.subTest(expired=expired):
                self.set_overlap()
                self.get_json.reset_mock()
                validate.reset_mock()

                def before_read():
                    if self.get_json.call_count >= 5:
                        if expired:
                            raise TimeoutError('no lease left')
                        self.observations.pop('pending', None)

                opts = dict(validate_admitted=validate, before_read=before_read)
                if expired:
                    with self.assertRaisesRegex(TimeoutError, 'no lease left'):
                        pages.assert_no_competing_deploy(self.session, 41, **opts)
                else:
                    pages.assert_no_competing_deploy(self.session, 41, **opts)
                count = 1 if expired else 2
                self.assertEqual(self.get_json.call_count, count * 5)
                self.assertEqual(validate.call_count, count + 1)

    def test_overlap_does_not_retry_other_ids_or_bad_metadata(self):
        for state, made, error in (
                ('pending', lambda row: ([row, row], {}), 'invalid .* run identity'),
                ('pending', lambda row: ([row], {'more': True}), 'incomplete .* inventory'),
                ('pending', lambda row: ([row | {'id': 42}], {}), 'competing Pages'),
                ('waiting', lambda row: ([row], {}), 'unexpected run'),
                ('in_progress', lambda row: ([row | {'created_at': '2026-12-07T17:00:01Z'}], {}), 'unresolved admitted run overlap')):
            with self.subTest(state=state, error=error):
                self.set_overlap()
                self.get_json.reset_mock()
                status = 'pending' if state == 'waiting' else state
                rows, overrides = made(self.row | {'status': status, 'created_at': '2026-12-07T17:00:00Z'})
                self.set_listing(state, *rows, **overrides)
                with self.assertRaisesRegex(ValueError, error):
                    pages.assert_no_competing_deploy(self.session, 41, validate_admitted=Mock(), before_read=Mock())
                self.assertLessEqual(self.get_json.call_count, 5)
                self.observations.clear()

    def test_second_sample_revalidates_all_states_and_rejects_competitor(self):
        self.set_overlap()

        def before_read():
            if self.get_json.call_count == 5:
                self.set_listing('requested', self.row | {'id': 42, 'status': 'requested'})

        with self.assertRaisesRegex(ValueError, 'competing Pages'):
            pages.assert_no_competing_deploy(self.session, 41, validate_admitted=Mock(), before_read=before_read)
        self.assertEqual(self.get_json.call_count, 6)
