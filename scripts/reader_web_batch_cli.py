"""Digest-addressed central preflight, apply and public acceptance for reviewed ten web routes."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
import os
from pathlib import Path
import time
from urllib.parse import urlencode

import httpx
from . import publish_reader_v3 as v3, reader_web_batch_publish as publish, reader_web_batch_review as review
from .reader_web_managed_authority import reject_standalone_publication, require_selected_artifact_contract
from .reader_web_batch_plan import MAX_PUBLIC_WEB_BYTES, reviewed_large_htm, validate_large_htm_manifests
from .reader_image_history_publish_s3 import LegacyRoots
from .reader_image_history_store import S3ClaimStore
from .reader_page_cas import ConditionalPageStore
from .reader_stream_checkpoint_cas import ConditionalCheckpointStore
from .reader_web_exact_plan import _is_sha, _json as strict_json

PUBLIC_WEB_READERS = 4


def bounded_web_reads(check, rows, workers):
    if type(workers) is not int or not 1 <= workers <= PUBLIC_WEB_READERS:
        raise ValueError('invalid public Web read concurrency')
    if workers==1 or len(rows)<2:
        for row in rows:
            check(row)
        return
    # Submit one bounded wave at a time so failed proof does not start later rows.
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for start in range(0,len(rows),workers):
            for _ in pool.map(check,rows[start:start+workers]):
                pass

PREFIX='reader-index/gc/web-exact-batch-inputs/v1/'
PROOFS='reader-index/gc/web-exact-batch-authority/v1/'


def read(store,path,maximum):
    raw,_=store._get(path,maximum=maximum)
    if raw is None:raise ValueError('missing exact web batch member')
    return raw


def save_evidence(path, value):
    """Save exact report bytes before any write that relies on them."""
    raw=v3.encode(value)
    with path.open('xb') as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    parent=os.open(path.parent,os.O_RDONLY | os.O_DIRECTORY)
    try:os.fsync(parent)
    finally:os.close(parent)
    return raw


def options(raw,mode):
    d=strict_json(raw.encode('utf-8'),'web batch options')
    fields={'bundle_sha256','review_sha256'} if mode in ('preflight','live') else {'bundle_sha256','review_sha256','authority_sha256','phase','external_writers_stopped'}
    if (not isinstance(d,dict) or d.keys()!=fields or any(not _is_sha(d[k]) for k in fields if k.endswith('_sha256'))
            or (mode=='apply' and d['external_writers_stopped'] is not True)):
        raise ValueError('invalid exact ten-web options')
    return d


def live(sealed, consumer_report, publication, client, *, sleep=time.sleep, workers=1):
    reject_standalone_publication(publication)
    generation=sealed['target_pointer']['generation']
    if (publication.get('generation')!=generation or consumer_report.get('generation')!=generation
            or consumer_report.get('complete') is not True or set(consumer_report.get('consumers',{}))!={'hf','pages'}
            or any(a.get('generation')!=generation or a.get('projection_verified') is not True
                   for a in consumer_report['consumers'].values())):
        raise ValueError('both full deployed web projections must be verified')
    def check(path,digest,size=None,*,original_object=False,max_bytes=MAX_PUBLIC_WEB_BYTES):
        # Retired Web Reader URLs may intentionally resolve to today's asset.
        # The exact old bytes must be checked at the immutable bucket key.
        url=('https://huggingface.co/buckets/vomebook/reader-assets-v2/resolve/'+path
             if original_object or path.endswith('/document-manifest.json')
             else 'https://voiceofml-search.hf.space/api/reader-bucket-resource?'+urlencode({'path':path}))
        for attempt in range(3):
            h=sha256();length=0
            try:
                with client.stream('GET',url,headers={'Cache-Control':'no-cache'}) as response:
                    response.raise_for_status()
                    for chunk in response.iter_bytes():
                        length+=len(chunk)
                        if length>max_bytes:raise ValueError('public web asset exceeds reviewed cap')
                        h.update(chunk)
            except (httpx.HTTPStatusError,httpx.TransportError) as exc:
                if attempt==2 or (isinstance(exc,httpx.HTTPStatusError) and
                                  exc.response.status_code not in {408,429,502,503,504}):
                    raise
                sleep(2**attempt)
                continue
            if (size is not None and length!=size) or h.hexdigest()!=digest:
                raise ValueError('public web asset differs from sealed bytes')
            return
    from . import reader_web_hold_admission as admission
    rows=sealed['rows']
    proof=publication.get('hold_admission')
    large_htm=(isinstance(proof,dict) and proof.get('scope')==admission.LARGE_HTM_SCOPE)
    if large_htm:
        if (len(rows)!=1 or not sealed.get(admission.DIGEST_FIELD)
                or proof.get(admission.DIGEST_FIELD)!=sealed[admission.DIGEST_FIELD]
                or not reviewed_large_htm(rows[0]['old'],rows[0]['new'])):
            raise ValueError('reviewed large HTM readback identity differs')
        validate_large_htm_manifests(rows[0])

    def check_row(r):
        for kind in ('old','new'):
            row=r[kind]
            limit=row['bytes'] if large_htm else MAX_PUBLIC_WEB_BYTES
            check(row['object'],row['sha256'],row['bytes'],original_object=kind=='old',max_bytes=limit)
            check(row['manifest'],r[kind+'_manifest_sha256'])

    bounded_web_reads(check_row,rows,workers)
    return {'generation':generation,'old_and_new_verified':len(rows),'both_projections_verified':True,'deleted_objects':0}


def managed_live(a,d,sealed,data,cps,client,store):
    # Older standalone reports and fsynced local files do not authorize any
    # terminal write. Keep this entry closed before reading files or stores.
    require_selected_artifact_contract()


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('mode',choices=['preflight','apply','live'])
    p.add_argument('--resource-json',required=True);p.add_argument('--output',type=Path,required=True)
    p.add_argument('--consumers',type=Path);p.add_argument('--publication',type=Path);p.add_argument('--managed',action='store_true')
    p.add_argument('--hold-cleanup',type=Path);p.add_argument('--pages-claim',type=Path);p.add_argument('--pages-release',type=Path)
    a=p.parse_args()
    managed_apply=a.managed and a.mode=='apply'
    managed_readback=a.managed and a.mode=='live'
    if managed_apply or managed_readback:
        require_selected_artifact_contract()
    if managed_apply and (not a.pages_claim or a.pages_claim.exists() or a.output.exists()
                          or a.pages_claim.resolve()==a.output.resolve()):
        p.error('managed apply requires an exact Pages owner dispatch with new claim and publication outputs')
    if managed_readback and (a.output.exists() or not all((a.pages_claim,a.pages_release,a.publication,a.consumers))):
        p.error('managed live verification requires saved claim, publication, acceptance and consumers, and a new output')
    if (not (managed_apply or managed_readback) and a.pages_claim) or (not managed_readback and a.pages_release):
        p.error('Pages claim and acceptance are only for standalone managed publication')
    if a.hold_cleanup and (not managed_readback or a.hold_cleanup.exists() or a.hold_cleanup.resolve()==a.output.resolve()):
        p.error('hold cleanup requires new outputs and managed live verification')
    publication = None
    if a.mode == 'live':
        if a.publication is None or a.consumers is None:
            p.error('live verification requires publication and consumers inputs')
        publication = json.loads(a.publication.read_bytes())
        reject_standalone_publication(publication)
    if (os.environ.get('GITHUB_REPOSITORY')!='anftm/pipeline' or os.environ.get('GITHUB_EVENT_NAME')!='workflow_dispatch'
            or os.environ.get('GITHUB_REF')!='refs/heads/main' or os.environ.get('GITHUB_RUN_ATTEMPT')!='1'):
        raise RuntimeError('first exact central main dispatch required')
    d=options(a.resource_json,a.mode)
    cps=ConditionalCheckpointStore();s3=cps.store;client=s3._client('vomebook');store=S3ClaimStore(client)
    if a.managed:
        from . import reader_web_managed_review as managed, reader_web_managed_pages
    schema=managed if a.managed else review
    blob=read(store,PREFIX+d['bundle_sha256']+'.zip',schema.MAX_PACKED)
    if a.mode=='apply':
        raw=read(store,PROOFS+d['authority_sha256']+'.json',32*1024)
        if sha256(raw).hexdigest()!=d['authority_sha256']:raise ValueError('web authority digest mismatch')
        proof=strict_json(raw,'web authority') if managed_apply else json.loads(raw)
        args=(blob,d['bundle_sha256'],d['review_sha256'],proof)
        params={'phase':d['phase'],'external_writers_stopped':d['external_writers_stopped'],'managed':a.managed}
        if managed_apply:
            from . import reader_web_pages_operator as owner
            if d['phase']!='apply':raise ValueError('managed apply requires a fresh phase; unknown outcomes are observation-only')
            with owner.pages_session() as session:
                gate=owner.operator(session,v3.CentralHubStore())
                def authorize(review, authority):
                    gate.start(review,authority,a.pages_claim)
                    return gate.check
                result=publish.run(*args,**params,authorize_pages=authorize)
                result.update(bundle_sha256=d['bundle_sha256'],review_sha256=d['review_sha256'],
                              pages_operator_run=gate.run_id,pages_prepare_job=gate.prepare_id,
                              pages_claim_sha256=sha256(gate.raw).hexdigest(),
                              pages_maintenance_sha256=sha256(gate.maintenance).hexdigest())
        else:
            result=publish.run(*args,**params)
    else:
        sealed,data,parents,pairs=schema.parse(blob,d['bundle_sha256'],d['review_sha256'])
        if managed_readback:
            return managed_live(a,d,sealed,data,cps,client,store)
        if a.mode=='live':
            with httpx.Client(follow_redirects=True,timeout=30) as http:
                result=live(sealed,json.loads(a.consumers.read_bytes()),publication,http)
        else:
            hub=v3.CentralHubStore()
            result=review.authority(sealed,data,parents,checkpoints=cps,pointers=ConditionalPageStore(hub,s3=s3),
                   legacy=LegacyRoots(client),hub=hub,s3=s3)
            if a.managed:
                from . import reader_web_batch_plan as plan
                from .reader_image_history_publish_s3 import CATALOG
                if hub.digest(v3.ASSETS,CATALOG)!=result['catalog']['sha256']:
                    raise ValueError('legacy catalog S3/resolver mismatch')
                p,t,packed=plan.project(hub,data['sidecar-before.gz'],pairs)
                if p!=sealed['parent_pointer'] or t!=sealed['target_pointer'] or packed!=data['sidecar-after.gz']:
                    raise ValueError('managed route projection differs from review')
                result['pages']=reader_web_managed_pages.current(p,standalone=True)
                from . import reader_web_hold_admission as admission
                if admission.DIGEST_FIELD in sealed:
                    from .reader_web_hold_live import prove
                    result['hold_admission'],replay=prove(sealed,data,parents,hub,result['pages'])
                    with a.output.with_name('web-hold-replay.json').open('xb') as f:f.write(v3.encode(replay))
            result.update(bundle_sha256=d['bundle_sha256'],review_sha256=d['review_sha256'])
    with a.output.open('xb') as f:f.write(v3.encode(result))

if __name__=='__main__':main()
