"""Clear only full sealed failure rows after exact dual-site readback."""
from hashlib import sha256

from . import publish_reader_v3 as v3
from . import reader_web_exact_plan as web
from . import reader_web_hold_admission as admission
from . import reader_web_index_guard as index
from .reader_web_managed_authority import reject_standalone_publication

B=v3.ASSETS


def cleanup(review,data,publication,readback,cps,hub,journal,*,guard,pages_release_sha256=None):
    reject_standalone_publication(publication)
    if pages_release_sha256 is not None or 'pages_release_sha256' in readback:
        raise ValueError('Daily hold cleanup cannot use standalone Pages readback')
    digest=review[admission.DIGEST_FIELD]
    registry=admission.parse(data[admission.MEMBER],digest)
    proof=publication['hold_admission']
    extension=registry.extension
    path=f'documents/web/{extension}/index.json'
    generation=review['target_pointer']['generation']
    expected={r['failure']['key']:r['failure'] for r in registry['rows']}
    selected=len(expected)
    if (publication.get('generation')!=generation or publication.get('failure_notices_retained') is not True
            or not isinstance(proof,dict) or proof.get(admission.DIGEST_FIELD)!=digest
            or proof.get('scope')!=registry['scope']
            or not web._json_equal([review['selected'],proof.get('selected')],[selected,selected])
            or readback.get('generation')!=generation or readback.get('both_projections_verified') is not True
            or not web._json_equal([readback.get('deleted_objects'),readback.get('old_and_new_verified')],[0,selected])):
        raise ValueError('exact sealed hold publication and readback required')
    sealed_target=data[f'target-{extension}.json']
    before=sha256(sealed_target).hexdigest()
    canonical=review['canonical']
    if (set(canonical)!={extension} or canonical[extension]['path']!=path
            or canonical[extension]['target_sha256']!=before):
        raise ValueError('exact sealed hold canonical target differs')
    prior,_=index._index(sealed_target)
    found={f['key']:f for f in prior['failures'] if f['key'] in expected}
    if not web._json_equal(found,expected):
        raise ValueError('exact sealed failure notice set differs')
    binding={'hold_admission':digest,'public_readback':sha256(v3.encode(readback)).hexdigest()}
    op=sha256(v3.encode(binding)).hexdigest()[:32]
    payload={**prior,'checkpoint_operation':op,'failures':[f for f in prior['failures'] if f['key'] not in expected]}
    target=index._encode(payload); after=sha256(target).hexdigest()
    seal=index._permit(path,before,after,binding)

    def check(_=None):
        if guard() is not True or v3.current(hub)[0]!=review['target_pointer']:
            raise RuntimeError('hold cleanup target or writer changed')
        return True

    check()
    snapshot=cps.read(B,path)
    if snapshot.raw != hub.read_bytes(B,path):
        raise RuntimeError('hold cleanup S3/resolver disagree')
    existing=journal.read(before,guard=check)
    if snapshot.raw==target and existing==seal:
        outcome='observed'
    else:
        if snapshot.raw!=sealed_target or existing is not None:
            raise RuntimeError('hold cleanup parent changed or permit spent; observe only')
        if not journal.claim(before,seal,guard=check):
            raise RuntimeError('hold cleanup permit not acquired; observe only')
        check()
        if cps.read(B,path)!=snapshot or hub.read_bytes(B,path)!=snapshot.raw:
            raise RuntimeError('hold cleanup parent moved after permit; observe only')
        outcome=cps.write_once(B,path,payload,snapshot.etag,operation_id=op)
        if cps.read(B,path).raw!=target or hub.read_bytes(B,path)!=target:
            raise RuntimeError('hold cleanup write not read back; observe only')
    return {'generation':generation,'removed_count':len(found),'removed':list(found.values()),'outcome':outcome,
            'canonical_sha256':after,'hold_admission_sha256':digest}
