"""Build offline journal proposals from BindingTests.step snapshots, without writes."""
import json

from scripts import ccrd_activation_inspection as activation
from scripts import ccrd_lifecycle as lifecycle
from scripts import ccrd_raw_binding as binding
from scripts import ccrd_raw_release as release
from scripts import ccrd_transaction as tx

canonical, digest = lifecycle.canonical, lifecycle.digest
ETAG = '"pointer"'
NEXT = '2' * 32


def rehash_intent(value):
    """Reseal a plan and its intent after a test changes individual fields."""
    plan = {key: item for key, item in value['activation_plan'].items() if key != 'plan_sha256'}
    return canonical({**value, 'activation_plan': {**plan, 'plan_sha256': digest(canonical(plan))}})


def raw_intent(bound, description, observed, *, bootstrap_receipt_sha256, pointer_etag=ETAG):
    """Use both exact manifest/activation snapshots and all seven file identities."""
    parent, child = observed.parent_index_manifest, observed.child_index_manifest
    desc = json.loads(description)
    paths = desc['metadata_target_files']
    parent_files = {path: observed.index_members[desc['metadata'][path]['parent_path']] for path in paths}
    parent_files[release.CW0] = desc['old_text']
    plan = {'version': 2, 'kind': 'ccrd-space-activation-plan', 'space': activation.SPACE,
            'parent_revision': observed.parent_space_revision, 'parent_generation': json.loads(parent)['generation'],
            'parent_pointer_sha256': digest(parent), 'candidate_generation': json.loads(child)['generation'],
            'candidate_manifest_sha256': digest(child), 'parent_activation_hex': observed.parent_index_activation.hex(),
            'parent_activation_sha256': digest(observed.parent_index_activation), 'parent_files': parent_files,
            'candidate_description_sha256': desc['candidate_identity'], 'activation': json.loads(observed.child_index_activation),
            'new_text': desc['new_text'], 'candidate_metadata': {path: desc['metadata'][path] for path in paths},
            'remote_writes': 0, 'publication_ready': False, binding.FIELD: bound,
            'parent_raw_activation_hex': observed.parent_raw_activation.hex(),
            'child_raw_activation_hex': observed.child_raw_activation.hex()}
    return rehash_intent({'version': 2, 'kind': 'ccrd-cw0-durable-intent',
                          'parent_pointer_hex': parent.hex(), 'candidate_manifest_hex': child.hex(),
                          'parent_pointer_etag': pointer_etag, 'description_sha256': digest(description),
                          'bootstrap_receipt_sha256': bootstrap_receipt_sha256, 'activation_plan': plan, binding.FIELD: bound})


def replace_binding(intent, bound):
    """Change the binding in both its copies, preserving the rest of the intent."""
    value = json.loads(intent)
    value[binding.FIELD] = value['activation_plan'][binding.FIELD] = bound
    return rehash_intent(value)


def record_identity(intent):
    plan = json.loads(intent)['activation_plan']
    return {'parent_sha256': plan['parent_pointer_sha256'], 'candidate_generation': plan['candidate_generation'],
            'candidate_manifest_sha256': plan['candidate_manifest_sha256'], 'activation_plan_sha256': plan['plan_sha256'],
            'parent_space_revision': plan['parent_revision']}


def prepared(intent, *, transaction, previous=None):
    link = None if previous is None else {key: previous.head[key] for key in ('transaction', 'sequence', 'record')}
    return {**record_identity(intent), 'version': 3, 'kind': 'ccrd-cw0-transaction-record', 'transaction': transaction,
            'sequence': 0, 'state': 'prepared', 'prior': None, 'previous_transaction': link,
            'write_claim': None, 'space_revision': None, 'evidence_sha256': None,
            'rollback_revision': None, 'rollback_evidence_sha256': None, 'durable_intent_sha256': digest(intent)}


def checkpoint(record):
    raw = canonical(record)
    head = {'version': 1, 'kind': 'ccrd-cw0-transaction-head', 'transaction': record['transaction'],
            'sequence': record['sequence'], 'record': digest(raw)}
    return tx.Current(head, canonical(head), '"exact"', record, raw)


def terminal(record, *, space_revision, rollback_revision=None, pointer_etag=ETAG):
    """Structural raw checkpoint only: history and evidence are not authenticated here."""
    complete = rollback_revision is None
    value = {**record, 'sequence': 7 if complete else 6, 'state': 'complete' if complete else 'rolled-back',
             'prior': 'd' * 64, 'space_revision': space_revision, 'evidence_sha256': 'e' * 64,
             'rollback_revision': rollback_revision, 'rollback_evidence_sha256': None if complete else 'f' * 64}
    if complete:
        value['pointer_etag'] = pointer_etag
    return checkpoint(value)


def terminal_step(seed, current):
    """Restage from the completed child or restored parent at its terminal Space SHA."""
    obs = seed.observed
    if current.record['state'] == 'complete':
        return seed.step(obs.child_index_manifest, obs.child_raw_activation, obs.child_pin,
                         seed.new, seed.base, current.record['space_revision'], obs.child_overlay)
    return seed.step(obs.parent_index_manifest, obs.parent_raw_activation, obs.parent_pin,
                     seed.base, b'new CW:0 after rollback\n', current.record['rollback_revision'], obs.parent_overlay)
