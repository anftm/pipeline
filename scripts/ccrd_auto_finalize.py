"""Resume one CCRD activation by an explicit, journal-identified action.

Each invocation performs at most one durable action. Even observation modes
can write journal evidence, so these actions are index-only. Unknown writes
are read and reconciled, not replayed. This does not fence external writers.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

try:
    from . import ccrd_auto_activate as candidate
    from . import ccrd_auto_stage as stage
    from . import ccrd_legacy_write_guard as legacy
    from . import ccrd_pointer_transition as pointer
    from . import ccrd_publication_coordinator as coordinator
    from . import ccrd_rollback as rollback
    from . import ccrd_stage_objects as objects
    from . import ccrd_transaction as tx
    from . import ccrd_transaction_s3 as journal_s3
except ImportError:
    import ccrd_auto_activate as candidate
    import ccrd_auto_stage as stage
    import ccrd_legacy_write_guard as legacy
    import ccrd_pointer_transition as pointer
    import ccrd_publication_coordinator as coordinator
    import ccrd_rollback as rollback
    import ccrd_stage_objects as objects
    import ccrd_transaction as tx
    import ccrd_transaction_s3 as journal_s3


MODES = ('observe-space', 'start-pointer', 'apply-pointer', 'observe-pointer', 'finish',
         'rollback-start', 'rollback-apply', 'rollback-observe')


def _validate_request(mode: str, transaction: str) -> None:
    if mode not in MODES or not isinstance(transaction, str) or not tx.ID.fullmatch(transaction):
        raise ValueError('exact CCRD transaction and operation are required')


def _matched_candidate(transaction: str, bundle: Path, journal):
    parent, description, plan, _new_text = candidate._bundle(bundle)
    current = tx.load(journal)
    if current is None or current.record['transaction'] != transaction:
        raise ValueError('CCRD journal does not match requested transaction')
    tx.audit(journal, current)
    intent = coordinator._intent(journal, current)
    if (bytes.fromhex(intent['parent_pointer_hex']) != parent
            or bytes.fromhex(intent['candidate_manifest_hex']) != stage.lifecycle.canonical(plan['manifest'])
            or description.get('candidate_identity') != intent['activation_plan'].get('candidate_description_sha256')):
        raise ValueError('CCRD candidate bundle does not match the durable transaction')
    return parent, description, plan, intent['activation_plan'], current


def _guarded_writer_stack(journal, current, parent, pointer_store, api, *, plan,
                          rollback_plan, restoring, store_factory):
    store = None

    def check_parent_manifest():
        rollback._immutable_parent(store, parent, rollback_plan, current.record['parent_sha256'])

    # The outer legacy guard runs before the admitted journal's exact Current
    # and manifest checks, including for evidence/record creates and head CAS.
    admitted = coordinator._AdmittedJournal(journal, current, before_write=check_parent_manifest if restoring else None)

    def check_rollback_dispatch():
        admitted.check_dispatch('rollback')
        check_parent_manifest()

    # The outer Space guard likewise runs before checking the owned claim
    # and reading the parent manifest at the actual SDK dispatch boundary.
    pointer_store = legacy._Guarded(pointer_store, lambda: admitted.check_dispatch('pointer'),
                                    reads=('read_for_update',), writes=('compare_and_swap',))
    api = legacy._Guarded(api, check_rollback_dispatch,
                          reads=('endpoint', 'token', 'space_info', 'get_space_runtime', 'get_space_variables'),
                          writes=('create_commit',))
    writers = legacy.PublicationWriters(admitted, pointer_store, api)
    # The audited intent binds the rollback generation to the restored selector.
    store = store_factory(generation=rollback_plan['parent_generation'] if restoring else plan['generation'])
    return admitted, writers, store


def _observe_space(parent, journal, api, pointer_store):
    current_pointer, etag = pointer_store.read_for_update()
    tx.strong_etag(etag)
    if current_pointer != parent:
        raise ValueError('CCRD pointer is not the exact parent before Space acceptance')
    result = coordinator.observe_space(journal, api=api)
    later, later_etag = pointer_store.read_for_update()
    if later != parent or tx.strong_etag(later_etag) != etag:
        raise ValueError('CCRD parent pointer changed during Space acceptance; halt and inspect')
    return result


def _run_action(mode, journal, pointer_store, *, parent, api, common, parent_store):
    if mode == 'observe-space':
        return _observe_space(parent, journal, api, pointer_store)
    if mode == 'start-pointer':
        value = coordinator.start_pointer(journal)
        return {'state': value.record['state']}
    if mode == 'apply-pointer':
        return coordinator.apply_pointer_once(journal, pointer_store, **common)
    if mode == 'observe-pointer':
        return coordinator.observe_pointer(journal, pointer_store, **common)
    if mode == 'finish':
        value = coordinator.finish(journal, pointer_store, **common)
        return {'state': value.record['state']}
    if mode == 'rollback-start':
        value = rollback.start(journal, pointer_store, api=api, parent_store=parent_store)
        return {'state': value.record['state']}
    if mode == 'rollback-apply':
        return rollback.apply_once(journal, pointer_store, api=api, parent_store=parent_store)
    return rollback.observe(journal, pointer_store, api=api, parent_store=parent_store)


def step(mode: str, transaction: str, *, bundle: Path, token: str, api, journal, pointer_store,
         store_factory=objects.S3Store, capture=stage._source) -> dict:
    """Use a confined generation store: parent for rollback, candidate otherwise."""
    _validate_request(mode, transaction)
    parent, description, plan, rollback_plan, current = _matched_candidate(transaction, bundle, journal)
    restoring = mode.startswith('rollback-')
    admitted, writers, store = _guarded_writer_stack(
        journal, current, parent, pointer_store, api, plan=plan,
        rollback_plan=rollback_plan, restoring=restoring, store_factory=store_factory)
    journal, pointer_store, api = writers.journal, writers.pointer_store, writers.api
    source_capture = lambda: capture(token)[1]
    common = {'candidate_plan': plan, 'description': description, 'staging_store': store,
              'api': api, 'capture': source_capture}
    result = _run_action(mode, journal, pointer_store, parent=parent, api=api, common=common,
                         parent_store=store)
    writers.raise_if_refused()
    after = admitted.check()
    return {'kind': 'ccrd-finalization-action', 'mode': mode, 'transaction': transaction,
            'state': after.record['state'], 'sequence': after.record['sequence'],
            'result': result, 'external_writers_verified': False}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', required=True, choices=MODES)
    parser.add_argument('--transaction', required=True)
    parser.add_argument('--bundle', required=True, type=Path)
    parser.add_argument('--known-writers-coordinated', action='store_true')
    args = parser.parse_args(argv)
    if not args.known_writers_coordinated:
        raise ValueError('actual CCRD and Space writers must be coordinated')
    from huggingface_hub import HfApi
    result = step(args.mode, args.transaction, bundle=args.bundle, token=os.environ.get('GITHUB_TOKEN', ''),
                  api=HfApi(token=os.environ.get('HF_TOKEN')), journal=journal_s3.S3Store(), pointer_store=pointer.S3Pointer())
    print(json.dumps(result, ensure_ascii=False, sort_keys=True), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
