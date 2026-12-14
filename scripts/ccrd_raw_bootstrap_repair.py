"""One approved forward repair of a settled failed first raw cutover.

Repair is deliberately separate from staging, rollback, and the CW journal.
The original dual pins, protected closure and pointer bytes/ETag cannot change.
Unknown dispatch, writer/GC status, or unassigned runtime failure never permits
repair. The caller owns actual coordination and a durable parent-scoped claim.
"""
from __future__ import annotations

import re

try:
    from . import ccrd_raw_bootstrap as bootstrap
except ImportError:
    import ccrd_raw_bootstrap as bootstrap

lifecycle = bootstrap.lifecycle
_require = bootstrap._require
PLAN_KIND = 'ccrd-raw-bootstrap-repair-plan'
RECEIPT_KIND = 'ccrd-raw-bootstrap-repair-receipt'
FAILED_STAGES = {'BUILD_ERROR', 'RUNTIME_ERROR'}
_FIELDS = (*bootstrap.TREE_FIELDS, 'failed_stage', 'changed_paths')
_CODE = frozenset({'.dockerignore', 'Dockerfile', 'app.py', 'start.sh', 'prepare_raw_snapshot.py',
                   'ocr_release.py', 'corpus_archive.py', 'static/app.js', 'static/index.html', 'static/sw.js'})
_TEST = re.compile(r'tests/test_[a-z0-9_]+\.(?:py|cjs)\Z')


def make_plan(prepared, original_raw, *, approved_original_sha256, parent_revision, revision, tree, files,
              failed_stage, changed_paths):
    original = bootstrap._plan(prepared, original_raw, approved_original_sha256)
    _require(parent_revision == original['revision'] and revision != original['parent_revision'],
             'CCRD repair must advance from the original compact child')
    _require(type(failed_stage) is str and failed_stage in FAILED_STAGES,
             'CCRD repair requires a settled deployment failure')
    _require(type(changed_paths) in (list, tuple) and 0 < len(changed_paths) <= 8
             and all(type(path) is str and (path in _CODE or _TEST.fullmatch(path)) for path in changed_paths)
             and tuple(changed_paths) == tuple(sorted(set(changed_paths)))
             and any(path in _CODE for path in changed_paths), 'CCRD repair diff outside the minimal code allowlist')
    compact = bootstrap.make_plan(prepared, parent_revision=parent_revision, revision=revision, tree=tree, files=files,
                                  pointer_etag=original['pointer_etag'])
    return lifecycle.canonical({**bootstrap.release._json(compact, 'repair tree identity'), 'kind': PLAN_KIND,
                                'original_plan_sha256': approved_original_sha256, 'failed_stage': failed_stage,
                                'changed_paths': list(changed_paths)})


def _plan(prepared, original_raw, repair_raw, approved_original_sha256, approved_repair_sha256):
    lifecycle.sha(approved_repair_sha256)
    _require(type(repair_raw) is bytes and 0 < len(repair_raw) <= bootstrap.MAX_PLAN
             and lifecycle.digest(repair_raw) == approved_repair_sha256,
             'CCRD repair plan differs from exact approval')
    value = bootstrap.release._json(repair_raw, 'bootstrap repair plan')
    _require(type(value) is dict and all(key in value for key in _FIELDS), 'invalid CCRD bootstrap repair plan')
    _require(make_plan(prepared, original_raw, approved_original_sha256=approved_original_sha256,
                       **{key: value[key] for key in _FIELDS}) == repair_raw,
             'CCRD repair plan is not canonical or its inputs differ')
    return value, bootstrap._plan(prepared, original_raw, approved_original_sha256)


def _repair_tree(git, plan):
    bootstrap._tree(git, plan)
    paths = git.changed_paths(plan['revision'])
    _require(type(paths) is tuple and paths == tuple(plan['changed_paths']), 'CCRD repair exact diff differs')


def _failed(hub, pointer_store, store, prepared, plan, original):
    failed = original['revision']
    bootstrap._pointer(pointer_store, prepared, original)
    _require(hub.head() == failed and hub.runtime() == (plan['failed_stage'], failed),
             'CCRD repair requires main at the original compact child with its exact settled failure')
    bootstrap._tree(hub, original)
    bootstrap._paths(hub, prepared, failed)
    _require(hub.ocr_disabled(failed) is True, 'CCRD repair OCR scope differs')
    bootstrap._require_pin(store, prepared)
    _require(hub.head() == failed and hub.runtime() == (plan['failed_stage'], failed),
             'CCRD failed child changed on readback')
    bootstrap._pointer(pointer_store, prepared, original)


def apply_once(prepared, original_raw, repair_raw, *, approved_original_sha256, approved_repair_sha256,
               git, hub, pointer_store, store, check_writers, claim_once, promote):
    """No bucket/pointer/journal writes. Claim once for (Space, failed parent)."""
    plan, original = _plan(prepared, original_raw, repair_raw, approved_original_sha256, approved_repair_sha256)
    _repair_tree(git, plan)
    bootstrap._paths(git, prepared, plan['revision'])

    def guard():
        _require(check_writers() is True, 'CCRD actual writer/GC checks refused forward repair')
        _failed(hub, pointer_store, store, prepared, plan, original)

    guard()
    bootstrap._closure(store, prepared)
    guard()
    bootstrap._claim(claim_once, approved_repair_sha256)
    guard()
    _require(check_writers() is True, 'CCRD actual writer/GC checks no longer permit forward repair')
    sent = bootstrap._dispatch(plan, promote, hub)
    return {'kind': 'ccrd-raw-bootstrap-repair-dispatched', 'plan_sha256': approved_repair_sha256,
            'revision': sent, 'runtime_verified': False, 'pointer_written': False}


def _receipt(plan, plan_sha256):
    return lifecycle.canonical({**plan, 'kind': RECEIPT_KIND, 'plan_sha256': plan_sha256})


def observe(prepared, original_raw, repair_raw, *, approved_original_sha256, approved_repair_sha256,
            hub, pointer_store, store, check_writers, get_consumer=bootstrap.consumer.get_bytes):
    """Return a distinct receipt only when the exact repair actually serves both pins."""
    plan, original = _plan(prepared, original_raw, repair_raw, approved_original_sha256, approved_repair_sha256)
    bootstrap._pointer(pointer_store, prepared, original)
    head = hub.head()
    if head == original['revision']:
        _failed(hub, pointer_store, store, prepared, plan, original)
        return None  # Not proof an earlier request cannot still advance main.
    _require(head == plan['revision'], 'CCRD repair encountered a foreign main revision')
    _require(check_writers() is True, 'CCRD actual writer/GC checks refused repair acceptance')
    _repair_tree(hub, plan)
    bootstrap._readback(prepared, plan, head=head, hub=hub, pointer_store=pointer_store, store=store,
                        get_consumer=get_consumer)
    _require(check_writers() is True, 'CCRD actual writer/GC checks no longer permit repair acceptance')
    return _receipt(plan, approved_repair_sha256)


def read_receipt(raw, *, approved_receipt_sha256, prepared, original_raw, repair_raw,
                 approved_original_sha256, approved_repair_sha256):
    plan, _ = _plan(prepared, original_raw, repair_raw, approved_original_sha256, approved_repair_sha256)
    lifecycle.sha(approved_receipt_sha256)
    _require(type(raw) is bytes and 0 < len(raw) <= bootstrap.MAX_PLAN and lifecycle.digest(raw) == approved_receipt_sha256
             and raw == _receipt(plan, approved_repair_sha256), 'CCRD forward-repair receipt differs from exact approval')
    return bootstrap.release._json(raw, 'bootstrap repair receipt')
