"""Durable promotion intents do not infer deployment, recovery, or writer fencing."""
import hashlib
import io
import unittest
from unittest.mock import Mock, call, patch

from scripts import search_snapshot
from scripts import search_transition as tx
from scripts.search_publication_pointer import make_pointer

A, B, C = "a" * 64, "b" * 64, "c" * 64
T1, T2 = "1" * 32, "2" * 32
REV, WHEN = "d" * 40, "2026-11-08T00:00:00Z"


def receipt(site, generation, tag="observation"):
    return search_snapshot.canonical({"version": 1, "kind": "search-consumer-observation", "site": site,
                                      "generation": generation, "records": 1,
                                      "observed_at": "2026-01-01T00:00:00Z", "details": {"tag": tag}})


def default_receipt(site, generation):
    return search_snapshot.canonical({"version": 1, "kind": "search-default-observation", "site": site,
                                      "generation": generation, "observed_at": "2026-01-01T00:00:00Z",
                                      "details": {"variable": "SEARCH_DATA_GENERATION"}})


class MemoryStore:
    def __init__(self):
        self.head = None
        self.etag = None
        self.pointer_etag = '"pointer0"'
        self.pointer_writes = 0
        self.lose_pointer_response = False
        self.records = {}
        self.receipts = {}
        self.pointer = make_pointer(A, None, "0" * 32)
        self.writes = 0
        self.creates = 0
        self.fail_head = None
        self.fail_record = None

    def read_head(self):
        return self.head, self.etag

    def read_pointer(self):
        return self.pointer

    def read_for_update(self):
        return self.pointer, self.pointer_etag

    def compare_and_swap(self, *, expected_etag, raw):
        self.pointer_writes += 1
        if expected_etag != self.pointer_etag:
            raise ValueError("pointer CAS conflict")
        self.pointer, self.pointer_etag = raw, f'"pointer{self.pointer_writes}"'
        if self.lose_pointer_response:
            raise TimeoutError("lost pointer response")

    def read_record(self, key):
        return self.records.get(key)

    def read_receipt(self, key):
        return self.receipts.get(key)

    def create_receipt(self, key, raw):
        if key in self.receipts:
            raise ValueError("duplicate receipt")
        self.receipts[key] = raw

    def create_record(self, key, raw):
        self.creates += 1
        if key in self.records:
            raise ValueError("duplicate")
        if self.fail_record == "before":
            raise TimeoutError("before create")
        self.records[key] = raw
        if self.fail_record == "after":
            raise TimeoutError("after create")

    def write_head(self, raw, etag):
        self.writes += 1
        if etag != self.etag:
            raise ValueError("CAS conflict")
        if self.fail_head == "before":
            raise TimeoutError("before CAS")
        self.head = raw
        self.etag = f'"{self.writes}"'
        if self.fail_head == "after":
            raise TimeoutError("after CAS")


class SearchTransitionTests(unittest.TestCase):
    def setUp(self):
        self.s = MemoryStore()

    def begin(self):
        return tx.begin(self.s, parent_pointer=self.s.pointer, candidate=B, source_revisions_sha256=C,
                        pages_receipt=receipt("pages", A, "parent"), space_receipt=receipt("space", A, "parent"),
                        pages_default=default_receipt("pages", A), space_default=default_receipt("space", A),
                        transition=T1)

    def observe(self, current, site, generation, tag):
        return tx.observe_site(self.s, current, site=site, generation=generation,
                               receipt=receipt(site, generation, tag.decode()))

    def start_site(self, current, **kwargs):
        if kwargs.get("site") == "space":
            kwargs["config_before"] = {"generation": B if kwargs.get("rollback") else A, "updated_at": WHEN}
        return tx.start_site(self.s, current, expected_revision=REV, created_at=WHEN, **kwargs)

    def start_default(self, current, **kwargs):
        return tx.start_default(self.s, current, expected_revision=REV, created_at=WHEN, **kwargs)

    def ready(self):
        c = self.begin()
        c = self.start_site(c, site="pages", operation_id="3" * 32)
        c = self.observe(c, "pages", B, b"pages-new")
        c = self.start_site(c, site="space", operation_id="4" * 32)
        return self.observe(c, "space", B, b"space-new")

    def test_full_transition_requires_each_intent_observation_and_exact_pointer(self):
        c = self.ready()
        self.assertEqual(c.record["state"], "verified")
        self.assertEqual(c.record["sequence"], 4)
        pages_receipt = receipt("pages", B, "pages-new")
        digest = hashlib.sha256(pages_receipt).hexdigest()
        self.assertEqual(c.record["observed"]["pages"]["receipt_sha256"], digest)
        self.assertEqual(self.s.receipts[f"{tx.RECORD_ROOT}{T1}/receipts/{digest}.json"], pages_receipt)
        c = tx.mark_publishing(self.s, c, pages_receipt=receipt("pages", B, "fresh"),
                               space_receipt=receipt("space", B, "fresh"))
        self.assertEqual(c.record["state"], "publishing")
        intended = make_pointer(B, A, T1)
        with self.assertRaisesRegex(ValueError, "not the current pointer"):
            tx.record_pointer(self.s, c, observed_pointer=intended,
                              pages_receipt=receipt("pages", B), space_receipt=receipt("space", B))
        self.s.pointer = intended
        c = tx.record_pointer(self.s, c, observed_pointer=intended,
                              pages_receipt=receipt("pages", B), space_receipt=receipt("space", B))
        self.assertEqual(c.record["state"], "pointer-observed")
        with self.assertRaisesRegex(ValueError, "durably observed"):
            tx.finish(self.s, c, pages_receipt=receipt("pages", B), space_receipt=receipt("space", B),
                      pages_default=default_receipt("pages", B), space_default=default_receipt("space", B))
        for site in ("pages", "space"):
            c = self.start_default(c, site=site, operation_id="7" * 32)
            c = tx.observe_default(self.s, c, site=site, receipt=default_receipt(site, B))
        c = tx.finish(self.s, c, pages_receipt=receipt("pages", B), space_receipt=receipt("space", B),
                      pages_default=default_receipt("pages", B), space_default=default_receipt("space", B))
        self.assertEqual(c.record["state"], "complete")
        self.assertEqual(c.record["sequence"], 11)
        self.assertEqual(tx.load(self.s), c)
        self.assertEqual(tx.audit_history(self.s, c), 12)
        with self.assertRaisesRegex(ValueError, "audit limit"):
            tx.audit_history(self.s, c, max_records=11)
        nxt = tx.begin(self.s, parent_pointer=self.s.pointer, candidate=C, source_revisions_sha256=A,
                       pages_receipt=receipt("pages", B, "parent2"), space_receipt=receipt("space", B, "parent2"),
                       pages_default=default_receipt("pages", B), space_default=default_receipt("space", B),
                       transition=T2)
        self.assertEqual(nxt.record["prior"], c.head["record"])
        self.assertEqual(nxt.record["sequence"], 12)
        self.assertEqual(tx.audit_history(self.s, nxt), 13)
        self.assertNotEqual(nxt.record["transition"], c.record["transition"])

    def test_abort_exact_prepared_head_preserves_pointer_and_audits(self):
        c = self.begin()
        kwargs = dict(pages_receipt=receipt('pages', A, 'fresh'), space_receipt=receipt('space', A, 'fresh'),
                      pages_default=default_receipt('pages', A), space_default=default_receipt('space', A))
        with self.assertRaisesRegex(ValueError, 'not ready'):
            tx.finish_rollback(self.s, c, **kwargs)
        with self.assertRaisesRegex(ValueError, 'not ready'):
            tx.finish_rollback(self.s, c, prepared_head=C, **kwargs)
        parent = self.s.pointer
        options = dict(kwargs, prepared_head=c.head['record'])
        self.s.pointer = make_pointer(A, None, T2)  # Same generation, different pointer identity.
        with self.assertRaisesRegex(ValueError, 'actual pointer changed'):
            tx.finish_rollback(self.s, c, **options)
        self.s.pointer = parent
        with self.assertRaises(ValueError):
            tx.finish_rollback(self.s, c, **dict(options, space_default=default_receipt('space', B)))
        self.assertEqual(tx.load(self.s), c)
        self.assertEqual(self.s.writes, 1)
        self.s.fail_head = 'after'
        closed = tx.finish_rollback(self.s, c, **options)
        self.assertEqual(closed.record['state'], 'rolled-back')
        self.assertEqual(closed.record['prior'], c.head['record'])
        self.assertIsNone(closed.record['pending'])
        self.assertEqual(tx.audit_history(self.s, closed), 2)
        self.assertEqual(self.s.writes, 2)
        self.assertEqual(self.s.pointer, parent)
        self.assertEqual(self.s.pointer_writes, 0)
        from scripts import search_daily_journal
        self.assertEqual(search_daily_journal.inspect(self.s)['state'], 'rolled-back')
        self.s.fail_head = None
        next_tx = tx.begin(self.s, parent_pointer=parent, candidate=B, source_revisions_sha256=C,
                           transition=T2, **kwargs)
        self.assertEqual(tx.audit_history(self.s, next_tx), 3)
        with self.assertRaisesRegex(ValueError, 'not ready'):
            tx.finish_rollback(self.s, next_tx, **options)
        self.assertEqual(self.s.writes, 3)

    def test_abort_prepared_detects_pointer_drift_before_or_during_cas(self):
        for method in ('create_record', 'write_head'):
            with self.subTest(method=method):
                self.s = MemoryStore()
                c = self.begin()
                original = getattr(self.s, method)

                def divergent(*args):
                    original(*args)
                    self.s.pointer = make_pointer(A, None, T2)
                    if method == 'write_head':
                        raise TimeoutError('lost CAS response')

                setattr(self.s, method, divergent)
                with self.assertRaisesRegex(ValueError, 'pointer changed'):
                    tx.finish_rollback(self.s, c, prepared_head=c.head['record'],
                                       pages_receipt=receipt('pages', A), space_receipt=receipt('space', A),
                                       pages_default=default_receipt('pages', A), space_default=default_receipt('space', A))
                self.assertEqual(self.s.writes, 1 if method == 'create_record' else 2)
                self.assertEqual(tx.load(self.s).record['state'], 'prepared' if method == 'create_record' else 'rolled-back')
                self.assertEqual(self.s.pointer_writes, 0)

    def test_abort_prepared_refuses_a_concurrent_site_intent(self):
        c = self.begin()
        active = self.start_site(c, site='space', operation_id='3' * 32)
        kwargs = dict(prepared_head=c.head['record'], pages_receipt=receipt('pages', A),
                      space_receipt=receipt('space', A), pages_default=default_receipt('pages', A),
                      space_default=default_receipt('space', A))
        with self.assertRaisesRegex(ValueError, 'head changed'):
            tx.finish_rollback(self.s, c, **kwargs)
        with self.assertRaisesRegex(ValueError, 'not ready'):
            tx.finish_rollback(self.s, active, **dict(kwargs, prepared_head=active.head['record']))
        self.assertEqual(tx.load(self.s), active)

    def test_pointer_write_lost_response_is_read_back_without_replay(self):
        c = self.ready()
        c = tx.mark_publishing(self.s, c, pages_receipt=receipt("pages", B), space_receipt=receipt("space", B))
        self.s.lose_pointer_response = True
        done = tx.publish_pointer(self.s, self.s, c, pages_receipt=receipt("pages", B, "fresh"),
                                  space_receipt=receipt("space", B, "fresh"))
        self.assertEqual(done.record["state"], "pointer-observed")
        self.assertEqual(self.s.pointer_writes, 1)
        self.assertEqual(self.s.pointer, make_pointer(B, A, T1))

    def test_resume_after_pointer_write_does_not_write_it_again(self):
        c = self.ready()
        c = tx.mark_publishing(self.s, c, pages_receipt=receipt("pages", B), space_receipt=receipt("space", B))
        self.s.pointer = make_pointer(B, A, T1)
        with self.assertRaisesRegex(ValueError, "inspect before resuming"):
            tx.publish_pointer(self.s, self.s, c, pages_receipt=receipt("pages", B, "fresh"),
                               space_receipt=receipt("space", B, "fresh"))
        self.assertEqual(self.s.pointer_writes, 0)
        # Reconciliation observes the exact intended pointer; it does not replay the write.
        done = tx.record_pointer(self.s, c, observed_pointer=self.s.pointer,
                                 pages_receipt=receipt("pages", B), space_receipt=receipt("space", B))
        self.assertEqual(done.record["state"], "pointer-observed")

    def test_default_update_uncertain_requires_exact_observation_before_next_action(self):
        c = self.ready()
        c = tx.mark_publishing(self.s, c, pages_receipt=receipt("pages", B), space_receipt=receipt("space", B))
        c = tx.publish_pointer(self.s, self.s, c, pages_receipt=receipt("pages", B), space_receipt=receipt("space", B))
        c = self.start_default(c, site="pages", operation_id="8" * 32)
        self.assertEqual(tx.load(self.s).record["pending"]["operation"], "set-default")
        with self.assertRaisesRegex(ValueError, "not ready"):
            self.start_default(c, site="space", operation_id="9" * 32)
        with self.assertRaisesRegex(ValueError, "default receipt identity"):
            tx.observe_default(self.s, c, site="pages", receipt=default_receipt("pages", A))
        with self.assertRaisesRegex(ValueError, "matching pending"):
            self.observe(c, "pages", B, b"not-a-default")
        c = tx.observe_default(self.s, c, site="pages", receipt=default_receipt("pages", B))
        self.assertEqual(c.record["defaults"]["pages"]["generation"], B)
        self.assertEqual(c.record["defaults"]["space"]["generation"], A)
        self.assertEqual(c.record["state"], "pointer-observed")
        with self.assertRaisesRegex(ValueError, "unfinished work"):
            tx.begin(self.s, parent_pointer=self.s.pointer, candidate=C, source_revisions_sha256=A,
                     pages_receipt=receipt("pages", B), space_receipt=receipt("space", B),
                     pages_default=default_receipt("pages", B), space_default=default_receipt("space", B))

    def test_abort_unpublished_checks_exact_pointer_and_blocks_stale_publisher(self):
        c = self.ready()
        c = tx.mark_publishing(self.s, c, pages_receipt=receipt('pages', B), space_receipt=receipt('space', B))
        for pointer in (make_pointer(B, A, T1), make_pointer(A, None, T2)):
            self.s.pointer = pointer
            with self.assertRaisesRegex(ValueError, 'not the exact parent'):
                tx.abort_publishing(self.s, c)
            self.assertEqual(tx.load(self.s), c)
        self.s.pointer = make_pointer(A, None, '0' * 32)
        aborted = tx.abort_publishing(self.s, c)
        self.assertEqual(aborted.record['state'], 'rolling-back')
        with self.assertRaisesRegex(ValueError, 'head changed'):
            tx.publish_pointer(self.s, self.s, c, pages_receipt=receipt('pages', B),
                               space_receipt=receipt('space', B))
        self.assertEqual(self.s.pointer_writes, 0)
        self.assertEqual(tx.audit_history(self.s, aborted), 7)

    def test_abort_lost_head_response_is_read_without_replay(self):
        c = self.ready()
        c = tx.mark_publishing(self.s, c, pages_receipt=receipt('pages', B), space_receipt=receipt('space', B))
        self.s.fail_head = 'after'
        count = self.s.writes
        aborted = tx.abort_publishing(self.s, c)
        self.assertEqual(aborted.record['state'], 'rolling-back')
        self.assertEqual(self.s.writes, count + 1)
        self.assertEqual(self.s.pointer_writes, 0)

    def test_invalid_fresh_receipt_or_foreign_pointer_never_writes_pointer(self):
        c = self.ready()
        c = tx.mark_publishing(self.s, c, pages_receipt=receipt("pages", B), space_receipt=receipt("space", B))
        with self.assertRaisesRegex(ValueError, "receipt identity"):
            tx.publish_pointer(self.s, self.s, c, pages_receipt=receipt("pages", A),
                               space_receipt=receipt("space", B))
        self.s.pointer = make_pointer(A, None, T2)
        with self.assertRaisesRegex(ValueError, "differs from expected parent"):
            tx.publish_pointer(self.s, self.s, c, pages_receipt=receipt("pages", B),
                               space_receipt=receipt("space", B))
        self.assertEqual(self.s.pointer_writes, 0)

    def test_cannot_publish_or_deploy_next_site_without_observed_receipt(self):
        c = self.begin()
        with self.assertRaisesRegex(ValueError, "both sites"):
            tx.mark_publishing(self.s, c, pages_receipt=receipt("pages", B), space_receipt=receipt("space", B))
        c = self.start_site(c, site="space", operation_id="3" * 32)
        with self.assertRaisesRegex(ValueError, "not ready"):
            self.start_site(c, site="pages", operation_id="4" * 32)
        with self.assertRaisesRegex(ValueError, "does not match"):
            self.observe(c, "space", A, b"old")
        with self.assertRaisesRegex(ValueError, "unfinished work"):
            self.begin()
        self.assertEqual(tx.load(self.s), c)

    def test_recovery_then_explicit_rollback_for_one_or_both_sites(self):
        c = self.ready()
        for site, op in (("space", "5" * 32), ("pages", "6" * 32)):
            c = self.start_site(c, site=site, operation_id=op, rollback=True)
            self.assertEqual(c.record["state"], "rolling-back")
            c = self.observe(c, site, A, (site + "-rollback").encode())
        self.assertEqual(c.record["state"], "rolling-back")
        c = tx.finish_rollback(self.s, c, pages_receipt=receipt('pages', A, 'final'),
                               space_receipt=receipt('space', A, 'final'),
                               pages_default=default_receipt('pages', A), space_default=default_receipt('space', A))
        self.assertEqual(c.record["state"], "rolled-back")
        self.assertEqual(self.s.pointer, make_pointer(A, None, "0" * 32))
        nxt = tx.begin(self.s, parent_pointer=self.s.pointer, candidate=C, source_revisions_sha256=B,
                       pages_receipt=receipt("pages", A), space_receipt=receipt("space", A),
                       pages_default=default_receipt("pages", A), space_default=default_receipt("space", A),
                       transition=T2)
        self.assertEqual(nxt.record["sequence"], c.record["sequence"] + 1)

    def test_rollback_finish_accepts_fresh_default_receipt_timestamps(self):
        c = self.begin()
        c = self.start_site(c, site='pages', operation_id='3' * 32)
        c = tx.observe_failed_apply(self.s, c, site='pages', receipt=receipt('pages', A))
        def fresh(site):
            value = __import__('json').loads(default_receipt(site, A))
            value['observed_at'] = '2026-02-02T00:00:00Z'
            return search_snapshot.canonical(value)
        c = tx.finish_rollback(self.s, c, pages_receipt=receipt('pages', A, 'new'),
                               space_receipt=receipt('space', A, 'new'),
                               pages_default=fresh('pages'), space_default=fresh('space'))
        self.assertEqual(c.record['state'], 'rolled-back')
        self.assertEqual(tx.load(self.s).record['state'], 'rolled-back')

    def test_failed_apply_clears_only_with_parent_receipt_and_stays_rolling_back(self):
        c = self.begin()
        c = self.start_site(c, site='pages', operation_id='3' * 32)
        with self.assertRaisesRegex(ValueError, 'receipt identity'):
            tx.observe_failed_apply(self.s, c, site='pages', receipt=receipt('pages', B))
        with self.assertRaisesRegex(ValueError, 'matching pending'):
            tx.observe_failed_apply(self.s, c, site='space', receipt=receipt('space', A))
        c = tx.observe_failed_apply(self.s, c, site='pages', receipt=receipt('pages', A, 'failed-run'))
        self.assertEqual(c.record['state'], 'rolling-back')
        self.assertIsNone(c.record['pending'])
        with self.assertRaisesRegex(ValueError, 'default receipt identity'):
            tx.finish_rollback(self.s, c, pages_receipt=receipt('pages', A), space_receipt=receipt('space', A),
                               pages_default=default_receipt('pages', A), space_default=default_receipt('space', B))
        c = tx.finish_rollback(self.s, c, pages_receipt=receipt('pages', A), space_receipt=receipt('space', A),
                               pages_default=default_receipt('pages', A), space_default=default_receipt('space', A))
        self.assertEqual(c.record['state'], 'rolled-back')
        self.assertEqual(tx.audit_history(self.s, c), 4)

    def test_rollback_finish_rejects_stale_head_and_nonparent_site(self):
        c = self.ready()
        c = self.start_site(c, site='pages', operation_id='5' * 32, rollback=True)
        c = self.observe(c, 'pages', A, b'parent')
        with self.assertRaisesRegex(ValueError, 'durably observed'):
            tx.finish_rollback(self.s, c, pages_receipt=receipt('pages', A), space_receipt=receipt('space', A),
                               pages_default=default_receipt('pages', A), space_default=default_receipt('space', A))
        newer = self.start_site(c, site='space', operation_id='6' * 32, rollback=True)
        with self.assertRaisesRegex(ValueError, 'head changed'):
            tx.finish_rollback(self.s, c, pages_receipt=receipt('pages', A), space_receipt=receipt('space', A),
                               pages_default=default_receipt('pages', A), space_default=default_receipt('space', A))
        self.assertEqual(tx.load(self.s), newer)

    def test_uncertain_remote_action_requires_observation_before_rollback(self):
        c = self.begin()
        c = self.start_site(c, site="space", operation_id="3" * 32)
        with self.assertRaisesRegex(ValueError, "not ready"):
            self.start_site(c, site="space", operation_id="4" * 32, rollback=True)
        c = self.observe(c, "space", B, b"actual-response")
        c = self.start_site(c, site="space", operation_id="5" * 32, rollback=True)
        c = self.observe(c, "space", A, b"rollback-response")
        self.assertEqual(c.record["state"], "rolling-back")
        c = tx.finish_rollback(self.s, c, pages_receipt=receipt('pages', A), space_receipt=receipt('space', A),
                               pages_default=default_receipt('pages', A), space_default=default_receipt('space', A))
        self.assertEqual(c.record["state"], "rolled-back")

    def test_immutable_and_cas_lost_response_are_not_replayed(self):
        self.s.fail_record = "after"
        self.s.fail_head = "after"
        c = self.begin()
        self.assertEqual(c.record["state"], "prepared")
        self.assertEqual(self.s.creates, 1)
        self.assertEqual(self.s.writes, 1)
        self.s.fail_head = "before"
        with self.assertRaises(TimeoutError):
            self.start_site(c, site="pages", operation_id="3" * 32)
        self.assertEqual(self.s.writes, 2)
        self.assertEqual(tx.load(self.s), c)

    def test_stale_cas_does_not_erase_other_operation(self):
        initial = self.begin()
        live = self.start_site(initial, site="pages", operation_id="3" * 32)
        with self.assertRaisesRegex(ValueError, "CAS conflict"):
            self.start_site(initial, site="space", operation_id="4" * 32)
        self.assertEqual(tx.load(self.s), live)

    def test_pointer_changes_abort_before_site_write_or_publication(self):
        c = self.begin()
        self.s.pointer = make_pointer(C, A, T2)
        with self.assertRaisesRegex(ValueError, "pointer changed"):
            self.start_site(c, site="pages", operation_id="3" * 32)
        self.assertEqual(tx.load(self.s), c)

    def test_exact_parent_and_actual_pointer_required(self):
        with self.assertRaisesRegex(ValueError, "actual pointer"):
            tx.begin(self.s, parent_pointer=make_pointer(A, None, T2), candidate=B, source_revisions_sha256=C,
                     pages_receipt=receipt("pages", A), space_receipt=receipt("space", A),
                     pages_default=default_receipt("pages", A), space_default=default_receipt("space", A))
        self.assertEqual(self.s.writes, 0)
        with self.assertRaisesRegex(ValueError, "candidate equals parent"):
            tx.begin(self.s, parent_pointer=self.s.pointer, candidate=A, source_revisions_sha256=C,
                     pages_receipt=receipt("pages", A), space_receipt=receipt("space", A),
                     pages_default=default_receipt("pages", A), space_default=default_receipt("space", A))
        self.assertEqual(self.s.writes, 0)

    def test_forged_transition_and_corrupt_records_are_rejected(self):
        c = self.begin()
        self.s.records[tx.record_key(c.record, c.record_raw)] = b"corrupt"
        with self.assertRaisesRegex(ValueError, "altered record"):
            tx.load(self.s)
        with self.assertRaises(ValueError):
            tx.validate_head(b"{}")
        with self.assertRaises(ValueError):
            tx.validate_record(b"not json")
        with self.assertRaises(ValueError):
            tx.validate_record(search_snapshot.canonical({**c.record, "state": []}))
        with self.assertRaisesRegex(ValueError, "state change"):
            tx.validate_advance(c.record, {**c.record, "state": "complete", "sequence": 1,
                                          "prior": c.head["record"], "prior_transition": T1},
                                prior_digest=c.head["record"])

    def test_missing_predecessor_or_receipt_fails_closed(self):
        first = self.begin()
        current = self.start_site(first, site="pages", operation_id="3" * 32)
        prior_key = tx.record_key(first.record, first.record_raw)
        prior = self.s.records.pop(prior_key)
        with self.assertRaisesRegex(ValueError, "predecessor"):
            tx.load(self.s)
        self.s.records[prior_key] = prior
        self.assertEqual(tx.load(self.s), current)
        digest = current.record["observed"]["pages"]["receipt_sha256"]
        key = f"{tx.RECORD_ROOT}{T1}/receipts/{digest}.json"
        self.s.receipts[key] = b"corrupt"
        with self.assertRaisesRegex(ValueError, "receipt is missing or altered"):
            tx.load(self.s)

    def test_full_history_audit_detects_older_tampering(self):
        first = self.begin()
        current = self.start_site(first, site="pages", operation_id="3" * 32)
        current = self.observe(current, "pages", B, b"pages-new")
        self.assertEqual(tx.audit_history(self.s, current), 3)
        self.s.records.pop(tx.record_key(first.record, first.record_raw))
        # Current and direct predecessor remain readable; the full chain is not.
        self.assertEqual(tx.load(self.s), current)
        with self.assertRaisesRegex(ValueError, "missing or altered record"):
            tx.audit_history(self.s, current)

    def test_cached_audit_checks_first_chain_and_only_new_suffix_thereafter(self):
        first = self.begin()
        pending = self.start_site(first, site='pages', operation_id='3' * 32)
        done = self.observe(pending, 'pages', B, b'new')
        store = tx.CachedTransitionStore(self.s)
        with patch.object(tx, 'validate_advance', wraps=tx.validate_advance) as advance:
            self.assertEqual(tx.audit_history(store, pending), 2)
            self.assertEqual(advance.call_count, 1)
            self.assertEqual(tx.audit_history(store, pending), 2)
            self.assertEqual(advance.call_count, 1)
            self.assertEqual(tx.audit_history(store, done), 3)
            self.assertEqual(advance.call_count, 2)
            self.assertEqual(tx.audit_history(store, done), 3)
            self.assertEqual(advance.call_count, 2)
        for current, limit in ((pending, 1), (done, 2)):
            with self.assertRaisesRegex(ValueError, 'exceeds audit limit'):
                tx.audit_history(store, current, max_records=limit)
        with self.assertRaisesRegex(ValueError, 'exceeds audit limit'):
            tx.audit_history(tx.CachedTransitionStore(self.s), done, max_records=2)
        original = done.record['observed']['pages']['receipt_sha256']
        done.record['observed']['pages']['receipt_sha256'] = C
        try:
            with self.assertRaisesRegex(ValueError, 'missing or altered receipt'):
                tx.audit_history(store, done)
        finally:
            done.record['observed']['pages']['receipt_sha256'] = original

    def test_cached_validation_does_not_retain_missing_corrupt_or_schema_invalid_bytes(self):
        current = self.begin()
        digest = current.record['observed']['pages']['receipt_sha256']
        receipt_key = f'{tx.RECORD_ROOT}{T1}/receipts/{digest}.json'
        record_key = tx.record_key(current.record, current.record_raw)
        for objects, key, error in ((self.s.records, record_key, 'altered record'),
                                    (self.s.receipts, receipt_key, 'receipt is missing or altered')):
            with self.subTest(key=key):
                store = tx.CachedTransitionStore(self.s)
                original = objects.pop(key)
                with self.assertRaisesRegex(ValueError, error):
                    tx.load(store)
                objects[key] = b'corrupt'
                with self.assertRaisesRegex(ValueError, error):
                    tx.load(store)
                objects[key] = original
                self.assertEqual(tx.load(store), current)
        # A matching digest alone is not enough to retain an invalid record.
        bad = search_snapshot.canonical({})
        digest = hashlib.sha256(bad).hexdigest()
        key = f'{tx.RECORD_ROOT}{T1}/{digest}.json'
        self.s.records[key] = bad
        self.s.head = search_snapshot.canonical({**current.head, 'record': digest})
        with self.assertRaisesRegex(ValueError, 'invalid transition schema'):
            tx.load(store)
        del self.s.records[key]
        with self.assertRaisesRegex(ValueError, 'altered record'):
            tx.load(store)

    def test_cached_receipt_validation_is_bound_to_its_evidence(self):
        current = self.begin()
        store = tx.CachedTransitionStore(self.s)
        self.assertEqual(tx.audit_history(store, tx.load(store)), 1)
        pages = current.record['observed']['pages']
        current.record['observed']['space'] = pages
        with self.assertRaisesRegex(ValueError, 'receipt identity does not match'):
            tx.audit_history(store, current)

    def test_cached_store_keeps_head_etag_pointer_and_cas_live(self):
        first = self.begin()
        store = tx.CachedTransitionStore(self.s)
        self.assertEqual(tx.load(store), first)
        self.s.etag = '"changed"'
        self.assertEqual(tx.load(store).etag, '"changed"')
        with self.assertRaisesRegex(ValueError, 'CAS conflict'):
            tx.start_site(store, first, site='pages', operation_id='3' * 32,
                          expected_revision=REV, created_at=WHEN)
        self.assertEqual(self.s.head, first.head_raw)
        self.s.pointer = make_pointer(C, A, T2)
        self.assertEqual(store.read_pointer(), self.s.pointer)
        with self.assertRaisesRegex(ValueError, 'pointer changed'):
            tx.start_site(store, tx.load(store), site='pages', operation_id='3' * 32,
                          expected_revision=REV, created_at=WHEN)

    def test_operation_intent_requires_revision_time_and_space_config_snapshot(self):
        c = self.begin()
        for revision, timestamp in (("main", WHEN), (REV, "yesterday"), (REV, "2026-11-08T00:00:00")):
            with self.subTest(revision=revision, timestamp=timestamp), self.assertRaises(ValueError):
                tx.start_site(self.s, c, site="pages", operation_id="3" * 32,
                              expected_revision=revision, created_at=timestamp)
        with self.assertRaises(ValueError):
            tx.start_site(self.s, c, site="space", operation_id="3" * 32,
                          expected_revision=REV, created_at=WHEN)
        with self.assertRaisesRegex(ValueError, "configured generation differs"):
            tx.start_site(self.s, c, site="space", operation_id="3" * 32,
                          expected_revision=REV, created_at=WHEN,
                          config_before={"generation": B, "updated_at": WHEN})
        current = self.start_site(c, site="space", operation_id="3" * 32)
        self.assertEqual(current.record["pending"]["expected_revision"], REV)
        self.assertEqual(current.record["pending"]["created_at"], WHEN)
        self.assertEqual(current.record["pending"]["config_before"]["generation"], A)

    def test_unique_claim_is_durable_and_blocks_replay_and_stale_callers(self):
        c = self.begin()
        c = self.start_site(c, site='pages', operation_id='3' * 32)
        claimed = tx.claim_write(self.s, c, site='pages', operation='apply', operation_id='3' * 32)
        self.assertRegex(claimed.record['pending']['write_claim'], r'^[0-9a-f]{32}$')
        self.assertEqual(tx.audit_history(self.s, claimed), 3)
        tx.check_write_claim(self.s, claimed)
        with self.assertRaisesRegex(ValueError, 'already claimed'):
            tx.claim_write(self.s, claimed, site='pages', operation='apply', operation_id='3' * 32)
        with self.assertRaisesRegex(ValueError, 'head changed'):
            tx.claim_write(self.s, c, site='pages', operation='apply', operation_id='3' * 32)
        other = tx.observe_site(self.s, claimed, site='pages', generation=B, receipt=receipt('pages', B))
        with self.assertRaisesRegex(ValueError, 'head changed'):
            tx.check_write_claim(self.s, claimed)
        self.assertEqual(other.record['state'], 'applying')

    def test_distinct_claims_racing_on_same_head_do_not_both_win(self):
        c = self.begin()
        c = self.start_site(c, site='pages', operation_id='3' * 32)
        winner = tx.claim_write(self.s, c, site='pages', operation='apply', operation_id='3' * 32)
        with self.assertRaisesRegex(ValueError, 'CAS conflict'):
            tx._commit(self.s, tx._next(c, pending={**c.record['pending'], 'write_claim': 'f' * 32}), c)
        self.assertEqual(tx.load(self.s), winner)
        self.assertNotEqual(winner.record['pending']['write_claim'], 'f' * 32)

    def test_claim_cas_lost_response_does_not_retry_or_authorize_another_caller(self):
        c = self.begin()
        c = self.start_site(c, site='pages', operation_id='3' * 32)
        before = self.s.writes
        self.s.fail_head = 'after'
        claimed = tx.claim_write(self.s, c, site='pages', operation='apply', operation_id='3' * 32)
        self.assertEqual(self.s.writes, before + 1)
        self.assertEqual(tx.load(self.s).record['pending']['write_claim'], claimed.record['pending']['write_claim'])
        with self.assertRaisesRegex(ValueError, 'already claimed'):
            tx.claim_write(self.s, tx.load(self.s), site='pages', operation='apply', operation_id='3' * 32)
        self.assertEqual(self.s.writes, before + 1)

    def test_legacy_pending_can_be_observed_but_never_claimed(self):
        initial = self.begin()
        current = self.start_site(initial, site='pages', operation_id='3' * 32)
        legacy = {**current.record, 'pending': {k: v for k, v in current.record['pending'].items() if k != 'write_claim'}}
        raw = search_snapshot.canonical(legacy)
        key = tx.record_key(legacy, raw)
        self.s.records[key] = raw
        self.s.head = search_snapshot.canonical({**current.head, 'record': hashlib.sha256(raw).hexdigest()})
        loaded = tx.load(self.s)
        with self.assertRaisesRegex(ValueError, 'legacy intent'):
            tx.claim_write(self.s, loaded, site='pages', operation='apply', operation_id='3' * 32)
        done = tx.observe_site(self.s, loaded, site='pages', generation=B, receipt=receipt('pages', B))
        self.assertEqual(done.record['state'], 'applying')
        self.assertEqual(tx.audit_history(self.s, done), 3)

    def test_claim_rejects_changed_pointer_and_forged_claim_mutations(self):
        c = self.begin()
        c = self.start_site(c, site='pages', operation_id='3' * 32)
        self.s.pointer = make_pointer(C, A, T2)
        with self.assertRaisesRegex(ValueError, 'pointer changed'):
            tx.claim_write(self.s, c, site='pages', operation='apply', operation_id='3' * 32)
        self.s.pointer = make_pointer(A, None, '0' * 32)
        claimed = tx.claim_write(self.s, c, site='pages', operation='apply', operation_id='3' * 32)
        self.s.pointer = make_pointer(C, A, T2)
        with self.assertRaisesRegex(ValueError, 'pointer changed'):
            tx.check_write_claim(self.s, claimed)
        forged = tx._next(claimed, pending={**claimed.record['pending'], 'write_claim': 'f' * 32})
        with self.assertRaisesRegex(ValueError, 'invalid site write claim'):
            tx.validate_advance(claimed.record, forged, prior_digest=claimed.head['record'])

    def test_failed_pages_apply_claim_retarget_requires_new_revision_and_parent(self):
        c = self.begin()
        c = self.start_site(c, site='pages', operation_id='3' * 32)
        claimed = tx.claim_write(self.s, c, site='pages', operation='apply', operation_id='3' * 32)
        with self.assertRaisesRegex(ValueError, 'no claimed Pages apply'):
            tx.retarget_failed_apply(self.s, c, expected_revision='e' * 40,
                                     operation_id='5' * 32, created_at='2026-11-08T01:00:00Z')
        with self.assertRaisesRegex(ValueError, 'fresh intent identity'):
            tx.retarget_failed_apply(self.s, claimed, expected_revision='e' * 40,
                                     operation_id='3' * 32, created_at='2026-11-08T01:00:00Z')
        with self.assertRaisesRegex(ValueError, 'fresh intent identity'):
            tx.retarget_failed_apply(self.s, claimed, expected_revision='e' * 40,
                                     operation_id='5' * 32, created_at=WHEN)
        self.s.pointer = make_pointer(C, A, T2)
        with self.assertRaisesRegex(ValueError, 'pointer changed'):
            tx.retarget_failed_apply(self.s, claimed, expected_revision='e' * 40,
                                     operation_id='5' * 32, created_at='2026-11-08T01:00:00Z')
        self.s.pointer = make_pointer(A, None, '0' * 32)
        retargeted = tx.retarget_failed_apply(self.s, claimed, expected_revision='e' * 40,
                                              operation_id='5' * 32, created_at='2026-11-08T01:00:00Z')
        self.assertEqual(retargeted.record['state'], 'applying')
        self.assertEqual(retargeted.record['pending']['expected_revision'], 'e' * 40)
        self.assertEqual(retargeted.record['pending']['operation_id'], '5' * 32)
        self.assertEqual(retargeted.record['pending']['created_at'], '2026-11-08T01:00:00Z')
        self.assertIsNone(retargeted.record['pending']['write_claim'])
        self.assertEqual(retargeted.record['observed'], claimed.record['observed'])
        self.assertEqual(tx.audit_history(self.s, retargeted), 4)
        reclaimed = tx.claim_write(self.s, retargeted, site='pages', operation='apply', operation_id='5' * 32)
        self.assertRegex(reclaimed.record['pending']['write_claim'], r'^[0-9a-f]{32}$')
        with self.assertRaisesRegex(ValueError, 'already claimed'):
            tx.claim_write(self.s, reclaimed, site='pages', operation='apply', operation_id='5' * 32)
        forged = tx._next(claimed, pending={**claimed.record['pending'], 'expected_revision': 'e' * 40})
        with self.assertRaisesRegex(ValueError, 'invalid site write claim'):
            tx.validate_advance(claimed.record, forged, prior_digest=claimed.head['record'])
        forged = tx._next(retargeted, pending={**retargeted.record['pending'], 'operation_id': 'f' * 32})
        with self.assertRaisesRegex(ValueError, 'write claim'):
            tx.validate_advance(retargeted.record, forged, prior_digest=retargeted.head['record'])

    def test_s3_adapter_confines_keys_and_conditions(self):
        backing = Mock()
        backing._location.return_value = ("vomebook", "search-data-v1")
        backing._client.return_value = Mock()
        s3 = tx.S3TransitionStore(backing)
        head = search_snapshot.canonical({"version": 1, "kind": "search-transition-head", "sequence": 0,
                                          "record": A, "transition": T1})
        s3.write_head(head, None)
        kwargs = backing._client.return_value.put_object.call_args.kwargs
        self.assertEqual(kwargs["Key"], tx.HEAD_KEY)
        self.assertEqual(kwargs["IfNoneMatch"], "*")
        s3.write_head(head, '"etag"')
        self.assertEqual(backing._client.return_value.put_object.call_args.kwargs["IfMatch"], '"etag"')
        with self.assertRaises(ValueError):
            s3.write_head(head, 'W/"weak"')
        with self.assertRaises(ValueError):
            s3.read_record("published/current.json")
        with self.assertRaises(ValueError):
            s3.create_record(f"published/transitions/{T1}/{A}.json", b"{}")
        with self.assertRaises(ValueError):
            s3.create_receipt(f"published/transitions/{T1}/receipts/{A}.json", b"wrong")
        with self.assertRaises(ValueError):
            s3.read_receipt("published/current.json")


class S3TransitionReadTests(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.backing = tx.S3BucketStore.__new__(tx.S3BucketStore)
        self.backing._client = Mock(return_value=self.client)
        self.ref = (tx.BUCKET, tx.HEAD_KEY)
        self.backing.read_etags = {self.ref: '"prior"'}
        self.s3 = tx.S3TransitionStore(self.backing)

    def response(self, raw, **metadata):
        body = Mock(wraps=io.BytesIO(raw))
        self.client.get_object.return_value = {"Body": body, **metadata}
        return body

    def assert_one_get(self, body=None, *, key=tx.HEAD_KEY):
        self.assertEqual(self.client.method_calls, [call.get_object(Bucket="search-data-v1", Key=key)])
        if body is not None:
            body.close.assert_called_once_with()

    def test_head_pairs_bytes_with_etag_from_the_same_get(self):
        raw = search_snapshot.canonical({"version": 1, "kind": "search-transition-head", "sequence": 0,
                                         "record": A, "transition": T1})
        body = self.response(raw, ContentLength=len(raw), ETag='"current"')
        observed = self.s3.read_head()
        self.assertEqual(observed, (raw, '"current"'))
        self.assert_one_get(body)
        self.s3.write_head(*observed)
        self.client.put_object.assert_called_once_with(Bucket="search-data-v1", Key=tx.HEAD_KEY, Body=raw,
                                                       ContentType="application/json", IfMatch='"current"')

    def test_declared_oversize_closes_without_reading(self):
        body = self.response(b"", ContentLength=tx.MAX_JSON + 1, ETag='"current"')
        with self.assertRaisesRegex(ValueError, "oversized Reader S3 object"):
            self.s3.read_head()
        body.read.assert_not_called()
        self.assert_one_get(body)
        self.assertNotIn(self.ref, self.backing.read_etags)

    def test_streamed_oversize_stops_at_cap_plus_one_even_with_bad_length(self):
        for metadata in ({}, {"ContentLength": 1}):
            with self.subTest(metadata=metadata):
                self.client.reset_mock()
                self.backing.read_etags[self.ref] = '"prior"'
                body = self.response(b"x" * (tx.MAX_JSON + 2), ETag='"current"', **metadata)
                with self.assertRaisesRegex(ValueError, "oversized Reader S3 object"):
                    self.s3.read_head()
                body.read.assert_called_once_with(tx.MAX_JSON + 1)
                self.assert_one_get(body)
                self.assertNotIn(self.ref, self.backing.read_etags)

    def test_accepts_exact_cap_even_with_partial_reads(self):
        raw = b"x" * tx.MAX_JSON
        key = f"{tx.RECORD_ROOT}{T1}/{hashlib.sha256(raw).hexdigest()}.json"
        body = self.response(raw, ContentLength=len(raw))
        body.read.side_effect = [raw[:32], raw[32:], b""]
        self.assertEqual(self.s3.read_record(key), raw)
        self.assertEqual(body.read.call_args_list, [call(tx.MAX_JSON + 1), call(tx.MAX_JSON + 1 - 32), call(1)])
        self.assert_one_get(body, key=key)

    def test_invalid_lengths_fail_closed_even_with_small_bodies(self):
        for metadata, error, message in (({}, ValueError, "no exact content length"),
                                         ({"ContentLength": 3}, OSError, "short Reader S3 object read")):
            with self.subTest(metadata=metadata):
                self.client.reset_mock()
                self.backing.read_etags[self.ref] = '"prior"'
                body = self.response(b"{}", ETag='"current"', **metadata)
                with self.assertRaisesRegex(error, message):
                    self.s3.read_head()
                self.assert_one_get(body)
                self.assertNotIn(self.ref, self.backing.read_etags)

    def test_missing_head_clears_prior_etag_and_stays_missing(self):
        from botocore.exceptions import ClientError

        self.client.get_object.side_effect = ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        self.assertEqual(self.s3.read_head(), (None, None))
        self.assert_one_get()
        self.assertNotIn(self.ref, self.backing.read_etags)

    def test_head_rejects_missing_or_weak_response_etag(self):
        for metadata in ({}, {"ETag": 'W/"weak"'}):
            with self.subTest(metadata=metadata):
                self.client.reset_mock()
                self.backing.read_etags[self.ref] = '"prior"'
                body = self.response(b"{}", ContentLength=2, **metadata)
                with self.assertRaisesRegex(ValueError, "strong S3 ETag"):
                    self.s3.read_head()
                self.assert_one_get(body)
                self.assertNotIn(self.ref, self.backing.read_etags)

    def test_stream_failure_closes_without_retry_or_validator(self):
        body = self.response(b"", ContentLength=2, ETag='"current"')
        body.read.side_effect = OSError("stream interrupted")
        with patch("scripts.reader_bucket_store.time.sleep") as sleep:
            with self.assertRaisesRegex(OSError, "stream interrupted"):
                self.s3.read_head()
        self.assert_one_get(body)
        self.assertNotIn(self.ref, self.backing.read_etags)
        sleep.assert_not_called()


if __name__ == "__main__":
    unittest.main()
