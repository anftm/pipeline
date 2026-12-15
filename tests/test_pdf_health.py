import json
import requests
import tempfile
import unittest
from hashlib import sha256
from pathlib import Path
from unittest.mock import Mock, call, patch

from huggingface_hub.errors import HfHubHTTPError

from scripts import pdf_health


class PdfHealthTests(unittest.TestCase):
    def test_source_enumeration_requires_pinned_revision(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            search = root / "search.json"
            revisions = root / "commits.json"
            search.write_text(json.dumps({"rp": ["r"], "fd": [[]],
                                          "rc": [[0, "book", "pdf", 0, 12, False]]}), encoding="utf-8")
            revisions.write_text("{}", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "missing pinned revision"):
                pdf_health.records_from_sources(search, revisions)

    def test_planner_is_incremental_and_rechecks_changed_revision(self):
        records = [
            {"key": "r\0same.pdf", "source_revision": "one", "declared_bytes": 10},
            {"key": "r\0fixed.pdf", "source_revision": "two", "declared_bytes": 20},
        ]
        report = {"version": 1, "files": {
            "r\0same.pdf": {"source_revision": "one", "status": "healthy"},
            "r\0fixed.pdf": {"source_revision": "one", "status": "corrupt"},
        }}
        queue = pdf_health.plan(records, report)
        selected = [item for shard in queue["shards"] for item in shard["records"]]
        self.assertEqual([item["key"] for item in selected], ["r\0fixed.pdf"])
        self.assertEqual(queue["total_records"], 2)
        self.assertEqual(queue["pending_records"], 1)
        self.assertEqual(queue["shard_count"], 18)

    def test_planner_skips_unchanged_healthy_content_but_retries_transient_and_corrupt(self):
        records = [
            {"key": "r\0healthy.pdf", "source_revision": "two", "declared_bytes": 10},
            {"key": "r\0corrupt.pdf", "source_revision": "two", "declared_bytes": 20},
            {"key": "r\0transient.pdf", "source_revision": "one", "declared_bytes": 30},
        ]
        report = {"version": 1, "files": {
            "r\0healthy.pdf": {"source_revision": "one", "declared_bytes": 10, "status": "healthy"},
            "r\0corrupt.pdf": {"source_revision": "one", "declared_bytes": 20, "status": "corrupt"},
            "r\0transient.pdf": {"source_revision": "one", "declared_bytes": 30, "status": "download-failed"},
        }}
        self.assertEqual([item["key"] for item in pdf_health.pending_records(records, report)],
                         ["r\0corrupt.pdf", "r\0transient.pdf"])

    def test_health_planning_retries_uncertain_results_without_a_render_registry(self):
        records = [{"key": "r\0book.pdf", "source_revision": "one", "declared_bytes": 10}]
        report = {"version": 1, "files": {
            "r\0book.pdf": {"source_revision": "one", "status": "tool-error", "reason": "qpdf-timeout"}}}
        queue = pdf_health.plan(records, report)
        selected = [item["key"] for shard in queue["shards"] for item in shard["records"]]
        self.assertEqual(selected, ["r\0book.pdf"])
        self.assertNotIn("_conversion_ready_entries", queue)

    def test_historical_page_render_proof_does_not_stand_in_for_direct_pdf_audit(self):
        record = {"key": "r\0book.pdf", "source_revision": "one", "declared_bytes": 100}
        for source_revision in ('one', 'old'):
            with self.subTest(source_revision=source_revision):
                report = {"version": 1, "files": {
                    record['key']: {"source_revision": source_revision, "status": "healthy",
                                    "declared_bytes": 100, "reason": "conversion-ready"}}}
                self.assertEqual(pdf_health.pending_records([record], report), [record])
        report['files'][record['key']]['reason'] = 'ok'
        self.assertEqual(pdf_health.pending_records([record], report), [])

    def test_merge_report_prunes_removed_files(self):
        remote = {"version": 1, "files": {"keep": {"status": "healthy"},
                                            "removed": {"status": "corrupt"}}}
        merged = pdf_health.merge_report(remote, [], {"keep"})
        self.assertEqual(set(merged["files"]), {"keep"})

    def test_plan_caps_batch_without_hiding_pending_total_and_weights_by_size(self):
        total = pdf_health.BATCH_SIZE + 1
        records = [{"key": f"r\0{x:03}.pdf", "source_revision": "one", "declared_bytes": x + 1}
                   for x in range(total)]
        queue = pdf_health.plan(records, {"version": 1, "files": {}})
        self.assertEqual(queue["selected_records"], pdf_health.BATCH_SIZE)
        self.assertEqual(queue["pending_records"], total)
        self.assertEqual(queue["remaining_after_batch"], 1)
        self.assertEqual(sum(len(shard["records"]) for shard in queue["shards"]), pdf_health.BATCH_SIZE)

    def inspect_with_tools(self, qpdf=(0, "No syntax errors"), info=None, text=(0, ""), payload=None):
        info = info or (0, "Pages: 3\nEncrypted: no\nPDF version: 1.7\n")
        payload = payload or b"%PDF-1.7\nbody\n%%EOF\n"
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "book.pdf"
            path.write_bytes(payload)
            with patch.object(pdf_health, "_run", side_effect=[info, qpdf, text, text, text]):
                return pdf_health.inspect_pdf(path, len(payload))

    def test_classifier_distinguishes_healthy_warning_encrypted_and_corrupt(self):
        self.assertEqual(self.inspect_with_tools()["status"], "healthy")
        warning = self.inspect_with_tools(qpdf=(0, "WARNING: object repaired"))
        self.assertEqual((warning["status"], warning["reason"]), ("warning", "qpdf-warning"))
        encrypted = self.inspect_with_tools(info=(0, "Pages: 3\nEncrypted: yes\nPDF version: 1.6\n"),
                                            qpdf=(3, "invalid password"))
        self.assertEqual(encrypted["status"], "encrypted")
        for detail in ("xref table not found", "unable to find trailer dictionary"):
            corrupt = self.inspect_with_tools(qpdf=(2, detail))
            self.assertEqual(corrupt["status"], "corrupt")
            self.assertEqual(corrupt["reason"], "qpdf-check-failed")

    def test_truncation_and_trailing_zero_signs_are_recorded(self):
        truncated = self.inspect_with_tools(payload=b"%PDF-1.7\ntruncated")
        self.assertEqual(truncated["status"], "corrupt")
        self.assertIn("missing-eof", truncated["reasons"])
        zeros = self.inspect_with_tools(payload=b"%PDF-1.7\n%%EOF\n\0\0")
        self.assertEqual(zeros["status"], "healthy")
        self.assertEqual(zeros["trailing_zero_bytes"], 2)

    def test_timeout_and_missing_tool_are_tool_errors(self):
        timeout = self.inspect_with_tools(info=(124, "timeout after 1s"))
        self.assertEqual((timeout["status"], timeout["reason"]), ("tool-error", "pdfinfo-timeout"))
        missing = self.inspect_with_tools(qpdf=(127, "qpdf not found"))
        self.assertEqual((missing["status"], missing["reason"]), ("tool-error", "qpdf-unavailable"))

    def test_nonzero_pdfinfo_is_never_healthy(self):
        result = self.inspect_with_tools(info=(1, "Pages: 3\nEncrypted: no\nPDF version: 1.7\nsyntax warning"))
        self.assertEqual(result["status"], "warning")
        self.assertIn("pdfinfo-check-failed", result["reasons"])

    def test_diagnostics_are_bounded(self):
        result = self.inspect_with_tools(qpdf=(0, "\n".join("x" * 1000 + str(i) for i in range(30))))
        self.assertLessEqual(len(result["diagnostics"]), pdf_health.MAX_DIAGNOSTICS)
        self.assertTrue(all(len(line) <= pdf_health.MAX_DIAGNOSTIC_CHARS for line in result["diagnostics"]))

    def test_successful_extracted_text_is_not_retained(self):
        result = self.inspect_with_tools(text=(0, "private page contents"))
        self.assertEqual(result["diagnostics"], [])
        self.assertEqual(result["sample_pages"], [1, 2, 3])

    def test_read_failure_stops_before_probing(self):
        path = Path("unreadable.pdf")
        message = "x" * (pdf_health.MAX_DIAGNOSTIC_CHARS + 1)
        with (
            patch.object(pdf_health.shared, "hash_file", side_effect=OSError(message)),
            patch.object(pdf_health, "_run") as run,
        ):
            result = pdf_health.inspect_pdf(path, 10)
        self.assertEqual(result, {"status": "download-failed", "reason": "read-failed",
                                  "diagnostics": [message[:-1]]})
        run.assert_not_called()

    def test_tool_errors_stop_probes_and_keep_the_stage_specific_report(self):
        payload = b"%PDF-1.7\n%%EOF\n\0\0"
        timeout = 17
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "book.pdf"
            path.write_bytes(payload)
            commands = [
                ["pdfinfo", str(path)],
                ["qpdf", "--check", str(path)],
                ["pdftotext", "-f", "1", "-l", "1", str(path), "-"],
                ["pdftotext", "-f", "3", "-l", "3", str(path), "-"],
            ]
            prior_results = [(0, "Pages: 6\nEncrypted: yes"), (3, "qpdf warning"), (1, "first page failed")]
            cases = [
                (0, {"trailing_zero_bytes": 2}, []),
                (1, {}, []),
                (3, {"page_count": 6, "trailing_zero_bytes": 2}, ["qpdf warning", "first page failed"]),
            ]
            for stage, fields, diagnostics in cases:
                for code, suffix in ((124, "timeout"), (127, "unavailable")):
                    tool = commands[stage][0]
                    with self.subTest(tool=tool, code=code):
                        responses = prior_results[:stage] + [(code, " probe failed \n")]
                        with patch.object(pdf_health, "_run", side_effect=responses) as run:
                            result = pdf_health.inspect_pdf(path, len(payload), timeout)
                        self.assertEqual(run.call_args_list, [call(args, timeout) for args in commands[:stage + 1]])
                        self.assertEqual(result, {
                            "status": "tool-error", "reason": f"{tool}-{suffix}",
                            "sha256": sha256(payload).hexdigest(), "actual_bytes": len(payload),
                            "declared_bytes": len(payload), **fields, "diagnostics": [*diagnostics, "probe failed"],
                        })

    def test_corruption_wins_and_preserves_the_order_of_all_reasons(self):
        result = self.inspect_with_tools(
            payload=b"not a PDF\n%%EOF\nunexpected suffix", info=(1, "Pages: 3"),
            qpdf=(2, "broken xref"), text=(1, "extraction failed"),
        )
        self.assertEqual((result["status"], result["reason"]), ("corrupt", "missing-pdf-header"))
        self.assertEqual(result["reasons"], [
            "missing-pdf-header", "qpdf-check-failed", "non-zero-trailing-data", "pdfinfo-check-failed",
            "structural-extraction-failed", "structural-extraction-failed", "structural-extraction-failed",
        ])
        self.assertEqual(result["diagnostics"], ["unexpected suffix", "Pages: 3", "broken xref", "extraction failed"])

    def test_publish_retries_parent_race_and_preserves_unrelated_entries(self):
        response = requests.Response()
        response.status_code = 409
        response.request = requests.Request("POST", "https://huggingface.co/commit").prepare()
        error = HfHubHTTPError("race", response=response)
        api = Mock()
        api.repo_info.side_effect = [Mock(sha="one"), Mock(sha="two")]
        api.create_commit.side_effect = [error, None]
        remotes = [
            {"version": 1, "files": {"other\0a.pdf": {"status": "healthy"}}},
            {"version": 1, "files": {"other\0a.pdf": {"status": "healthy"},
                                      "other\0b.pdf": {"status": "warning"}}},
        ]
        result = {"key": "r\0book.pdf", "source_revision": "rev", "status": "healthy"}
        with patch.object(pdf_health, "remote_report", side_effect=remotes), patch.object(pdf_health.time, "sleep"):
            merged = pdf_health.publish(api, "repo", [result])
        self.assertEqual(set(merged["files"]), {"other\0a.pdf", "other\0b.pdf", "r\0book.pdf"})
        self.assertEqual([call.kwargs["parent_commit"] for call in api.create_commit.call_args_list], ["one", "two"])

if __name__ == "__main__":
    unittest.main()
