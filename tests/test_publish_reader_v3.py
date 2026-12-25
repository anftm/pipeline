import copy
import hashlib
import gzip
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch, Mock, call

import pymupdf
from PIL import Image

from scripts import pdf_reading_v3 as v3, pdf_text_layer as text, publish_reader_v3 as publish
from tests.test_pdf_text_layer import raw_page


class Store:
    def __init__(self):
        self.objects, self.writes = {}, []
        self.allowed = True
        self.fail_pointer = False

    def read_bytes(self, bucket, path):
        if (bucket, path) not in self.objects:
            raise FileNotFoundError(path)
        return self.objects[(bucket, path)]

    def put_bytes(self, bucket, path, raw):
        if self.fail_pointer and path == publish.POINTER:
            raise OSError("pointer transport failed")
        self.objects[(bucket, path)] = raw
        self.writes.append((bucket, path))

    def assert_serialized_writer(self, protocol):
        if not self.allowed or protocol != publish.PROTOCOL:
            raise RuntimeError("no serialized writer")


class V3PublicationTests(unittest.TestCase):


    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.bundle = Path(self.temp.name)
        self.store = Store()

    def candidate(self, source="a" * 64, key="repo\0book.pdf", label="Text"):
        root = Path("objects") / source[:2] / source / text.digest({"label": label})[:16]
        with pymupdf.open() as document:
            document.new_page(width=100, height=200)
            pdf = document.tobytes(no_new_id=True)
        primary_path = self.bundle / root / "document.pdf"
        primary_path.parent.mkdir(parents=True, exist_ok=True)
        primary_path.write_bytes(pdf)
        primary = publish.metadata(v3.shared.READER_ASSETS_BUCKET, primary_path.relative_to(self.bundle).as_posix(), pdf)
        mapping = v3.page_map(pdf, source)
        image = Image.new("RGB", (100, 200), "white")
        stream = io.BytesIO(); image.save(stream, "PNG")
        preview_path = self.bundle / root / "preview" / "page-000001.png"
        preview_path.parent.mkdir(parents=True, exist_ok=True); preview_path.write_bytes(stream.getvalue())
        preview = publish.metadata(v3.shared.READER_ASSETS_BUCKET, preview_path.relative_to(self.bundle).as_posix(), stream.getvalue())
        layer = text.from_page(raw_page(label), source, "en")
        layer_ref = v3.build_text_bundle([layer], [{"p": 1}], root, self.bundle)
        spec = {"source_key": key, "source_sha256": source, "primary": primary, "text_layer": layer_ref,
                "previews": [{"page": 1, "page_identity": mapping["pages"][0]["identity"],
                              "width": 100, "height": 200, "codec": "png", "resource": preview}]}
        def read(ref):
            return (self.bundle / ref["path"]).read_bytes()
        return v3.build_reading(spec, read, self.bundle)[0]


    def test_unify_preserves_every_format_and_rejects_moved_pointers(self):
        base = {'v': 1, 'f': {'ebook': {'s': 2, 'm': 'e', 'p': 'book.epub'},
                              'image': {'s': 2, 'm': 'i', 'p': 'image.webp'},
                              'media': {'s': 2, 'm': 'a', 'p': 'audio.mp3'}}}
        self.store.put_bytes(publish.ASSETS, 'reader-index/reader_assets.json.gz',
                             gzip.compress(publish.encode(base), mtime=0))
        first = publish.unify(self.store, apply=True)
        pointer, catalog = publish.current(self.store)
        self.assertEqual(publish.pinned_base(self.store, catalog, {}), base)
        self.assertEqual(publish.project_sidecar(base, catalog)['f'], base['f'])
        self.assertTrue(publish.unify(self.store, apply=True)['unchanged'])
        self.assertEqual(pointer['generation'], first['generation'])
        candidate = {'version': 3, 'kind': 'reader-reading-catalog', 'files': {},
                     'base_sidecar': catalog['base_sidecar'], 'parent_generation': 'f' * 64}
        with self.assertRaisesRegex(ValueError, 'parent mismatch'):
            publish.commit_catalog(self.store, candidate, pointer, apply=True)
        self.assertEqual(publish.current(self.store)[0], pointer)

    def test_catalog_checksum_and_consumer_receipts_require_exact_identity(self):
        base = {'v': 1, 'f': {'book': {'s': 2, 'm': 'e', 'p': 'book.epub'}}}
        self.store.put_bytes(publish.ASSETS, 'reader-index/reader_assets.json.gz',
                             gzip.compress(publish.encode(base), mtime=0))
        report = publish.unify(self.store, apply=True)
        pointer = report['pointer']
        receipt = {'version': 1, 'surface': 'hf', 'active': True, 'generation': report['generation'],
                   'catalog_sha256': pointer['catalog']['sha256'], 'files': 0}
        with self.assertRaisesRegex(ValueError, 'projection acceptance'):
            publish.acknowledge(self.store, 'hf', receipt, apply=True)
        accepted = {**receipt, 'checked_url': 'https://example.test/status', 'projection_verified': True}
        result = publish.acknowledge(self.store, 'hf', accepted, apply=True)
        self.assertEqual(result['acks'], {'hf': True, 'pages': False})
        with self.assertRaisesRegex(ValueError, 'current'):
            publish.acknowledge(self.store, 'hf', {**accepted, 'generation': 'a' * 64}, apply=True)
        ref = pointer['catalog']
        self.store.objects[(publish.ASSETS, ref['path'])] = b'different'
        with self.assertRaisesRegex(ValueError, 'checksum'):
            publish.current(self.store)

    def test_pinned_original_read_verifies_identity_size_and_checksum_without_copy(self):
        raw = b"pinned original PDF bytes"
        source = hashlib.sha256(raw).hexdigest()
        primary = {"kind": "dataset-source", "repo": "VoiceOfML/books", "path": "folder/book.pdf",
                   "revision": "b" * 40, "sha256": source, "bytes": len(raw), "role": "runtime"}
        cached = self.bundle / "cached.pdf"
        cached.write_bytes(raw)
        with patch("huggingface_hub.HfApi") as api, patch("huggingface_hub.hf_hub_download", return_value=str(cached)) as download:
            api.return_value.get_paths_info.return_value = [Mock(size=len(raw))]
            self.assertEqual(publish.read_dataset_primary(primary), raw)
            download.assert_called_once_with("VoiceOfML/books", "folder/book.pdf", repo_type="dataset", revision="b" * 40)
            with self.assertRaisesRegex(ValueError, "dataset primary identity"):
                publish.read_dataset_primary({**primary, "revision": "main"})
            api.return_value.get_paths_info.return_value = [Mock(size=len(raw) + 1)]
            with self.assertRaisesRegex(ValueError, "size mismatch"):
                publish.read_dataset_primary(primary)
            api.return_value.get_paths_info.return_value = [Mock(size=len(raw))]
            cached.write_bytes(b"x" * len(raw))
            with self.assertRaisesRegex(ValueError, "checksum mismatch"):
                publish.read_dataset_primary(primary)
        self.assertEqual(self.store.writes, [])













    def test_closure_pins_review_png_evidence_without_reading_it(self):
        from scripts import shared
        source = "a" * 64
        png = {"bucket": shared.PDF_OCR_INPUT_BUCKET, "role": "review", "sha256": "b" * 64, "bytes": 1234,
               "path": f"objects/aa/{source}/0123456789abcdef/ocr-input/page-000001.png"}
        raw = json.dumps({"tasks": [{"page": 1, "evidence": [png]}]}).encode()
        review = {"bucket": shared.READER_ASSETS_BUCKET, "role": "provenance", "bytes": len(raw),
                  "sha256": hashlib.sha256(raw).hexdigest(),
                  "path": f"objects/aa/{source}/0123456789abcdef/text/review.json"}
        store = Store()
        store.objects[(review["bucket"], review["path"])] = raw
        reader = publish.CandidateReader(store)
        try:
            reader(review)
            reader.closure()  # the PNG is absent from the store: it must not be read
        finally:
            reader.close()
        self.assertEqual(reader.refs[(png["bucket"], png["path"])], png)
        self.assertNotIn((png["bucket"], png["path"]), reader.verified)

    def test_workflow_and_real_adapter_share_one_central_writer_contract(self):
        from unittest.mock import patch
        import os
        import yaml
        root = Path(__file__).resolve().parents[1]
        workflow = yaml.safe_load((root / ".github/workflows/reader-v3-publish.yml").read_text())
        self.assertEqual(workflow["name"], "Reader/桶 · Publish v3 Reading Generation")
        self.assertEqual(workflow["concurrency"]["group"], "reader-sidecar")
        self.assertFalse(workflow["concurrency"]["cancel-in-progress"])
        self.assertNotIn("workflow_run", workflow[True])
        self.assertFalse(workflow[True]["workflow_dispatch"]["inputs"]["apply"]["default"])
        self.assertEqual(workflow[True]["workflow_dispatch"]["inputs"]["operation"]["options"],
                         ["inspect", "unify", "ack", "acknowledge-legacy", "retire", "retire-rollback-roots",
                          "retire-abandoned-generations", "retire-image-history-archives", "detach-processing-roots",
                          "retire-processing-roots", "cleanup-image-v1-shards",
                          "withdraw", "reset-documents",
                          "reclaim-native-images", "reclaim-native-assets", "audit-native-media", "repair-native-media",
                          "record-native-media-proofs", "remove-route", "restore-route", "verify-route", "migrate-derived", "resume-derived",
                          "redirect-derived", "finalize-derived-redirects", "replace-derived-history",
                          "replace-exact-web", "verify-exact-web", "replace-managed-web", "verify-managed-web",
                          "prepare-managed-web", "upgrade-web-profile", "record-web-retirement-hints",
                          "verify-exact-office-report", "replace-exact-office-report",
                          "prepare-exact-ebook", "replace-exact-ebook", "recover-exact-ebook",
                          "prepare-single-chm", "acknowledge-exact-promotion", "stage-web-history", "refresh-reader-consumers", "reconcile-derived-index", "reconcile-sidecar",
                          "compact-legacy-history", "repair-gbk-pdf", "optimize-caj-pdf", "publish-generation", "verify-generation", "verify-pages-lane"])
        operation_step = next(step for step in workflow["jobs"]["publish"]["steps"]
                              if step.get("id") == "operation")
        # Detached OCR admission and correction are retired; retention remains
        # explicit rather than restarting a daily mutating journal.
        script = next(step["run"] for step in workflow["jobs"]["publish"]["steps"]
                      if step.get("id") == "operation")
        self.assertNotIn("OPERATION=auto\n", script)
        self.assertIn("Scheduled v3 retirement is disabled", script)
        self.assertNotIn("schedule", workflow[True])
        self.assertNotIn("OPERATION=correct", script)
        self.assertNotIn("cycle", workflow[True]["workflow_dispatch"]["inputs"]["operation"]["options"])
        ack_step = next(step for step in workflow["jobs"]["publish"]["steps"]
                        if step.get("id") == "ack")
        self.assertNotIn("operation == 'auto'", ack_step["if"])
        self.assertIn("complete=", ack_step["run"])
        self.assertIn("retire", workflow[True]["workflow_dispatch"]["inputs"]["operation"]["options"])
        self.assertIn("retire) ;;", operation_step["run"])
        for name in ('HF_S3_ACCESS_KEY_ID', 'HF_S3_SECRET_ACCESS_KEY'):
            value = operation_step['env'][name]
            self.assertIn('"migrate-derived"', value)
            self.assertIn('"resume-derived"', value)
            self.assertIn('"redirect-derived"', value)
            self.assertIn('"reconcile-derived-index"', value)
            self.assertIn('"reconcile-sidecar"', value)
            self.assertIn('"compact-legacy-history"', value)
            for operation in ('unify', 'remove-route', 'restore-route'):
                self.assertIn('"' + operation + '"', value)
            self.assertIn('secrets.' + name, value)
            # Existing migration previews still need S3 without apply. Only
            # the exact publication/preflight additions may depend on apply.
            original_ops, exact = value.split(', inputs.operation) || ', 1)
            self.assertNotIn('inputs.apply', original_ops)
            self.assertIn("inputs.apply && inputs.operation == 'publish-generation'", exact)
            self.assertIn("inputs.operation == 'verify-pages-lane' && !inputs.apply", exact)
        self.assertFalse(any(step.get("name", "").startswith("Retire acknowledged")
                             for step in workflow["jobs"]["publish"]["steps"]))
        env = {"GITHUB_ACTIONS": "true", "GITHUB_REPOSITORY": "anftm/pipeline", "GITHUB_RUN_ID": "123",
               "GITHUB_WORKFLOW": workflow["name"], "READER_V3_WRITE_PROTOCOL": publish.PROTOCOL,
               "GITHUB_WORKFLOW_REF": "anftm/pipeline/.github/workflows/reader-v3-publish.yml@refs/heads/main"}
        store = publish.CentralHubStore.__new__(publish.CentralHubStore)
        with patch.dict(os.environ, env):
            store.assert_serialized_writer(publish.PROTOCOL)
            with patch.dict(os.environ, {"GITHUB_REPOSITORY": "other/pipeline"}):
                with self.assertRaises(RuntimeError):
                    store.assert_serialized_writer(publish.PROTOCOL)
            with patch.dict(os.environ, {"GITHUB_WORKFLOW_REF": env["GITHUB_WORKFLOW_REF"].replace("main", "feature")}):
                with self.assertRaises(RuntimeError):
                    store.assert_serialized_writer(publish.PROTOCOL)

    def test_workflow_keeps_only_managed_dispatches_on_the_shared_web_batch_cli(self):
        import yaml
        root = Path(__file__).resolve().parents[1]
        source = (root / ".github/workflows/reader-v3-publish.yml").read_text()
        for retired in ("replace-exact-web-batch", "verify-exact-web-batch"):
            self.assertNotIn(retired, source)
        steps = yaml.safe_load(source)["jobs"]["publish"]["steps"]
        operation = next(step for step in steps if step.get("id") == "operation")
        readback = next(step for step in steps if "scripts.reader_web_batch_cli live" in step.get("run", ""))
        self.assertEqual(readback["if"],
                         "steps.operation.outputs.changed == 'true' && inputs.operation == 'replace-managed-web'")
        calls = [line.split()[4:6] for step in steps for line in step.get("run", "").splitlines()
                 if "python -B -m scripts.reader_web_batch_cli " in line]
        self.assertEqual(calls, [[mode, "--managed"] for mode in ("preflight", "apply", "live")])
        self.assertIn("scripts.reader_web_managed_prepare", operation["run"])

    def preview_candidate(self, source="a" * 64, key="repo\0book.pdf"):
        full = self.candidate(source, key)
        manifest = v3.decode((self.bundle / full["path"]).read_bytes())
        previews = [page for part in manifest["preview"]["partitions"]
                    for page in v3.decode((self.bundle / part["resource"]["path"]).read_bytes())["pages"]]
        spec = {"source_key": key, "source_sha256": source, "primary": manifest["primary"]["resource"],
                "previews": previews, "require_complete_preview": True}
        return v3.build_reading(spec, lambda ref: (self.bundle / ref["path"]).read_bytes(), self.bundle)[0]










    def test_candidate_read_cache_is_bounded_and_fresh_readback_detects_mutation(self):
        raw = b"12345"
        ref = publish.metadata(v3.shared.READER_ASSETS_BUCKET,
                               "objects/aa/" + "a" * 64 + "/" + "b" * 16 + "/preview/page-000001.png", raw)
        self.store.put_bytes(ref["bucket"], ref["path"], raw)
        reader = publish.CandidateReader(self.store, cache_bytes=5)
        with patch.object(self.store, "read_bytes", wraps=self.store.read_bytes) as read:
            self.assertEqual(reader(ref), raw)
            self.assertEqual(reader(ref), raw)
            self.assertEqual(read.call_count, 1)
        other = {**ref, "path": ref["path"].replace("000001", "000002")}
        self.store.put_bytes(other["bucket"], other["path"], raw)
        reader(other)
        self.assertEqual(reader.cached_bytes, 5)
        self.assertEqual(len(reader.cache), 1)
        self.store.put_bytes(ref["bucket"], ref["path"], b"bad")
        fresh = publish.CandidateReader(self.store)
        with self.assertRaisesRegex(ValueError, "checksum mismatch"):
            fresh(ref)
        reader.close()
        fresh.close()

    def test_dataset_reads_share_the_candidate_cache_and_preserve_exact_pins(self):
        raw = b"12345"
        primary = {"kind": "dataset-source", "repo": "VoiceOfML/books", "path": "folder/book.pdf",
                   "revision": "b" * 40, "sha256": hashlib.sha256(raw).hexdigest(),
                   "bytes": len(raw), "role": "runtime"}
        dataset_key = (primary["repo"], primary["path"], primary["revision"])
        preview = publish.metadata(v3.shared.READER_ASSETS_BUCKET,
                                   f"objects/aa/{'a' * 64}/{'b' * 16}/preview/page-000001.png", b"67890")
        bucket_key = (preview["bucket"], preview["path"])
        self.store.objects[bucket_key] = b"67890"
        reader = publish.CandidateReader(self.store, cache_bytes=len(raw))
        self.addCleanup(reader.close)
        with patch.object(publish, "read_dataset_primary", return_value=raw) as download:
            self.assertEqual(reader(primary), raw)
            self.assertEqual(reader(dict(primary)), raw)
            with self.assertRaisesRegex(ValueError, "conflicting pinned dataset source"):
                reader({**primary, "sha256": "c" * 64})
            download.assert_called_once_with(primary)
            self.assertEqual(reader(preview), b"67890")
            self.assertEqual(list(reader.cache), [bucket_key])
            self.assertEqual(reader(primary), raw)
            self.assertEqual(download.call_args_list, [call(primary), call(primary)])
        self.assertEqual(reader.cached_bytes, len(raw))
        self.assertEqual(reader.dataset_sources, {dataset_key: primary})
        self.assertEqual(reader.refs, {bucket_key: preview})
        self.assertEqual(reader.verified, {bucket_key})
        self.assertEqual(reader.read_stats, {"remote_reads": 3, "cache_hits": 1, "remote_bytes": 15})
        self.assertEqual(self.store.writes, [])


class CatalogPromotionTests(unittest.TestCase):
    def test_conditional_promotion_writes_proof_then_cas_and_only_reads_back_on_success(self):
        for lost in (False, True):
            with self.subTest(lost=lost):
                self.check_conditional_promotion(lost=lost)

    def check_conditional_promotion(self, *, lost):
        store = Store()
        base = {"version": 3, "kind": "reader-reading-catalog", "files": {}}
        previous = publish.commit_catalog(store, {**base, "parent_generation": None}, None, apply=True)["pointer"]
        old_path = previous["catalog"]["path"]
        candidate = {**base, "parent_generation": previous["generation"]}
        generation = text.digest(candidate)
        raw = publish.encode({**candidate, "generation": generation})
        path = f"reader-index/v3/generations/{generation}/catalog.json"
        history_path = f"reader-index/v3/promotions/{generation}.json"
        ref = publish.metadata(publish.ASSETS, path, raw)
        pointer = {**previous, "generation": generation, "catalog": ref, "resources": [ref]}
        now = "2026-01-02T00:00:00Z"
        history = {"version": 1, "kind": "reader-reading-promotion", "generation": generation,
                   "parent_generation": previous["generation"], "resources": [ref],
                   "acks": {"hf": False, "pages": False}, "retention_days": 1, "created_at": now}
        trace = Mock()
        trace.read.side_effect = store.read_bytes
        trace.put.side_effect = store.put_bytes
        trace.guard.side_effect = store.assert_serialized_writer
        trace.cas_read.return_value = (publish.encode(previous), '"etag"')

        def put_if_match(bucket, key, wire, etag):
            store.objects[bucket, key] = wire
            if lost:
                raise OSError("pointer response lost")

        trace.cas_put.side_effect = put_if_match
        with patch.object(publish.reader_lifecycle, "now_iso", return_value=now), patch.multiple(
                store, read_bytes=trace.read, put_bytes=trace.put, assert_serialized_writer=trace.guard,
                read_for_update=trace.cas_read, put_if_match=trace.cas_put, create=True):
            if lost:
                with self.assertRaisesRegex(OSError, "pointer response lost"):
                    publish.commit_catalog(store, candidate, previous, apply=True, conditional_pointer=True)
            else:
                report = publish.commit_catalog(store, candidate, previous, apply=True, conditional_pointer=True)
                self.assertEqual(report, {"generation": generation, "parent_generation": previous["generation"],
                                          "pointer": pointer, "files": 0, "applied": True})
        assets, current = publish.ASSETS, publish.POINTER
        old_reads = [call.read(assets, current), call.read(assets, old_path)]
        expected = [call.guard(publish.PROTOCOL), *old_reads,
                    call.read(assets, path), call.put(assets, path, raw), call.read(assets, path),
                    call.read(assets, history_path), call.put(assets, history_path, publish.encode(history)),
                    *old_reads, *old_reads, call.cas_read(assets, current),
                    call.cas_put(assets, current, publish.encode(pointer), '"etag"')]
        if not lost:
            expected.extend([call.read(assets, current), call.read(assets, path)])
        self.assertEqual(trace.mock_calls, expected)
        self.assertEqual(store.objects[assets, current], publish.encode(pointer))


class PublisherCliOrderTests(unittest.TestCase):
    def test_route_json_then_generation_then_wait_validation(self):
        with patch.object(publish, "CentralHubStore") as store, patch("httpx.Client") as client, \
                patch("sys.argv", ["publish_reader_v3.py", "verify-route", "--resource-json", "{"]):
            with self.assertRaises(json.JSONDecodeError):
                publish.main()
            store.assert_called_once_with()
            client.assert_not_called()
        args = ["publish_reader_v3.py", "verify-route", "--expected-parent", "short", "--wait-seconds", "1201"]
        with patch("sys.argv", args), patch.object(publish, "CentralHubStore"), \
                patch("httpx.Client") as client, patch.object(publish.text, "sha", wraps=text.sha) as sha:
            with self.assertRaises(ValueError):
                publish.main()
            sha.assert_called_once_with("short")
            client.assert_not_called()

    def test_reset_apply_fences_before_parsing_options(self):
        from scripts import reader_document_reset as reset

        trace = Mock()
        trace.store.return_value = Mock(spec=Store)
        trace.fence.return_value.check.side_effect = RuntimeError("producer window not drained")
        args = ["publish_reader_v3.py", "reset-documents", "--apply", "--resource-json", "{"]
        with patch("sys.argv", args), patch.object(publish, "CentralHubStore", trace.store), \
                patch.object(reset, "DocumentProducerFence", trace.fence), patch.object(reset, "withdraw", trace.withdraw):
            with self.assertRaisesRegex(RuntimeError, "producer window not drained"):
                publish.main()
        self.assertEqual(trace.mock_calls, [call.store(), call.store().assert_serialized_writer(publish.PROTOCOL),
                                            call.fence(), call.fence().check()])

    def test_consumer_refresh_reports_unknown_outcome_without_retry(self):
        from scripts import reader_page_consumer_refresh as refresh, reader_page_consumer_store as adapter

        plan = {"before": b"before", "after": b"after"}
        report = {"outcome": "unknown", "applied": False, "detail": "状态未知"}
        identities = {"v3_generation": "a" * 64, "old_root_sha256": "b" * 64}
        argv = ["publish_reader_v3.py", "refresh-reader-consumers", "--apply", "--resource-json", json.dumps(identities)]
        trace = Mock()
        trace.store.return_value = Mock(spec=Store)
        trace.client.return_value = Mock()
        trace.client.return_value.__enter__ = Mock()
        trace.client.return_value.__exit__ = Mock(return_value=False)
        trace.prepare.return_value = plan
        trace.apply.return_value = report
        with patch("sys.argv", argv), patch.object(publish, "CentralHubStore", trace.store), \
                patch.object(adapter, "ConditionalConsumerStore", trace.conditional), patch("httpx.Client", trace.client), \
                patch.object(refresh, "prepare", trace.prepare), patch.object(refresh, "apply", trace.apply), \
                patch("sys.stdout", new_callable=io.StringIO) as stdout:
            with self.assertRaisesRegex(RuntimeError, "history publication outcome requires inspection; do not retry"):
                publish.main()
            self.assertEqual(stdout.getvalue(), '{"applied": false, "detail": "状态未知", "outcome": "unknown"}\n')
        client = trace.client.return_value.__enter__.return_value
        conditional = trace.conditional.return_value
        kwargs = {"current_generation": identities["v3_generation"], "old_root_sha256": identities["old_root_sha256"]}
        self.assertEqual(trace.mock_calls, [
            call.store(), call.store().assert_serialized_writer(publish.PROTOCOL),
            call.conditional(trace.store.return_value), call.client(timeout=120, follow_redirects=True),
            call.client().__enter__(), call.prepare(conditional, client, **kwargs),
            call.apply(conditional, plan, client, **kwargs), call.client().__exit__(None, None, None)])


class AcknowledgeAllTests(unittest.TestCase):
    def setUp(self):
        self.store = Store()
        self.pointer = self.advance("first.epub")
        self.store.writes.clear()

    def advance(self, path):
        base = {"v": 1, "f": {"book": {"s": 2, "m": "e", "p": path}}}
        self.store.put_bytes(publish.ASSETS, "reader-index/reader_assets.json.gz",
                             gzip.compress(publish.encode(base), mtime=0))
        return publish.unify(self.store, apply=True)["pointer"]

    def receipt(self, store, surface, client):
        pointer, catalog = publish.current(store)
        return {"version": 1, "surface": surface, "active": True,
                "generation": pointer["generation"], "catalog_sha256": pointer["catalog"]["sha256"],
                "files": len(catalog["files"]), "projection_verified": True,
                "checked_url": "https://example.test/status"}

    def history(self, pointer):
        return json.loads(self.store.read_bytes(
            publish.ASSETS, f"reader-index/v3/promotions/{pointer['generation']}.json"))

    def test_both_consumers_acknowledge_one_generation_with_or_without_expected(self):
        for expected in (None, self.pointer["generation"]):
            with self.subTest(expected=expected), patch.object(
                    publish, "observe_consumer", side_effect=self.receipt):
                report = publish.acknowledge_all(
                    self.store, None, apply=True, timeout_seconds=0, expected_generation=expected)
            self.assertTrue(report["complete"])
            self.assertEqual(report["pending"], [])
            self.assertEqual(report["generation"], self.pointer["generation"])
            self.assertEqual({result["generation"] for result in report["consumers"].values()},
                             {self.pointer["generation"]})
            self.assertEqual(self.history(self.pointer)["acks"], {"hf": True, "pages": True})

    def test_pointer_advanced_before_acknowledgment_rejects_expected_generation(self):
        self.advance("second.epub")
        self.store.writes.clear()
        with patch.object(publish, "observe_consumer") as observe:
            with self.assertRaisesRegex(ValueError, "changed before acknowledgment"):
                publish.acknowledge_all(self.store, None, apply=True,
                                        expected_generation=self.pointer["generation"])
        observe.assert_not_called()
        self.assertEqual(self.store.writes, [])

    def test_pointer_advance_between_or_after_consumers_aborts(self):
        for advance_after in ("hf", "pages"):
            for explicit in (False, True):
                with self.subTest(advance_after=advance_after, explicit=explicit):
                    self.store = Store()
                    self.pointer = self.advance("first.epub")
                    acknowledge = publish.acknowledge
                    advanced = []

                    def ack(store, surface, receipt, *, apply=False):
                        result = acknowledge(store, surface, receipt, apply=apply)
                        if surface == advance_after:
                            advanced.append(self.advance("second.epub"))
                        return result

                    with patch.object(publish, "observe_consumer", side_effect=self.receipt) as observe, \
                            patch.object(publish, "acknowledge", side_effect=ack):
                        with self.assertRaisesRegex(ValueError, "changed during acknowledgment"):
                            publish.acknowledge_all(
                                self.store, None, apply=True, timeout_seconds=0,
                                expected_generation=self.pointer["generation"] if explicit else None)
                    self.assertEqual(observe.call_count, 1 if advance_after == "hf" else 2)
                    self.assertEqual(self.history(advanced[0])["acks"], {"hf": False, "pages": False})

    def test_pointer_advance_during_observation_prevents_acknowledgment(self):
        def observe(store, surface, client):
            receipt = self.receipt(store, surface, client)
            self.advance("second.epub")
            return receipt

        with patch.object(publish, "observe_consumer", side_effect=observe), \
                patch.object(publish, "acknowledge") as ack:
            with self.assertRaisesRegex(ValueError, "changed during acknowledgment"):
                publish.acknowledge_all(self.store, None, apply=True, timeout_seconds=0)
        ack.assert_not_called()
        self.assertEqual(self.history(self.pointer)["acks"], {"hf": False, "pages": False})

    def test_wrong_consumer_generation_remains_pending_without_writes(self):
        def observe(store, surface, client):
            return {**self.receipt(store, surface, client), "generation": "f" * 64}

        with patch.object(publish, "observe_consumer", side_effect=observe):
            report = publish.acknowledge_all(self.store, None, apply=True, timeout_seconds=0)
        self.assertFalse(report["complete"])
        self.assertEqual(report["pending"], ["hf", "pages"])
        self.assertEqual(report["reason"], "consumer-projection-timeout")
        self.assertEqual(self.store.writes, [])

    def test_no_current_generation_preserves_report_unless_expected(self):
        store = Store()
        report = publish.acknowledge_all(store, None, timeout_seconds=0)
        self.assertFalse(report["complete"])
        self.assertEqual(report["reason"], "no-current-generation")
        with self.assertRaisesRegex(ValueError, "changed before acknowledgment"):
            publish.acknowledge_all(store, None, expected_generation=self.pointer["generation"])

    def test_cli_passes_optional_expected_parent_to_acknowledge_all(self):
        for expected in (None, self.pointer["generation"]):
            argv = ["publish_reader_v3.py", "ack-all", "--apply"]
            if expected is not None:
                argv.extend(["--expected-parent", expected])
            with self.subTest(expected=expected), patch("sys.argv", argv), \
                    patch.object(publish, "CentralHubStore", return_value=self.store), \
                    patch("httpx.Client") as client, \
                    patch.object(publish, "acknowledge_all", return_value={}) as ack, \
                    patch("builtins.print"):
                publish.main()
            ack.assert_called_once_with(self.store, client.return_value.__enter__.return_value,
                                        apply=True, expected_generation=expected)


class ReplaceDerivedHistoryMainTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.output = Path(self.temp.name) / 'reports' / 'history.json'
        self.store = Store()
        self.generation = 'a' * 64
        self.mapping = {'derived/repo/' + 'b' * 32 + '/document.pdf':
                        'documents/pdf/repo/' + 'c' * 64 + '/document.pdf'}
        self.argv = ['publish_reader_v3.py', 'replace-derived-history', '--apply',
                     '--resource-json', json.dumps({'mapping': self.mapping,
                                                   'v3_generation': self.generation}),
                     '--expected-parent', 'd' * 64, '--output', str(self.output)]

    def run_outcome(self, outcome):
        from scripts import reader_page_history_publish as history
        from scripts import reader_page_history_store as history_store

        plan = {'reviewed': True}
        report = {'kind': 'reader-derived-pdf-history-publish-result',
                  'outcome': outcome, 'applied': outcome == 'applied', 'cas_attempts': 1,
                  'current_ack_verified_generation': self.generation,
                  'objects_deleted': False, 'deletion_authorized': False}
        observations = [
            {surface: {'generation': self.generation, 'surface': surface,
                       'projection_verified': True, 'checked_at': phase}
             for surface in ('hf', 'pages')}
            for phase in ('prepare', 'apply')]
        clients = [Mock(name='prepare_client'), Mock(name='apply_client')]
        targets = [Mock(name='prepare_target'), Mock(name='apply_target')]
        callbacks = []

        def prepare(store, mapping, *, api, current_ack_verified_generation, observe_consumers):
            callbacks.append(observe_consumers)
            self.assertEqual(observe_consumers(targets[0], current_ack_verified_generation),
                             observations[0])
            return plan

        def apply(store, reviewed, *, api, current_ack_verified_generation, observe_consumers):
            self.assertIs(reviewed, plan)
            self.assertIs(observe_consumers, callbacks[0])
            self.assertEqual(observe_consumers(targets[1], current_ack_verified_generation),
                             observations[1])
            self.assertFalse(self.output.exists())
            return report

        with patch('sys.argv', self.argv), \
                patch.object(publish, 'CentralHubStore', return_value=self.store) as central, \
                patch.object(publish, 'assert_writer', wraps=publish.assert_writer) as writer, \
                patch.object(history_store, 'ConditionalPageHistoryStore') as conditional, \
                patch('huggingface_hub.HfApi') as api, patch('httpx.Client') as client, \
                patch.object(publish, 'observe_consumer', side_effect=[
                    receipts[surface] for receipts in observations for surface in ('hf', 'pages')]) as observe, \
                patch.object(history, 'prepare', side_effect=prepare) as prepare_mock, \
                patch.object(history, 'apply', side_effect=apply) as apply_mock, \
                patch('builtins.print') as printed:
            client.return_value.__enter__.side_effect = clients
            if outcome == 'applied':
                publish.main()
            else:
                with self.assertRaisesRegex(
                        RuntimeError, 'history publication outcome requires inspection; do not retry'):
                    try:
                        publish.main()
                    except RuntimeError:
                        # The diagnostic must already be durable when main raises.
                        self.assertEqual(json.loads(self.output.read_bytes()), report)
                        raise
            self.assertEqual(json.loads(self.output.read_bytes()), report)
            central.assert_called_once_with()
            writer.assert_called_once_with(self.store)
            conditional.assert_called_once_with(self.store)
            api.assert_called_once()
            prepare_mock.assert_called_once_with(
                conditional.return_value, self.mapping, api=api.return_value,
                current_ack_verified_generation=self.generation, observe_consumers=callbacks[0])
            apply_mock.assert_called_once_with(
                conditional.return_value, plan, api=api.return_value,
                current_ack_verified_generation=self.generation, observe_consumers=callbacks[0])
            self.assertEqual(client.call_args_list,
                             [call(timeout=60, follow_redirects=True)] * 2)
            self.assertEqual(client.return_value.__exit__.call_count, 2)
            self.assertEqual(observe.call_args_list, [
                call(target, surface, active_client)
                for target, active_client in zip(targets, clients) for surface in ('hf', 'pages')])
            printed.assert_not_called()
        self.assertEqual(self.store.writes, [])

    def test_applied_forwards_options_and_observes_fresh_consumers_in_both_helpers(self):
        self.run_outcome('applied')

    def test_unknown_writes_report_before_raising_without_retry(self):
        self.run_outcome('unknown')

    def test_conflict_writes_report_before_raising_without_retry(self):
        self.run_outcome('conflict')

    def test_consumer_callback_rejects_either_surface_on_a_different_generation(self):
        from scripts import reader_page_history_publish as history
        from scripts import reader_page_history_store as history_store

        def prepare(store, mapping, *, api, current_ack_verified_generation, observe_consumers):
            observe_consumers(store, current_ack_verified_generation)

        for stale_surface in ('hf', 'pages'):
            with self.subTest(surface=stale_surface), patch('sys.argv', self.argv), \
                    patch.object(publish, 'CentralHubStore', return_value=self.store), \
                    patch.object(history_store, 'ConditionalPageHistoryStore'), \
                    patch('huggingface_hub.HfApi'), patch('httpx.Client'), \
                    patch.object(publish, 'observe_consumer', side_effect=[
                        {'generation': 'f' * 64 if surface == stale_surface else self.generation}
                        for surface in ('hf', 'pages')]) as observe, \
                    patch.object(history, 'prepare', side_effect=prepare) as prepare_mock, \
                    patch.object(history, 'apply') as apply_mock:
                with self.assertRaisesRegex(ValueError, 'history replacement consumer generation changed'):
                    publish.main()
                prepare_mock.assert_called_once()
                apply_mock.assert_not_called()
                self.assertEqual(observe.call_count, 2)
                self.assertFalse(self.output.exists())


if __name__ == "__main__":
    unittest.main()
