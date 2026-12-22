import gzip
import json
from pathlib import Path
import tempfile
from unittest import mock
import unittest

from scripts import search_static_assets as assets
from scripts.search_static_assets import S3StaticAssetStore
from tests.search_static_fixture import FakeS3Client, LostResponseError, live_observation, static_objects, write_static_output


class StaticAssetRuleTests(unittest.TestCase):
    def test_path_rules_match_hf_space_cdn_contract(self):
        for path in ("app.0123456789ab.js", "style.abcdef123456.css", "reader/core/x.1234567890ab.mjs",
                     "vendor/pdf.min.3a88402882cf.mjs",
                     "vendor/ruffle/release-0123456789ab/ruffle.js",
                     "vendor/djvu-rs-reader/release-0123456789ab-abcdef123456/scalar/djvu_rs_bg.wasm"):
            with self.subTest(path=path):
                self.assertTrue(assets.is_immutable_static_path(path))
                self.assertTrue(assets.is_cdn_static_asset_path(path))
                self.assertTrue(assets.is_asset_key(path))
                self.assertTrue(assets.is_asset_key(path + ".gz"))
        for path in ("reader.html", "index.html", "sw.js", "manifest.json", "icons/icon-192.png",
                     "../app.0123456789ab.js", "app.0123456789ab.js/../../x", "app.js",
                     "vendor/other/release-0123456789ab/ruffle.js"):
            with self.subTest(path=path):
                self.assertFalse(assets.is_immutable_static_path(path))
        self.assertTrue(assets.is_cdn_static_asset_path("reader.html"))
        self.assertTrue(assets.is_asset_key("reader.html"))
        self.assertFalse(assets.is_asset_key("reader.html.gz"))
        self.assertFalse(assets.is_asset_key("manifests/space/" + "a" * 40 + ".json"))

    def test_scan_filters_ignored_files_and_gzips_immutable_assets(self):
        with tempfile.TemporaryDirectory() as directory:
            root = write_static_output(directory)
            scan = assets.scan_static_output(root)
            expected_raw = static_objects()
            self.assertEqual(set(scan), set(expected_raw) | {key + ".gz" for key in expected_raw if key != "reader.html"})
            self.assertNotIn("index.html", scan)
            self.assertNotIn("sw.js", scan)
            self.assertNotIn("reader.html.gz", scan)
            for key, raw in expected_raw.items():
                self.assertEqual(scan[key], raw)
                if key != "reader.html":
                    self.assertEqual(gzip.decompress(scan[key + ".gz"]), raw)
                    self.assertEqual(scan[key + ".gz"][:4], b"\x1f\x8b\x08\x00")
            self.assertEqual(assets.gzip_bytes(b"abc"), gzip.compress(b"abc", compresslevel=9, mtime=0))

    def test_scan_rejects_missing_shell_symlinks_and_oversize_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_static_output(root)
            (root / "reader.html").unlink()
            with self.assertRaisesRegex(ValueError, "reader.html"):
                assets.scan_static_output(root)
        with tempfile.TemporaryDirectory() as directory:
            root = write_static_output(directory)
            (root / "link.0123456789ab.js").symlink_to(root / "app.0123456789ab.js")
            with self.assertRaisesRegex(ValueError, "symlink|non-regular"):
                assets.scan_static_output(root)
        with tempfile.TemporaryDirectory() as directory:
            root = write_static_output(directory)
            (root / "app.0123456789ab.js").unlink()
            with self.assertRaisesRegex(ValueError, "app bundle"):
                assets.scan_static_output(root)

    def test_manifest_validation_rejects_bad_identity_and_structure(self):
        objects = {key: value for key, value in static_objects().items()}
        objects.update({key + ".gz": assets.gzip_bytes(value) for key, value in static_objects().items()
                        if key != "reader.html"})
        manifest = assets.make_manifest("a" * 40, objects)
        assets.validate_manifest(manifest, "a" * 40)
        for mutation in (
            lambda value: value.update(version=2),
            lambda value: value.update(kind="other"),
            lambda value: value.update(bucket="vomebook/search-data-v1"),
            lambda value: value.update(space_revision="c" * 40),
            lambda value: value["assets"].pop("reader.html"),
            lambda value: value["assets"].pop("app.0123456789ab.js.gz"),
            lambda value: value["assets"]["reader.html"].update(bytes=0),
            lambda value: value["assets"]["app.0123456789ab.js"].update(sha256="bad"),
            lambda value: value["assets"].update({"bad/path.js": {"sha256": "a" * 64, "bytes": 1}}),
            lambda value: value["assets"].update({"reader.html.gz": {"sha256": "a" * 64, "bytes": 1}}),
        ):
            candidate = json.loads(json.dumps(manifest))
            mutation(candidate)
            with self.assertRaises(ValueError):
                assets.validate_manifest(candidate, "a" * 40)

    def test_manifest_canonical_json_and_github_output(self):
        self.assertEqual(assets.canonical({"b": 1, "a": [2, 3]}), b'{"a":[2,3],"b":1}')
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "github-output"
            assets._write_github_output(str(output), {"ready": True, "should_publish": False,
                                                       "revision": "a" * 40, "generation": None, "reason": "x\ny"})
            self.assertEqual(output.read_text(), "ready=true\nshould_publish=false\nrevision=" + "a" * 40 +
                             "\ngeneration=\nreason=x y\n")


class StaticStoreTests(unittest.TestCase):
    def setUp(self):
        self.client = FakeS3Client()
        self.store = S3StaticAssetStore(self.client)

    def test_inventory_metadata_and_pagination(self):
        self.client.seed("reader.html", b"r", mtime=100)
        self.client.seed("app.0123456789ab.js", b"a", mtime=200)
        self.client.seed("app.0123456789ab.js.gz", b"g", mtime=300)
        items = self.store.inventory()
        self.assertEqual([item["key"] for item in items],
                         ["app.0123456789ab.js", "app.0123456789ab.js.gz", "reader.html"])
        self.assertEqual([item["size"] for item in items], [1, 1, 1])
        self.assertTrue(all(isinstance(item["mtime"], int) for item in items))
        self.client.page_size = 1
        self.assertEqual(len(self.store.inventory()), 3)

    def test_inventory_rejects_incomplete_and_repeated_pages(self):
        self.client.list_objects_v2 = lambda **kwargs: {"Contents": [], "IsTruncated": "false"}
        with self.assertRaisesRegex(ValueError, "completeness"):
            self.store.inventory()
        self.client.list_objects_v2 = lambda **kwargs: {"Contents": [], "IsTruncated": True}
        with self.assertRaisesRegex(ValueError, "pagination"):
            self.store.inventory()
        calls = []

        def repeated(**kwargs):
            calls.append(kwargs)
            return {"Contents": [], "IsTruncated": True, "NextContinuationToken": "same"}
        self.client.list_objects_v2 = repeated
        with self.assertRaisesRegex(ValueError, "repeated"):
            self.store.inventory()
        self.assertEqual(len(calls), 2)

    def test_store_rejects_namespace_escape_and_mutable_delete(self):
        for key in ("../x", "data/search_data.json.gz", "manifests/space/not-a-sha.json", "other/file.js"):
            with self.subTest(key=key):
                with self.assertRaises(ValueError):
                    self.store.head(key)
        for key in ("reader.html", "manifests/space/" + "a" * 40 + ".json", "notes/readme.txt"):
            with self.subTest(key=key):
                with self.assertRaises(ValueError):
                    self.store.delete({"key": key, "etag": '"x"', "size": 1, "mtime": 1})
        with self.assertRaisesRegex(ValueError, "reader.html"):
            self.store.replace("app.0123456789ab.js", b"x", "application/javascript", {
                "key": "app.0123456789ab.js", "etag": '"x"', "size": 1, "mtime": 1})

    def test_conditional_create_read_replace_and_delete_stop_on_changed_identity(self):
        self.store.create("app.0123456789ab.js", b"one", "application/javascript")
        meta = self.store.head("app.0123456789ab.js")
        self.assertEqual(self.store.read("app.0123456789ab.js", meta), b"one")
        with self.assertRaises(Exception):
            self.store.create("app.0123456789ab.js", b"two", "application/javascript")
        self.store.create("reader.html", b"r1", "text/html")
        meta = self.store.head("reader.html")
        self.store.replace("reader.html", b"r2", "text/html", meta)
        self.assertEqual(self.store.read("reader.html"), b"r2")
        self.store.create("app.0123456789ab.js.gz", b"gz", "application/gzip")
        meta = self.store.head("app.0123456789ab.js.gz")
        self.client.seed("app.0123456789ab.js.gz", b"changed", mtime=meta["mtime"])
        with self.assertRaisesRegex(ValueError, "identity changed"):
            self.store.delete(meta)
        self.assertIn("app.0123456789ab.js.gz", self.client.objects)

    def test_read_rejects_oversize_and_changed_etag(self):
        self.store.create("app.0123456789ab.js", b"one", "application/javascript")
        meta = self.store.head("app.0123456789ab.js")
        with self.assertRaisesRegex(ValueError, "read limit"):
            self.store.read("app.0123456789ab.js", meta, max_bytes=2)
        self.client.seed("app.0123456789ab.js", b"two", mtime=meta["mtime"])
        with self.assertRaises(Exception):
            self.store.read("app.0123456789ab.js", meta)


class StaticPublishTests(unittest.TestCase):
    def setUp(self):
        self.client = FakeS3Client()
        self.store = S3StaticAssetStore(self.client)
        self.revision = "a" * 40
        self.generation = "b" * 64

    def publish(self, root, revision=None, generation=None):
        return assets.publish_assets(self.store, root, revision or self.revision, generation or self.generation)

    def test_publish_fresh_bucket_manifest_readback_and_reuse(self):
        with tempfile.TemporaryDirectory() as directory:
            root = write_static_output(directory)
            receipt = self.publish(root)
            self.assertEqual(receipt["kind"], "search-static-assets-publish")
            self.assertEqual(receipt["manifest_key"], "manifests/space/" + self.revision + ".json")
            self.assertEqual(receipt["manifest_action"], "uploaded")
            self.assertEqual(len(receipt["uploaded"]), receipt["asset_count"])
            self.assertEqual(receipt["uploaded"][0], "app.0123456789ab.js")
            self.assertIn("reader.html", receipt["actions"])
            self.assertEqual(receipt["actions"]["reader.html"], "uploaded")
            manifest, raw = assets.read_manifest(self.store, self.revision)
            self.assertEqual(raw, assets.canonical(manifest))
            self.assertEqual(manifest["space_revision"], self.revision)
            self.assertIn("app.0123456789ab.js.gz", manifest["assets"])
            puts_after_first = len(self.client.puts)
            second = self.publish(root)
            self.assertEqual(second["manifest_action"], "reused")
            self.assertEqual(second["uploaded"], [])
            self.assertEqual(second["replaced"], [])
            self.assertEqual(second["reused_count"], receipt["asset_count"])
            self.assertEqual(len(self.client.puts), puts_after_first)

    def test_existing_equivalent_gzip_is_preserved_and_recorded(self):
        with tempfile.TemporaryDirectory() as directory:
            root = write_static_output(directory)
            raw = static_objects()["app.0123456789ab.js"]
            alternative = gzip.compress(raw, compresslevel=1, mtime=123)
            self.assertNotEqual(alternative, assets.gzip_bytes(raw))
            self.client.seed("app.0123456789ab.js.gz", alternative, "application/gzip")
            receipt = self.publish(root)
            self.assertEqual(receipt["actions"]["app.0123456789ab.js.gz"], "reused")
            self.assertEqual(self.client.objects["app.0123456789ab.js.gz"]["data"], alternative)
            manifest, _ = assets.read_manifest(self.store, self.revision)
            self.assertEqual(manifest["assets"]["app.0123456789ab.js.gz"]["sha256"], assets.sha256(alternative))
            self.assertEqual(self.publish(root)["manifest_action"], "reused")

    def test_reader_html_is_replaced_only_by_conditional_cas(self):
        with tempfile.TemporaryDirectory() as directory:
            root = write_static_output(directory)
            self.publish(root, revision="a" * 40)
            old_meta = self.store.head("reader.html")
            write_static_output(root, {**static_objects(reader=b"<html>new reader</html>\n"),
                                       "app.0123456789ab.js": static_objects()["app.0123456789ab.js"]})
            receipt = self.publish(root, revision="d" * 40)
            self.assertEqual(receipt["actions"]["reader.html"], "replaced")
            self.assertEqual(receipt["uploaded"], [])
            self.assertEqual(receipt["replaced"], ["reader.html"])
            self.assertEqual(self.store.read("reader.html"), b"<html>new reader</html>\n")
            self.assertNotEqual(self.store.head("reader.html")["etag"], old_meta["etag"])
            reader_puts = [entry for entry in self.client.puts if entry[0] == "reader.html"]
            self.assertEqual(len(reader_puts), 2)
            self.assertEqual(reader_puts[0][2:], ("*", None))
            self.assertIsNotNone(reader_puts[1][3])
            self.assertIsNone(reader_puts[1][2])
            # Rebuilding the same revision with different reader.html must fail
            # before any read/write mutation of the existing owner.
            before = len(self.client.puts)
            write_static_output(root, {**static_objects(reader=b"<html>again</html>\n")})
            with self.assertRaisesRegex(ValueError, "manifest differs"):
                self.publish(root, revision="d" * 40)
            self.assertEqual(len(self.client.puts), before)
            self.assertEqual(self.store.read("reader.html"), b"<html>new reader</html>\n")

    def test_existing_manifest_mismatch_fails_before_any_mutation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = write_static_output(directory)
            self.publish(root)
            puts_before = len(self.client.puts)
            reader_before = self.store.read("reader.html")
            write_static_output(root, {**static_objects(reader=b"<html>changed</html>\n")})
            with self.assertRaisesRegex(ValueError, "manifest differs"):
                self.publish(root)
            self.assertEqual(len(self.client.puts), puts_before)
            self.assertEqual(self.store.read("reader.html"), reader_before)

    def test_immutable_collision_and_corrupt_gzip_fail_without_overwrite(self):
        with tempfile.TemporaryDirectory() as directory:
            root = write_static_output(directory)
            key = "app.0123456789ab.js"
            self.client.seed(key, b"different")
            with self.assertRaisesRegex(ValueError, "immutable static object differs"):
                self.publish(root)
            self.assertEqual(self.client.objects[key]["data"], b"different")
        with tempfile.TemporaryDirectory() as directory:
            root = write_static_output(directory)
            key = "app.0123456789ab.js.gz"
            self.client = FakeS3Client()
            self.store = S3StaticAssetStore(self.client)
            self.client.seed(key, b"not gzip")
            with self.assertRaisesRegex(ValueError, "not valid gzip"):
                self.publish(root)
            self.assertEqual(self.client.objects[key]["data"], b"not gzip")

    def test_lost_create_response_is_recovered_by_readback_not_replayed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = write_static_output(directory)
            key = "style.abcdef123456.css"
            self.client.fail_after_put.add(key)
            receipt = self.publish(root)
            self.assertEqual(receipt["actions"][key], "recovered")
            self.assertEqual(sum(1 for item in self.client.puts if item[0] == key), 1)

    def test_bad_generation_and_bad_output_rejected_before_construct_store(self):
        with tempfile.TemporaryDirectory() as directory:
            root = write_static_output(directory)
            with self.assertRaisesRegex(ValueError, "generation"):
                self.publish(root, generation="bad")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "empty"
            root.mkdir()
            with self.assertRaises(ValueError):
                self.publish(root)

    def test_status_requires_complete_manifest_and_live_app(self):
        observation = live_observation(self.revision, self.generation)
        with tempfile.TemporaryDirectory() as directory:
            root = write_static_output(directory)
            status = assets.build_status(self.store, observation)
            self.assertTrue(status["should_publish"])
            self.assertEqual(status["reason"], "manifest-missing")
            self.publish(root)
            status = assets.build_status(self.store, observation)
            self.assertFalse(status["should_publish"])
            self.assertEqual(status["reason"], "manifest-complete")
            self.assertEqual(status["asset_count"], 1 + 2 * (len(static_objects()) - 1))
            forced = assets.build_status(self.store, observation, force=True)
            self.assertTrue(forced["should_publish"])
            self.assertEqual(forced["reason"], "forced")
            missing_key = "style.abcdef123456.css.gz"
            del self.client.objects[missing_key]
            status = assets.build_status(self.store, observation)
            self.assertTrue(status["should_publish"])
            self.assertEqual(status["reason"], "bucket-assets-incomplete")
            self.assertEqual(status["missing_assets"], [missing_key])
            self.publish(root)
            other = live_observation(self.revision, self.generation, current_app="app.ffffffffffff.js")
            self.assertEqual(assets.build_status(self.store, other)["reason"], "live-app-not-in-manifest")
            self.assertFalse(assets.build_status(self.store, live_observation(ready=False))["should_publish"])

    def test_verify_publication_fetches_signed_targets_and_checks_digests(self):
        observation = live_observation(self.revision, self.generation)
        with tempfile.TemporaryDirectory() as directory:
            root = write_static_output(directory)
            self.publish(root)
            manifest, _ = assets.read_manifest(self.store, self.revision)
        raw_app = static_objects()["app.0123456789ab.js"]
        raw_reader = static_objects()["reader.html"]
        targets = {
            "/static/app.0123456789ab.js": "https://cdn.hf.co/app.gz",
            "/static/reader.html": "https://cdn.hf.co/reader.html",
        }
        bodies = {
            "https://cdn.hf.co/app.gz": gzip.compress(raw_app, compresslevel=1, mtime=0),
            "https://cdn.hf.co/reader.html": raw_reader,
        }
        with mock.patch.object(assets, "_http_json", return_value={"assets": targets}) as http_json, \
             mock.patch.object(assets, "_http_get", side_effect=lambda url, **kwargs: bodies[url]) as http_get:
            receipt = assets.verify_publication(self.store, observation, self.revision, self.generation)
        self.assertEqual(receipt["kind"], "search-static-assets-verify")
        self.assertEqual(receipt["current_apps"], ["app.0123456789ab.js"])
        self.assertEqual(receipt["verified_assets"], ["app.0123456789ab.js", "reader.html"])
        self.assertEqual(receipt["manifest_sha256"], assets.sha256(assets.canonical(manifest)))
        self.assertEqual(http_json.call_count, 1)
        self.assertEqual(http_get.call_count, 2)
        self.assertIn("compressed=true", http_json.call_args.args[0])
        with mock.patch.object(assets, "_http_json", return_value={"assets": targets}), \
             mock.patch.object(assets, "_http_get", side_effect=lambda url, **kwargs: b"tampered"):
            with self.assertRaisesRegex(ValueError, "digest differs"):
                assets.verify_publication(self.store, observation, self.revision, self.generation)
        with mock.patch.object(assets, "_http_json", return_value={"assets": {}}), \
             mock.patch.object(assets, "_http_get") as http_get:
            with self.assertRaisesRegex(ValueError, "did not resolve"):
                assets.verify_publication(self.store, observation, self.revision, self.generation)
            self.assertFalse(http_get.called)
        with self.assertRaisesRegex(ValueError, "not ready"):
            assets.verify_publication(self.store, live_observation(ready=False), self.revision, self.generation)
        with self.assertRaisesRegex(ValueError, "revision changed"):
            assets.verify_publication(self.store, observation, "c" * 40, self.generation)
        with self.assertRaisesRegex(ValueError, "generation changed"):
            assets.verify_publication(self.store, observation, self.revision, "c" * 64)


    def test_wait_for_ready_observation_retries_transient_reads_then_returns(self):
        results = [
            {"ready": False, "reason": "root-app-asset-missing"},
            RuntimeError("transient HTTP failure"),
            {"ready": True, "reason": "ready", "revision": "a" * 40},
        ]
        def fetch():
            item = results.pop(0)
            if isinstance(item, Exception):
                raise item
            return item
        ticks = iter([0.0, 0.0, 1.0])
        sleeps = []
        observation = assets.wait_for_ready_observation(
            10, fetch=fetch, monotonic=lambda: next(ticks), sleep=sleeps.append)
        self.assertTrue(observation["ready"])
        self.assertEqual(sleeps, [5.0, 5.0])
        # A non-transient reason is returned immediately without waiting.
        self.assertEqual(assets.wait_for_ready_observation(
            10, fetch=lambda: {"ready": False, "reason": "other"}, sleep=lambda _: self.fail("slept")),
            {"ready": False, "reason": "other"})
        for value in (-1, 301, "5"):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, "wait"):
                    assets.wait_for_ready_observation(value)

    def test_wait_for_ready_observation_times_out_without_blind_polling(self):
        ticks = iter([0.0, 0.0, 10.0])
        sleeps = []
        observation = assets.wait_for_ready_observation(
            10,
            fetch=lambda: {"ready": False, "reason": "runtime-not-running"},
            monotonic=lambda: next(ticks), sleep=sleeps.append)
        self.assertEqual(observation["reason"], "runtime-not-running")
        self.assertEqual(sleeps, [5.0])
        with self.assertRaisesRegex(RuntimeError, "HTTP"):
            assets.wait_for_ready_observation(
                0, fetch=lambda: (_ for _ in ()).throw(RuntimeError("HTTP outage")))

    def test_live_observation_parses_runtime_repo_generation_and_root_shell(self):
        runtime = {"stage": "RUNNING", "sha": "a" * 40}
        info = {"sha": "a" * 40}
        generation = {"generation": "b" * 64, "surface": "space", "verified": True}
        html = b'<script src="/static/app.0123456789ab.js"></script><link href="/static/sw.js">'
        with mock.patch.object(assets, "_http_json", side_effect=[runtime, info, generation]), \
             mock.patch.object(assets, "_http_get", return_value=html) as http_get:
            observation = assets.fetch_live_observation()
        self.assertIn("sw-shell=1", http_get.call_args.args[0])
        self.assertTrue(observation["ready"])
        self.assertEqual(observation["revision"], "a" * 40)
        self.assertEqual(observation["generation"], "b" * 64)
        self.assertEqual(observation["root_assets"], ["app.0123456789ab.js"])
        self.assertEqual(observation["current_apps"], ["app.0123456789ab.js"])
        with mock.patch.object(assets, "_http_json", side_effect=[{"stage": "RUNNING", "sha": "c" * 40}, info, generation]), \
             mock.patch.object(assets, "_http_get", return_value=html):
            self.assertEqual(assets.fetch_live_observation()["reason"], "runtime-revision-not-current")
        with mock.patch.object(assets, "_http_json", side_effect=[runtime, info, {**generation, "verified": False}]), \
             mock.patch.object(assets, "_http_get", return_value=html):
            self.assertEqual(assets.fetch_live_observation()["reason"], "generation-not-verified")
        with mock.patch.object(assets, "_http_json", side_effect=[runtime, info, generation]), \
             mock.patch.object(assets, "_http_get", return_value=b"<html></html>"):
            self.assertEqual(assets.fetch_live_observation()["reason"], "root-app-asset-missing")


if __name__ == "__main__":
    unittest.main()
