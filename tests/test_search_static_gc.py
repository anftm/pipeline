import json
from pathlib import Path
import tempfile
from unittest import mock
import unittest

from scripts import search_static_assets as assets
from scripts import search_static_gc as gc
from scripts.search_static_assets import S3StaticAssetStore
from tests.search_static_fixture import FakeS3Client, LostResponseError, live_observation, static_objects, write_static_output


END = 1_900_000_000
DAY = 86400


class StaticGCTests(unittest.TestCase):
    def setUp(self):
        self.client = FakeS3Client(now=END)
        self.store = S3StaticAssetStore(self.client)
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def publish(self, revision, app_hash, reader, when):
        self.client.now = when
        out = self.root / ("build-" + revision[:8] + "-" + str(when))
        write_static_output(out, static_objects(
            app_hash=app_hash,
            reader=reader,
            app=f"console.log('{app_hash}');\n".encode(),
        ))
        return assets.publish_assets(self.store, out, revision, "b" * 64)

    def three_revisions(self):
        self.revision = "c" * 40
        self.publish("a" * 40, "aaaaaaaaaaaa", b"<html>A</html>\n", END - 40 * DAY)
        self.publish("b" * 40, "bbbbbbbbbbbb", b"<html>B</html>\n", END - 20 * DAY)
        self.publish(self.revision, "cccccccccccc", b"<html>C</html>\n", END - DAY)
        return live_observation(self.revision, "b" * 64, current_app="app.cccccccccccc.js")

    def test_plan_retains_latest_and_live_roots_and_grace_period(self):
        observation = self.three_revisions()
        # Old unreferenced assets and a recent unreferenced pair plus unknown metadata.
        self.client.seed("app.aaaaaaaaaaaa.js", self.client.objects["app.aaaaaaaaaaaa.js"]["data"],
                         mtime=END - 40 * DAY)
        old_orphan = "style.111111111111.css"
        old_orphan_gz = old_orphan + ".gz"
        recent_orphan = "style.222222222222.css"
        recent_orphan_gz = recent_orphan + ".gz"
        boundary_orphan = "style.333333333333.css"
        boundary_orphan_gz = boundary_orphan + ".gz"
        cutoff = END - (1 * DAY + 1)
        for key, when in ((old_orphan, END - 40 * DAY), (old_orphan_gz, END - 40 * DAY),
                          (recent_orphan, cutoff + 1), (recent_orphan_gz, cutoff + 1),
                          (boundary_orphan, cutoff), (boundary_orphan_gz, cutoff)):
            self.client.seed(key, b"orphan", mtime=when)
        self.client.seed("notes/readme.txt", b"unknown", mtime=END - 90 * DAY)
        plan = gc.build_plan(self.store, observation, END)
        self.assertEqual(plan["kind"], "search-static-assets-gc-plan")
        self.assertEqual([item["space_revision"] for item in plan["retained_manifests"]], ["b" * 40, self.revision])
        self.assertEqual(plan["root_asset_count"], 19)
        self.assertEqual(plan["retention_days"], 1)
        candidate_keys = {item["key"] for item in plan["candidates"]}
        self.assertEqual(candidate_keys, {
            "app.aaaaaaaaaaaa.js", "app.aaaaaaaaaaaa.js.gz",
            old_orphan, old_orphan_gz,
            boundary_orphan, boundary_orphan_gz,
        })
        # Shared assets from the retained manifests and recent orphans stay.
        self.assertNotIn(recent_orphan, candidate_keys)
        self.assertNotIn(recent_orphan_gz, candidate_keys)
        self.assertNotIn("app.bbbbbbbbbbbb.js", candidate_keys)
        self.assertNotIn("app.cccccccccccc.js", candidate_keys)
        self.assertNotIn("reader.html", candidate_keys)
        self.assertIn("notes/readme.txt", plan["untracked_keys"])
        self.assertEqual(plan["protected_recent_count"], 2)
        self.assertEqual(plan["candidate_count"], len(candidate_keys))
        self.assertEqual(plan["candidate_bytes"], sum(item["size"] for item in plan["candidates"]))
        receipt = gc.apply_plan(self.store, plan)
        self.assertEqual(receipt["kind"], "search-static-assets-gc-result")
        self.assertEqual(receipt["deleted_count"], len(candidate_keys))
        self.assertEqual(receipt["freed_bytes"], plan["candidate_bytes"])
        for key in candidate_keys:
            self.assertNotIn(key, self.client.objects)
        for key in ("reader.html", recent_orphan, recent_orphan_gz, "notes/readme.txt",
                    "app.bbbbbbbbbbbb.js", "app.cccccccccccc.js",
                    "manifests/space/" + "a" * 40 + ".json"):
            self.assertIn(key, self.client.objects)

    def test_live_revision_outside_latest_manifests_is_still_rooted(self):
        # A is old but is the live revision, so it is retained in addition to B and C.
        self.publish("a" * 40, "aaaaaaaaaaaa", b"<html>A</html>\n", END - 40 * DAY)
        self.publish("b" * 40, "bbbbbbbbbbbb", b"<html>B</html>\n", END - 30 * DAY)
        self.publish("c" * 40, "cccccccccccc", b"<html>C</html>\n", END - 20 * DAY)
        observation = live_observation("a" * 40, "b" * 64, current_app="app.aaaaaaaaaaaa.js")
        plan = gc.build_plan(self.store, observation, END)
        self.assertEqual([item["space_revision"] for item in plan["retained_manifests"]],
                         ["a" * 40, "b" * 40, "c" * 40])
        self.assertNotIn("app.aaaaaaaaaaaa.js", {item["key"] for item in plan["candidates"]})
        self.assertNotIn("app.aaaaaaaaaaaa.js.gz", {item["key"] for item in plan["candidates"]})
        self.assertEqual(plan["candidates"], [])

    def test_plan_refuses_missing_live_manifest_and_incomplete_roots(self):
        self.publish("a" * 40, "aaaaaaaaaaaa", b"<html>A</html>\n", END - 40 * DAY)
        with self.assertRaisesRegex(ValueError, "no static manifest"):
            gc.build_plan(self.store, live_observation("b" * 40, "b" * 64, current_app="app.bbbbbbbbbbbb.js"), END)
        observation = live_observation("a" * 40, "b" * 64, current_app="app.aaaaaaaaaaaa.js")
        with self.assertRaisesRegex(ValueError, "not ready"):
            gc.build_plan(self.store, live_observation(ready=False), END)
        with self.assertRaisesRegex(ValueError, "changed before"):
            gc.build_plan(self.store, observation, END, expected_revision="b" * 40)
        self.client.seed("app.aaaaaaaaaaaa.js.gz", b"missing-shape", mtime=END - 40 * DAY)
        with self.assertRaisesRegex(ValueError, "retained static root is incomplete"):
            gc.build_plan(self.store, observation, END)

    def test_plan_rejects_invalid_arguments_and_unknown_manifest_content(self):
        observation = self.three_revisions()
        for kwargs in ({"retention_days": 0}, {"retention_days": 400}, {"keep_manifests": 0}, {"keep_manifests": 9}):
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ValueError):
                    gc.build_plan(self.store, observation, END, **kwargs)
        with self.assertRaisesRegex(ValueError, "timestamp"):
            gc.build_plan(self.store, observation, -1)
        manifest_key = "manifests/space/" + self.revision + ".json"
        self.client.seed(manifest_key, b'{"bad":true}', mtime=END)
        with self.assertRaises(ValueError):
            gc.build_plan(self.store, observation, END)

    def test_apply_stops_when_candidate_identity_changed_before_delete(self):
        observation = self.three_revisions()
        self.client.seed("style.111111111111.css", b"orphan", mtime=END - 40 * DAY)
        plan = gc.build_plan(self.store, observation, END)
        candidate = plan["candidates"][0]
        self.client.seed(candidate["key"], b"changed", mtime=candidate["mtime"])
        with self.assertRaisesRegex(ValueError, "identity changed"):
            gc.apply_plan(self.store, plan)
        self.assertIn(candidate["key"], self.client.objects)
        self.assertEqual(self.client.deletes, [])
        # A plan candidate outside the asset namespace is refused before delete.
        bad = json.loads(json.dumps(plan))
        bad["candidates"] = [{"key": "reader.html", "etag": '"x"', "size": 1, "mtime": 1}]
        with self.assertRaisesRegex(ValueError, "not deletable"):
            gc.apply_plan(self.store, bad)

    def test_apply_stops_on_unknown_delete_outcome_without_replay(self):
        observation = self.three_revisions()
        self.client.seed("style.111111111111.css", b"orphan", mtime=END - 40 * DAY)
        self.client.seed("style.222222222222.css", b"orphan2", mtime=END - 40 * DAY)
        plan = gc.build_plan(self.store, observation, END)
        first, second = plan["candidates"][0], plan["candidates"][1]
        self.client.fail_after_delete.add(first["key"])
        with self.assertRaises(LostResponseError):
            gc.apply_plan(self.store, plan)
        self.assertEqual(self.client.deletes, [(first["key"], first["etag"])])
        self.assertNotIn(first["key"], self.client.objects)
        self.assertIn(second["key"], self.client.objects)

    def test_preview_cli_writes_plan_without_deleting(self):
        observation = self.three_revisions()
        receipt_path = self.root / "gc.json"
        with mock.patch.object(assets, "fetch_live_observation", return_value=observation), \
             mock.patch.object(assets.S3StaticAssetStore, "from_env", return_value=self.store):
            code = gc.main(["--mode", "preview", "--receipt", str(receipt_path)])
        self.assertEqual(code, 0)
        plan = json.loads(receipt_path.read_text())
        self.assertEqual(plan["kind"], "search-static-assets-gc-plan")
        self.assertEqual(self.client.deletes, [])
        self.assertEqual(plan["candidates"], [])


if __name__ == "__main__":
    unittest.main()
