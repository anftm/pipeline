import copy
import gzip
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, call, patch

from scripts import publish_reader_v3 as publication
from scripts import reader_assets
from scripts import reader_gc_retirement as retirement
from scripts import reader_native_reclaim as reclaim
from scripts import pilot_text_stream as text


ASSETS = reclaim.ASSETS


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def keys_digest(keys):
    return sha("\n".join(sorted(keys)).encode())


class Store:
    def __init__(self):
        self.objects = {}
        self.writes = []

    def read_bytes(self, bucket, path):
        key = (bucket, path)
        if key not in self.objects:
            raise FileNotFoundError(path)
        return self.objects[key]

    def put_bytes(self, bucket, path, raw):
        self.objects[(bucket, path)] = raw
        self.writes.append((bucket, path))

    def digest(self, bucket, path, expected_bytes=None):
        raw = self.read_bytes(bucket, path)
        if expected_bytes is not None and len(raw) != expected_bytes:
            raise ValueError("size mismatch")
        return sha(raw)

    def assert_serialized_writer(self, protocol):
        if protocol != publication.PROTOCOL:
            raise RuntimeError("not the serialized writer")

    def list_files(self, bucket, prefixes):
        return sorted(path for (b, path) in self.objects
                      if b == bucket and any(path.startswith(prefix) for prefix in prefixes))


def text_row(key, extension="txt", *, profile=None, source_encoding="utf-8",
             output=None, source=None, raw=None, extra=None):
    repo, path = key.split("\0", 1)
    output = output or sha(("output:" + key).encode())
    source = source or sha(("source:" + key).encode())
    row = {
        "key": key, "repo": repo, "path": path, "extension": extension,
        "mode": "document-stream", "bucket": ASSETS,
        "source_revision": "1" * 40, "source_sha256": source,
        "sha256": output,
        "object": f"documents/text/{extension}/{output}/document.{'md' if extension in {'md', 'markdown'} else extension}",
        "manifest": f"documents/text/{extension}/{output}/document-manifest.json",
        "bytes": len(raw) if raw is not None else 10,
    }
    if profile is not None:
        row.update({"profile": profile, "source_encoding": source_encoding})
    if extra:
        row.update(extra)
    return row


def media_row(key, extension, kind, *, source="a" * 64, output=None,
              source_bytes=20, out_bytes=None, root_source=False,
              profile="native-media-cdn-v1"):
    repo, path = key.split("\0", 1)
    output = source if output is None else output
    out_bytes = source_bytes if out_bytes is None else out_bytes
    root = source if root_source else output
    output_ext = "video.mp4" if kind == "video" else "audio." + extension
    return {
        "key": key, "repo": repo, "path": path, "extension": extension,
        "source_revision": "2" * 40, "source_sha256": source,
        "source_bytes": source_bytes, "bytes": out_bytes, "sha256": output,
        "mode": kind, "profile": profile, "bucket": ASSETS,
        "object": f"media/{kind}/{extension}/{root}/{output_ext}",
    }


def text_route(row):
    return {"s": 2, "m": "k" if row["extension"] in {"md", "markdown"} else "t",
            "p": row["object"], "b": ASSETS}


def media_route(row):
    return {"s": 2, "m": "a" if row["mode"] == "audio" else "v",
            "p": row["object"], "b": ASSETS}


class Fixture:
    def __init__(self):
        self.store = Store()
        self.text_index = {}
        self.media_indexes = {}
        self.routes = {}

        # Selected: ledger txt (no object read needed), raw md (object proof),
        # profile md (profile proof).
        self.ledger_key = "repo\0ledger.txt"
        self.ledger = text_row(self.ledger_key)
        self.ledger_witness = {
            "key": self.ledger_key, "profile": text.PROFILE,
            "source_revision": self.ledger["source_revision"],
            "source_sha256": self.ledger["source_sha256"],
            "source_bytes": 12, "source_encoding": "utf-8",
        }
        self.raw_md_key = "repo\0raw.md"
        raw = b"# raw markdown\n"
        self.raw_md = text_row(self.raw_md_key, "md", raw=raw,
                               output=sha(raw), source=sha(raw))
        self.store.objects[(ASSETS, self.raw_md["object"])] = raw
        self.profile_key = "repo\0profile.md"
        self.profile = text_row(self.profile_key, "md", profile=text.MARKDOWN_IMAGE_PROFILE,
                                source_encoding="utf-8", extra={"source_bytes": 15})
        # Kept rows.
        self.gb_key = "repo\0gb.txt"
        self.gb = text_row(self.gb_key, "txt", profile=text.PROFILE,
                           source_encoding="gb18030")
        self.embedded_key = "repo\0embedded.md"
        self.embedded = text_row(self.embedded_key, "md", profile=text.MARKDOWN_IMAGE_PROFILE,
                                 source_encoding="utf-8", extra={"embedded_images": 1})

        # Selected media: two audio rows sharing one object (one legacy root),
        # plus one video row. Kept ape row stays in indexes and sidecar.
        self.audio_a = media_row("repo\0a.mp3", "mp3", "audio", source="a" * 64)
        self.audio_b = media_row("repo\0b.mp3", "mp3", "audio", source="b" * 64)
        self.audio_old = media_row("repo\0old.wav", "wav", "audio", source="d" * 64,
                                   output="e" * 64, out_bytes=10, root_source=True,
                                   profile="ffmpeg-audio-mp3-v1")
        self.video = media_row("repo\0v.mp4", "mp4", "video", source="f" * 64)
        self.video_converted = media_row("repo\0converted.mp4", "mp4", "video",
                                         source="4" * 64, output="5" * 64,
                                         out_bytes=11, profile="ffmpeg-video-mp4-h264-aac-v1")
        self.ape = media_row("repo\0keep.ape", "ape", "audio", source="7" * 64,
                             output="8" * 64, profile="ffmpeg-audio-mp3-v1")
        self.image_key = "repo\0image.jpg"
        self.image_route = {"s": 2, "m": "i",
                            "p": "pages/image/jpg/" + "6" * 64 + "/document.webp", "b": ASSETS}

        text_rows = [self.ledger, self.raw_md, self.profile, self.gb, self.embedded]
        self.text_payload = {
            "version": 1, "kind": "text-stream-index",
            "files": text_rows,
            "failures": [{"key": "repo\0failed.md", "error": "fixture"}],
            "verified_utf8": [self.ledger_witness],
        }
        self.text_raw = reclaim._encode_index(self.text_payload)
        self.text_index = self.text_payload

        audio_files = {
            "media/audio/index.json": [self.audio_a, self.audio_b, self.audio_old, self.ape],
            "media/audio/index-00.json": [self.audio_a, self.ape],
            "media/audio/index-01.json": [self.audio_b, self.audio_old],
        }
        video_files = {
            "media/video/index.json": [self.video, self.video_converted],
            "media/video/index-00.json": [self.video, self.video_converted],
        }
        for path in reclaim.MEDIA_FILES:
            rows = audio_files.get(path, []) if "/audio/" in path else video_files.get(path, [])
            payload = {"version": 1, "kind": "media-stream-index",
                       "files": list(rows), "failures": []}
            raw = reclaim._encode_index(payload)
            self.media_indexes[path] = raw
            self.store.objects[(ASSETS, path)] = raw
        self.store.objects[(ASSETS, reclaim.TEXT_INDEX)] = self.text_raw

        for row in text_rows:
            self.routes[row["key"]] = text_route(row)
        for row in [self.audio_a, self.audio_b, self.audio_old, self.video,
                    self.video_converted, self.ape]:
            self.routes[row["key"]] = media_route(row)
        self.routes[self.image_key] = self.image_route
        self.sidecar = {"v": 1, "f": copy.deepcopy(self.routes)}
        self.sidecar_raw = reclaim._encode_sidecar(self.sidecar)
        self.store.objects[(ASSETS, reclaim.SIDECAR)] = self.sidecar_raw
        self.old_objects = sorted(
            {row["object"] for row in text_rows + [self.audio_a, self.audio_b, self.audio_old, self.video]}
            | {row["manifest"] for row in text_rows}
            | {self.image_route["p"]}
        )
        self.media_objects = sorted(
            {row["object"] for row in [self.audio_a, self.audio_b, self.audio_old, self.video,
                                       self.video_converted]}
            | {self.image_route["p"]}
        )
        for path in self.media_objects:
            self.store.objects[(ASSETS, path)] = b"immutable-" + path.encode()

        self.old_generation = "1" * 32
        self.legacy_catalog = {
            "version": 1, "kind": "reader-catalog",
            "current": {"generation": self.old_generation, "published_at": "2026-12-20T00:00:00+00:00"},
            "generations": {
                self.old_generation: {
                    "generation": self.old_generation, "status": "current",
                    "published_at": "2026-12-20T00:00:00+00:00",
                    "signature": "2" * 32,
                    "sidecar_sha256": reclaim._canonical_digest(self.sidecar),
                    "parent_generation": None,
                    "references": [{"bucket": ASSETS, "path": route["p"]}
                                   for route in self.routes.values()],
                    "acks": {"hf": False, "pages": False},
                }
            },
        }
        self.store.objects[(ASSETS, reclaim.CATALOG)] = reclaim._encode_index(self.legacy_catalog)
        base_ref = publication.metadata(
            ASSETS, f"reader-index/snapshots/{sha(self.sidecar_raw)}/reader_assets.json.gz",
            self.sidecar_raw)
        self.store.objects[(ASSETS, base_ref["path"])] = self.sidecar_raw
        v3_catalog = {
            "version": 3, "kind": "reader-reading-catalog", "files": {},
            "base_sidecar": base_ref, "parent_generation": None,
        }
        v3_catalog["generation"] = publication.text.digest(v3_catalog)
        raw_catalog = publication.encode(v3_catalog)
        catalog_ref = publication.metadata(
            ASSETS, f"reader-index/v3/generations/{v3_catalog['generation']}/catalog.json",
            raw_catalog)
        self.store.objects[(ASSETS, catalog_ref["path"])] = raw_catalog
        pointer = {"version": 1, "kind": "reader-reading-pointer",
                   "generation": v3_catalog["generation"], "catalog": catalog_ref,
                   "resources": [catalog_ref]}
        self.store.objects[(ASSETS, publication.POINTER)] = publication.encode(pointer)
        self.initial_pointer = pointer

        self.text_selected = [self.ledger_key, self.raw_md_key, self.profile_key]
        self.audio_selected = ["repo\0a.mp3", "repo\0b.mp3"]
        self.video_selected = ["repo\0v.mp4"]
        self.options = {
            "reclaim_id": "test-native-0001",
            "families": ["media", "text"],
            "expected_sidecar_sha256": sha(self.sidecar_raw),
            "expected_text_index_sha256": sha(self.text_raw),
            "expected_text_selected_count": 3,
            "expected_text_selected_keys_sha256": keys_digest(self.text_selected),
            "expected_media_indexes": {path: sha(raw) for path, raw in self.media_indexes.items()},
            "expected_audio_selected_count": 2,
            "expected_audio_selected_keys_sha256": keys_digest(self.audio_selected),
            "expected_video_selected_count": 1,
            "expected_video_selected_keys_sha256": keys_digest(self.video_selected),
        }


class ReaderNativeReclaimTests(unittest.TestCase):
    def setUp(self):
        self.fixture = Fixture()
        self.store = self.fixture.store
        self.writer_patcher = patch.object(reclaim, "_active_writer_conflicts", return_value=[])
        self.writer_patcher.start()
        self.addCleanup(self.writer_patcher.stop)

    def test_dry_run_is_read_only_and_reports_exact_selection(self):
        before = dict(self.store.objects)
        writes = list(self.store.writes)
        report = reclaim.reclaim(self.store, self.fixture.options, apply=False)
        self.assertFalse(report["applied"])
        self.assertEqual(report["changed_keys"], 6)
        self.assertEqual(report["text_changed_keys"], 3)
        self.assertEqual(report["audio_changed_keys"], 2)
        self.assertEqual(report["video_changed_keys"], 1)
        self.assertEqual(report["text_proofs"], {
            "strict-utf8-ledger-v1": 1, "strict-utf8-object-v1": 1,
            "strict-utf8-profile-v1": 1,
        })
        self.assertEqual(report["distinct_objects"], 6)
        self.assertEqual(report["row_bytes"], 95)
        self.assertEqual(report["removed_roots"], 6)
        self.assertFalse(report["objects_deleted"])
        self.assertTrue(report["ordinary_gc_required"])
        self.assertEqual(self.store.objects, before)
        self.assertEqual(self.store.writes, writes)

    def test_apply_advances_catalogs_and_preserves_kept_routes(self):
        before_objects = {path: raw for (bucket, path), raw in self.store.objects.items()
                          if bucket == ASSETS and (path.startswith("documents/text/") or path.startswith("media/"))}
        report = reclaim.reclaim(self.store, self.fixture.options, apply=True)
        self.assertTrue(report["applied"])
        self.assertEqual(report["changed_keys"], 6)
        self.assertNotEqual(report["generation"], self.fixture.initial_pointer["generation"])
        self.assertRegex(report["legacy_generation"], r"^[0-9a-f]{32}$")

        index = json.loads(self.store.read_bytes(ASSETS, reclaim.TEXT_INDEX))
        self.assertEqual({row["key"] for row in index["files"]},
                         {self.fixture.gb_key, self.fixture.embedded_key})
        self.assertEqual(index["failures"], [{"key": "repo\0failed.md", "error": "fixture"}])
        self.assertEqual(index["verified_utf8"], [])
        direct = {entry["key"]: entry for entry in index["native_direct"]}
        self.assertEqual(set(direct), set(self.fixture.text_selected))
        self.assertEqual(direct[self.fixture.ledger_key]["proof"], "strict-utf8-ledger-v1")
        self.assertEqual(direct[self.fixture.raw_md_key]["proof"], "strict-utf8-object-v1")
        self.assertEqual(direct[self.fixture.profile_key]["proof"], "strict-utf8-profile-v1")
        self.assertTrue(all(reader_assets.valid_native_direct_checkpoint(entry)
                            for entry in index["native_direct"]))

        for path in reclaim.MEDIA_FILES:
            payload = json.loads(self.store.read_bytes(ASSETS, path))
            remaining = {row["key"] for row in payload["files"]}
            if "/audio/" in path:
                self.assertNotIn(self.fixture.audio_a["key"], remaining)
                if path.endswith("index.json"):
                    self.assertEqual(remaining, {self.fixture.ape["key"],
                                                 self.fixture.audio_old["key"]})
            else:
                if path.endswith("index.json"):
                    self.assertEqual(remaining, {self.fixture.video_converted["key"]})
        sidecar = json.loads(gzip.decompress(self.store.read_bytes(ASSETS, reclaim.SIDECAR)))
        self.assertEqual(set(sidecar["f"]), {
            self.fixture.gb_key, self.fixture.embedded_key, self.fixture.ape["key"],
            self.fixture.audio_old["key"], self.fixture.video_converted["key"],
            self.fixture.image_key,
        })
        self.assertEqual(sha(self.store.read_bytes(ASSETS, reclaim.SIDECAR)), report["sidecar_sha256"])
        pointer, catalog = publication.current(self.store)
        self.assertEqual(pointer["generation"], report["generation"])
        self.assertEqual(catalog["base_sidecar"]["sha256"], report["sidecar_sha256"])
        projected = publication.pinned_base(self.store, catalog, {})["f"]
        self.assertEqual(projected[self.fixture.image_key], self.fixture.image_route)
        self.assertNotIn(self.fixture.ledger_key, projected)

        legacy_catalog = json.loads(self.store.read_bytes(ASSETS, reclaim.CATALOG))
        self.assertEqual(legacy_catalog["current"]["generation"], report["legacy_generation"])
        entry = legacy_catalog["generations"][report["legacy_generation"]]
        self.assertEqual(entry["sidecar_sha256"], reclaim._canonical_digest(sidecar))
        self.assertIn((ASSETS, entry["snapshot"]["path"]), self.store.objects)

        hint_path = report["retirement_hints"][0]
        hint = retirement.validate(hint_path, json.loads(self.store.read_bytes(ASSETS, hint_path)))
        removed = {item["path"] for item in hint["removed"]}
        for row in (self.fixture.ledger, self.fixture.raw_md, self.fixture.profile):
            self.assertIn(row["object"], removed)
            self.assertIn(row["manifest"], removed)
        for row in (self.fixture.audio_a, self.fixture.audio_b, self.fixture.video):
            self.assertIn(row["object"], removed)
        for row in (self.fixture.audio_old, self.fixture.video_converted):
            self.assertNotIn(row["object"], removed)
            self.assertIn(row["key"], sidecar["f"])
        for path, raw in before_objects.items():
            if (reclaim.TEXT_OBJECT.fullmatch(path) or reclaim.TEXT_MANIFEST.fullmatch(path)
                    or reclaim.MEDIA_OBJECT.fullmatch(path)):
                self.assertEqual(self.store.objects[(ASSETS, path)], raw)
        self.assertEqual(self.store.read_bytes(ASSETS, self.fixture.image_route["p"]), b"immutable-" + self.fixture.image_route["p"].encode())

        receipt = json.loads(self.store.read_bytes(ASSETS, reclaim._receipt_path(
            self.fixture.options["reclaim_id"])))
        self.assertEqual(receipt["generation"], report["generation"])
        self.assertEqual(receipt["plan_sha256"], sha(self.store.read_bytes(
            ASSETS, reclaim._plan_path(self.fixture.options["reclaim_id"]))))
        writes = len(self.store.writes)
        repeated = reclaim.reclaim(self.store, self.fixture.options, apply=True)
        self.assertTrue(repeated["existing_receipt"])
        self.assertEqual(repeated["generation"], report["generation"])
        self.assertEqual(len(self.store.writes), writes)

    def test_resume_after_crash_before_unify_uses_frozen_plan(self):
        with patch.object(reclaim.publication, "unify", side_effect=RuntimeError("boom")):
            with self.assertRaisesRegex(RuntimeError, "boom"):
                reclaim.reclaim(self.store, self.fixture.options, apply=True)
        self.assertIn((ASSETS, reclaim._plan_path(self.fixture.options["reclaim_id"])),
                      self.store.objects)
        self.assertEqual(publication.current(self.store)[0], self.fixture.initial_pointer)
        report = reclaim.reclaim(self.store, self.fixture.options, apply=True)
        self.assertTrue(report["applied"])
        self.assertNotEqual(report["generation"], self.fixture.initial_pointer["generation"])
        self.assertIn((ASSETS, reclaim._receipt_path(self.fixture.options["reclaim_id"])),
                      self.store.objects)

    def test_frozen_baseline_drift_is_rejected_before_writes(self):
        drifted = reclaim._encode_index({
            **self.fixture.text_payload,
            "files": self.fixture.text_payload["files"] + [text_row("repo\0extra.txt")],
        })
        self.store.objects[(ASSETS, reclaim.TEXT_INDEX)] = drifted
        writes = len(self.store.writes)
        with self.assertRaisesRegex(ValueError, "text index differs"):
            reclaim.reclaim(self.store, self.fixture.options, apply=True)
        self.assertEqual(len(self.store.writes), writes)

    def test_unknown_options_and_changed_selection_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "exact frozen selection options"):
            reclaim.reclaim(self.store, {**self.fixture.options, "extra": True}, apply=False)
        changed = {**self.fixture.options, "expected_text_selected_keys_sha256": "0" * 64}
        with self.assertRaisesRegex(ValueError, "selected text keys differ"):
            reclaim.reclaim(self.store, changed, apply=False)

    def test_media_or_text_only_families_only_touch_their_indexes(self):
        options = {key: value for key, value in self.fixture.options.items()
                   if key not in reclaim.TEXT_OPTION_KEYS}
        options["families"] = ["media"]
        options["reclaim_id"] = "test-media-only-0001"
        with patch.object(reclaim.publication, "unify",
                          side_effect=lambda store, apply=False: publication.unify(store, apply=apply)):
            report = reclaim.reclaim(self.store, options, apply=False)
        self.assertEqual((report["text_changed_keys"], report["media_changed_keys"]), (0, 3))
        self.assertEqual(report["text_proofs"], {})
        self.assertEqual(self.store.objects[(ASSETS, reclaim.TEXT_INDEX)], self.fixture.text_raw)

    def test_codec_converted_native_extension_rows_are_never_reclaimed(self):
        for row in (self.fixture.audio_old, self.fixture.video_converted):
            self.assertFalse(reclaim._native_media_copy(row, row["mode"]))
            with self.assertRaisesRegex(ValueError, "not a native media copy"):
                reclaim._validate_media_row(row, row["mode"])
        # A native profile row whose bytes or digest are not an exact copy is
        # rejected rather than silently promoted to direct.
        bad = media_row("repo\0bad.mp3", "mp3", "audio", source="1" * 64,
                        output="2" * 64)
        with self.assertRaisesRegex(ValueError, "differs from its source bytes"):
            reclaim._validate_media_row(bad, "audio")
        wrong_name = media_row("repo\0wrong.mp3", "mp3", "audio", source="3" * 64)
        wrong_name["object"] = wrong_name["object"].replace("audio.mp3", "audio.webm")
        with self.assertRaisesRegex(ValueError, "unexpected object path"):
            reclaim._validate_media_row(wrong_name, "audio")

    def test_active_writer_inventory_is_fail_closed_in_actions(self):
        self.writer_patcher.stop()
        with patch.dict(os.environ, {"GITHUB_ACTIONS": "true", "GH_TOKEN": "", "GITHUB_REPOSITORY": ""}, clear=False):
            with self.assertRaisesRegex(RuntimeError, "active writer inventory"):
                reclaim._active_writer_conflicts()
        self.writer_patcher.start()

    def test_cli_reclaim_apply_fences_before_parsing_options(self):
        trace = Mock()
        trace.store.return_value = Mock(spec=Store)
        argv = ["publish_reader_v3.py", "reclaim-native-assets", "--apply", "--resource-json", "{"]
        with patch("sys.argv", argv), patch.object(publication, "CentralHubStore", trace.store), \
                patch.object(reclaim, "reclaim", trace.reclaim):
            with self.assertRaises(json.JSONDecodeError):
                publication.main()
        self.assertEqual(trace.mock_calls[:2], [
            call.store(), call.store().assert_serialized_writer(publication.PROTOCOL)])


class NativeTextLedgerTests(unittest.TestCase):
    def test_native_direct_ledger_skips_current_revision_and_merges_new_direct(self):
        item = {"repo": "repo", "path": "a.txt", "extension": "txt", "revision": "a" * 40}
        key = "repo\0a.txt"
        direct = {
            "key": key, "extension": "txt", "source_revision": "a" * 40,
            "source_sha256": "b" * 64, "source_bytes": 5,
            "source_encoding": "utf-8", "profile": text.PROFILE,
            "proof": "strict-utf8-worker-v1",
        }
        self.assertEqual(text.pending_records([item], {"files": [], "native_direct": [direct]}), [])
        changed = {**item, "revision": "c" * 40}
        self.assertEqual(text.pending_records([changed], {"files": [], "native_direct": [direct]}), [changed])
        old_row = {"key": key, "source_revision": "a" * 40, "source_sha256": "b" * 64,
                   "profile": text.PROFILE, "object": "old"}
        merged = text._merge_checkpoint({"files": [old_row], "failures": []}, [], [], [],
                                        direct_entries=[{**direct, "source_revision": "c" * 40,
                                                         "source_sha256": "d" * 64, "source_bytes": 4}])
        self.assertEqual(merged["files"], [])
        self.assertEqual(merged["native_direct"][0]["source_revision"], "c" * 40)
        self.assertNotIn("verified_utf8", merged)


if __name__ == "__main__":
    unittest.main()
