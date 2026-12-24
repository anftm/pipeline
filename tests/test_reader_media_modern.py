import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from scripts import pilot_image_page_stream as image
from scripts import pilot_media_stream as media
from scripts import plan_reader_stream_matrix as matrix
from scripts import convert_reader_assets, reader_assets, reader_image_avif as avif


class ModernMediaContractTests(unittest.TestCase):
    def test_audio_and_video_targets_are_modern_and_reusable(self):
        self.assertEqual(
            reader_assets.conversion_contract("aac"),
            (reader_assets.AUDIO_OPUS_PROFILE, "audio", "audio.webm"),
        )
        self.assertEqual(
            reader_assets.conversion_contract("flv"),
            (reader_assets.VIDEO_AV1_PROFILE, "video", "video.mp4"),
        )
        for profile, name in ((reader_assets.AUDIO_OPUS_PROFILE, "audio.webm"),
                              (reader_assets.VIDEO_AV1_PROFILE, "video.mp4")):
            entry = {"profile": profile, "object": "media/audio/x/hash/" + name}
            self.assertTrue(__import__("scripts.reader_stream_index", fromlist=["x"]).reusable_entry(entry))

    def test_media_upgrade_profiles_selects_only_non_target_non_native_media(self):
        key_old = "repo\0a.wma"
        key_modern = "repo\0b.aac"
        key_new = "repo\0c.wma"
        items = [
            {"repo": "repo", "path": "a.wma", "extension": "wma", "revision": "rev", "source_bytes": 1},
            {"repo": "repo", "path": "b.aac", "extension": "aac", "revision": "rev", "source_bytes": 1},
            {"repo": "repo", "path": "c.wma", "extension": "wma", "revision": "rev", "source_bytes": 1},
            {"repo": "repo", "path": "d.mp3", "extension": "mp3", "revision": "d" * 40, "source_bytes": 1},
        ]
        previous = {"files": [
            {"key": key_old, "profile": "ffmpeg-audio-opus-webm-v1",
             "source_revision": "rev", "object": "media/audio/wma/x/audio.webm"},
            {"key": key_modern, "profile": reader_assets.AUDIO_OPUS_PROFILE,
             "source_revision": "rev", "object": "media/audio/aac/y/audio.webm"},
        ], "failures": []}
        args = SimpleNamespace(kind="audio", extension="all", shard_count=1, shard_index=0,
                               retry_failures=False, upgrade_profiles=True, search_data=Path("search.json"))
        with patch.object(media, "select_records", return_value=items), \
                patch.object(media, "unchanged_sources", return_value=set()) as unchanged:
            selected, unchanged_keys = media._pending_items(args, {}, previous, None)
        self.assertEqual([item["path"] for item in selected], ["a.wma", "c.wma", "d.mp3"])
        self.assertEqual(unchanged_keys, set())
        self.assertEqual([entry["key"] for entry in unchanged.call_args.args[1]["files"]], [key_modern])
        args.upgrade_profiles = False
        with patch.object(media, "select_records", return_value=items), \
                patch.object(media, "unchanged_sources", return_value=set()):
            selected, _ = media._pending_items(args, {}, previous, None)
        self.assertEqual([item["path"] for item in selected], ["c.wma", "d.mp3"])
        proof = {"key": "repo\0d.mp3", "repo": "repo", "path": "d.mp3", "extension": "mp3",
                 "mode": "audio", "profile": reader_assets.NATIVE_MEDIA_PROFILE,
                 "proof": "native-browser-media-codec-v1", "source_revision": "d" * 40,
                 "source_sha256": "a" * 64, "source_bytes": 1}
        proven = {**previous, "native_direct": [proof]}
        with patch.object(media, "select_records", return_value=items), \
                patch.object(media, "unchanged_sources", return_value=set()):
            selected, _ = media._pending_items(args, {}, proven, None)
        self.assertEqual([item["path"] for item in selected], ["c.wma"])
        large_proof = {**proof, "source_bytes": reader_assets.NATIVE_MEDIA_DIRECT_MAX_BYTES + 1}
        proven_large = {**previous, "native_direct": [large_proof]}
        with patch.object(media, "select_records", return_value=items), \
                patch.object(media, "unchanged_sources", return_value=set()):
            selected, _ = media._pending_items(args, {}, proven_large, None)
        self.assertEqual([item["path"] for item in selected], ["c.wma", "d.mp3"])
        args.upgrade_profiles = True
        with patch.object(media, "select_records", return_value=items), \
                patch.object(media, "unchanged_sources", return_value=set()):
            selected, _ = media._pending_items(args, {}, proven_large, None)
        self.assertEqual([item["path"] for item in selected], ["a.wma", "c.wma", "d.mp3"])

    def test_forced_modern_contract_transcodes_non_native_source(self):
        def fake_convert(queue_item, bundle, **kwargs):
            self.assertEqual(queue_item["profile"], reader_assets.AUDIO_OPUS_PROFILE)
            self.assertEqual(queue_item["output_name"], "audio.webm")
            target = bundle / "objects/hash/audio.webm"
            target.parent.mkdir(parents=True)
            target.write_bytes(b"converted")
            return {"path": target.relative_to(bundle).as_posix(), "reader_mode": "audio",
                    "source_sha256": "a" * 64, "sha256": "b" * 64,
                    "profile": queue_item["profile"], "source_bytes": 10}

        item = {"repo": "repo", "path": "a.aac", "extension": "aac",
                "revision": "rev", "source_bytes": 10}
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(media, "convert_item", side_effect=fake_convert):
            entry, uploads = media.build_one(
                item, Path(directory), media.TARGET_BUCKET,
                force_contract=media.modern_contract("audio"),
            )
        self.assertEqual(entry["profile"], reader_assets.AUDIO_OPUS_PROFILE)
        self.assertTrue(entry["object"].endswith("/audio.webm"))
        self.assertIn(entry["object"], uploads)

    def test_media_planner_profile_upgrade_includes_native_profile(self):
        key = "VoiceOfML/Test\0song.aac"
        candidate = {"key": key, "extension": "audio", "revision": "new"}
        current = {"files": [{"key": key, "source_revision": "new",
                              "profile": reader_assets.NATIVE_MEDIA_PROFILE}], "failures": []}
        for upgrade, expected in ((False, 0), (True, 1)):
            with self.subTest(upgrade=upgrade), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / "revisions.json").write_text("{}")
                args = SimpleNamespace(kind="media", extensions=["audio"],
                    search_data=root / "search.json", revisions=root / "revisions.json",
                    bucket="bucket", shard_count=1, output=root / "matrix.json",
                    retry_failures=False, verify_source_sha=True, profile_upgrade=upgrade,
                    report=root / "report.json")
                with patch.object(matrix, "args", return_value=args), \
                        patch.object(matrix, "HfFileSystem"), \
                        patch.object(matrix, "selected_records", return_value=[candidate]), \
                        patch.object(matrix, "read_json", side_effect=[current, {}]), \
                        patch.object(matrix, "unchanged_sources", return_value=set()):
                    self.assertEqual(matrix.main(), 0)
                self.assertEqual(len(json.loads(args.output.read_text())["include"]), expected)

    def test_large_browser_native_media_forces_modern_transcode_without_probe(self):
        from unittest.mock import patch
        from pathlib import Path
        import tempfile
        for extension, mode, expected_profile, expected_name in (
                ("mp3", "audio", reader_assets.AUDIO_OPUS_PROFILE, "audio.webm"),
                ("mp4", "video", reader_assets.VIDEO_AV1_PROFILE, "video.mp4")):
            with self.subTest(extension=extension), tempfile.TemporaryDirectory() as directory:
                source = Path(directory) / ("source." + extension)
                source.write_bytes(b"x")
                item = {"extension": extension, "reader_mode": mode,
                        "profile": reader_assets.NATIVE_MEDIA_PROFILE,
                        "output_name": "audio." + extension if mode == "audio" else "video." + extension,
                        "source_bytes": reader_assets.NATIVE_MEDIA_DIRECT_MAX_BYTES + 1}
                with patch.object(convert_reader_assets, "browser_native_media") as probe:
                    prepared = convert_reader_assets.prepare_native_media_item(item, source)
                probe.assert_not_called()
                self.assertEqual(prepared["profile"], expected_profile)
                self.assertEqual(prepared["output_name"], expected_name)
                self.assertTrue(prepared["transcode_media"])
                small = {**item, "source_bytes": reader_assets.NATIVE_MEDIA_DIRECT_MAX_BYTES}
                with patch.object(convert_reader_assets, "browser_native_media", return_value=True):
                    self.assertEqual(convert_reader_assets.prepare_native_media_item(small, source), small)

    def test_media_pending_items_ignores_large_native_direct_checkpoint(self):
        from types import SimpleNamespace
        from unittest.mock import patch
        key = "repo\0large.mp3"
        proof = {"key": key, "repo": "repo", "path": "large.mp3", "extension": "mp3",
                 "mode": "audio", "profile": reader_assets.NATIVE_MEDIA_PROFILE,
                 "proof": "native-browser-media-codec-v1",
                 "source_revision": "a" * 40, "source_sha256": "b" * 64,
                 "source_bytes": reader_assets.NATIVE_MEDIA_DIRECT_MAX_BYTES + 1}
        candidate = {"key": key, "repo": "repo", "path": "large.mp3", "extension": "mp3",
                     "revision": "a" * 40, "source_bytes": proof["source_bytes"]}
        args = SimpleNamespace(retry_failures=False, upgrade_profiles=False,
                               kind="audio", extension="all", search_data="unused",
                               shard_count=1, shard_index=0)
        with patch.object(media, "select_records", return_value=[candidate]), \
                patch.object(media, "unchanged_sources", return_value=set()):
            selected, unchanged = media._pending_items(
                args, {}, {"files": [], "failures": [], "native_direct": [proof]}, None)
        self.assertEqual(selected, [candidate])
        self.assertEqual(unchanged, set())
        small_proof = {**proof, "source_bytes": 100}
        with patch.object(media, "select_records", return_value=[candidate]), \
                patch.object(media, "unchanged_sources", return_value=set()):
            selected, _ = media._pending_items(
                args, {}, {"files": [], "failures": [], "native_direct": [small_proof]}, None)
        self.assertEqual(selected, [])

    def test_native_direct_proof_requires_exact_source_copy(self):
        item = {"repo": "repo", "path": "a.mp3", "extension": "mp3",
                "revision": "a" * 40, "source_bytes": 12}
        entry = {"key": "repo\0a.mp3", "repo": "repo", "path": "a.mp3", "extension": "mp3",
                 "source_revision": item["revision"], "source_sha256": "c" * 64,
                 "source_bytes": 12, "mode": "audio",
                 "profile": reader_assets.NATIVE_MEDIA_PROFILE, "bucket": "b",
                 "object": "media/audio/mp3/" + "c" * 64 + "/audio.mp3",
                 "bytes": 12, "sha256": "c" * 64}
        proof = media._native_direct_proof(item, entry)
        self.assertEqual(proof["proof"], "native-browser-media-codec-v1")
        self.assertTrue(reader_assets.valid_native_media_direct_checkpoint(proof))
        for field, value in (("profile", reader_assets.AUDIO_OPUS_PROFILE),
                             ("mode", "video"), ("bytes", 13),
                             ("object", entry["object"].replace("audio.mp3", "audio.webm"))):
            broken = {**entry, field: value}
            self.assertIsNone(media._native_direct_proof(item, broken))

    def test_media_publish_direct_proof_ignores_duplicate_object_upload(self):
        item = {"repo": "repo", "path": "a.mp3", "extension": "mp3",
                "revision": "a" * 40, "source_bytes": 12}
        entry = {"key": "repo\0a.mp3", "repo": "repo", "path": "a.mp3", "extension": "mp3",
                 "source_revision": item["revision"], "source_sha256": "c" * 64,
                 "source_bytes": 12, "mode": "audio",
                 "profile": reader_assets.NATIVE_MEDIA_PROFILE, "bucket": "b",
                 "object": "media/audio/mp3/" + "c" * 64 + "/audio.mp3",
                 "bytes": 12, "sha256": "c" * 64}
        args = SimpleNamespace(kind="audio", bucket="bucket", apply=True, strict=True,
                               workers=1, checkpoint_every=1, upgrade_profiles=False,
                               boost_canary=False)
        calls = []
        def fake_build(_item, work, _bucket, **_options):
            work.mkdir(parents=True, exist_ok=True)
            local = work / "audio.mp3"
            local.write_bytes(b"x" * 12)
            return entry, {entry["object"]: str(local)}
        def fake_checkpoint(_bucket, _path, previous, entries, failures, uploads, _work,
                            _token, *, apply, kind, **extra):
            calls.append((entries, failures, uploads, extra, apply, kind))
            return previous
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(media, "build_one", side_effect=fake_build), \
                patch.object(media, "publish_checkpoint", side_effect=fake_checkpoint):
            self.assertEqual(media._publish_selected(
                args, [item], {"files": []}, "media/audio", "index-00.json", None), 0)
        self.assertEqual(len(calls), 1)
        entries, failures, uploads, extra, apply, kind = calls[0]
        self.assertEqual((entries, failures, uploads, apply, kind), ([], [], {}, True, "media-stream-index"))
        self.assertEqual(len(extra["native_direct_entries"]), 1)
        self.assertEqual(extra["native_direct_entries"][0]["key"], item["repo"] + "\0" + item["path"])

    def test_media_publish_checkpoint_batches_chunked_items(self):
        items = [{"repo": "repo", "path": f"a{i}.aac", "extension": "aac",
                  "revision": "rev", "source_bytes": 1} for i in range(3)]
        args = SimpleNamespace(kind="audio", bucket="bucket", apply=True, strict=True,
                               workers=2, checkpoint_every=2, upgrade_profiles=False,
                               boost_canary=False)
        calls = []
        def fake_build(item, work, _bucket, **_options):
            work.mkdir(parents=True, exist_ok=True)
            local = work / "audio.webm"
            local.write_bytes(b"x")
            return ({"key": f"repo\0{item['path']}"},
                    {f"media/audio/aac/{item['path']}/audio.webm": str(local)})
        def fake_checkpoint(_bucket, _path, previous, entries, failures, uploads, _work,
                            _token, *, apply, kind):
            calls.append((entries, failures, uploads, apply, kind))
            return previous
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(media, "build_one", side_effect=fake_build), \
                patch.object(media, "publish_checkpoint", side_effect=fake_checkpoint):
            self.assertEqual(media._publish_selected(
                args, items, {"files": []}, "media/audio", "index-00.json", None), 0)
        self.assertEqual([len(c[0]) for c in calls], [2, 1])
        self.assertTrue(all(not c[1] for c in calls))
        self.assertEqual([len(c[2]) for c in calls], [2, 1])
        self.assertTrue(all(c[3] and c[4] == "media-stream-index" for c in calls))

    def test_media_cli_exposes_bounded_parallelism_and_checkpoint_controls(self):
        with patch.object(sys, "argv", ["pilot_media_stream.py", "--kind", "audio",
                                        "--workers", "4", "--checkpoint-every", "10"]):
            args = media.parse_args()
        self.assertEqual((args.workers, args.checkpoint_every), (4, 10))
        args.workers, args.checkpoint_every = 9, 10
        with self.assertRaisesRegex(ValueError, "workers"):
            media._validate_args(args)
        args.workers, args.checkpoint_every = 1, 201
        with self.assertRaisesRegex(ValueError, "checkpoint-every"):
            media._validate_args(args)


class ModernImageWorkflowTests(unittest.TestCase):
    def test_image_cli_defaults_to_avif(self):
        with patch.object(sys, "argv", ["pilot_image_page_stream.py"]):
            args = image.parse_args()
        self.assertEqual((args.codec, args.upgrade_profiles), ("avif", False))

    def test_native_direct_image_policy_is_bounded_to_browser_formats(self):
        for extension in ('jpg', 'jpeg', 'png', 'bmp', 'webp', 'gif'):
            self.assertTrue(avif.is_native_direct_image(extension, 1))
            self.assertTrue(avif.is_native_direct_image(extension, 1024 * 1024))
            self.assertTrue(avif.is_native_direct_image(extension, 1024 * 1024 + 1))
            self.assertTrue(avif.is_native_direct_image(extension, 100 * 1024 * 1024))
        for extension in ('tif', 'tiff'):
            self.assertFalse(avif.is_native_direct_image(extension, 1))
        self.assertFalse(avif.is_native_direct_image('jpg', 0))
        self.assertFalse(avif.is_native_direct_image('jpg', None))
        self.assertFalse(avif.is_native_direct_image('jpg', True))

    def test_image_profile_upgrade_targets_avif_and_includes_gif(self):
        webp = {"key": "repo\0a.jpg", "extension": "jpg", "source_revision": "rev",
                "path": "pages/image/jpg/" + "a" * 64 + "/document.webp"}
        avif_row = {"key": "repo\0b.png", "extension": "png", "source_revision": "rev",
                    "profile": avif.PROFILE, "path": "pages/image/png/" + "b" * 64 + "/document.avif"}
        gif = {"key": "repo\0c.gif", "extension": "gif", "source_revision": "rev",
               "path": "pages/image/gif/" + "c" * 64 + "/document.webp"}
        previous = {"files": [webp, avif_row, gif], "failures": []}
        self.assertEqual(set(image._completed_map(previous, False)), {webp["key"], avif_row["key"], gif["key"]})
        self.assertEqual(set(image._completed_map(previous, False, upgrade_profiles=True)),
                         {avif_row["key"]})
        candidates = [{"repo": "repo", "path": "a.jpg", "extension": "jpg", "revision": "rev", "bytes": 1},
                      {"repo": "repo", "path": "b.png", "extension": "png", "revision": "rev", "bytes": 1},
                      {"repo": "repo", "path": "c.gif", "extension": "gif", "revision": "rev", "bytes": 1}]
        with patch.object(image, "unchanged_sources", return_value=set()) as unchanged:
            image._filter_reusable(candidates, previous, None, upgrade_profiles=True)
        reuse = unchanged.call_args.args[1]
        self.assertEqual([entry["key"] for entry in reuse["files"]], [avif_row["key"]])

    def test_production_gif_uses_first_frame_avif(self):
        import io
        from PIL import Image
        first = Image.new("RGB", (20, 16), "red")
        second = Image.new("RGB", (20, 16), "blue")
        buffer = io.BytesIO()
        first.save(buffer, format='GIF', save_all=True, append_images=[second], duration=50, loop=0)
        raw = buffer.getvalue()
        item = {"repo": "repo", "path": "anim.gif", "extension": "gif",
                "bytes": len(raw), "revision": "rev"}
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(image, "download", side_effect=lambda _u, target, _t, **_: target.write_bytes(raw)):
            row, uploads = image.build_one(
                item, Path(directory), None, avif.BUCKET,
                codec="avif", allow_animated_first_frame=True,
            )
            self.assertEqual(row["profile"], avif.PROFILE)
            self.assertTrue(row["path"].endswith("/document.avif"))
            self.assertEqual(avif.avif_route(row, avif.BUCKET),
                             {"s": 2, "m": "i", "p": row["path"], "b": avif.BUCKET})
            with Image.open(next(iter(uploads.values()))) as decoded:
                self.assertEqual((decoded.format, decoded.size, getattr(decoded, "n_frames", 1)),
                                 ("AVIF", (20, 16), 1))


if __name__ == "__main__":
    unittest.main()
