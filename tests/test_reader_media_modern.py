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
from scripts import reader_assets, reader_image_avif as avif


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

    def test_media_upgrade_profiles_selects_only_non_target_media(self):
        key_native = "repo\0a.mp3"
        key_modern = "repo\0b.aac"
        key_new = "repo\0c.mp3"
        items = [
            {"repo": "repo", "path": "a.mp3", "extension": "mp3", "revision": "rev", "source_bytes": 1},
            {"repo": "repo", "path": "b.aac", "extension": "aac", "revision": "rev", "source_bytes": 1},
            {"repo": "repo", "path": "c.mp3", "extension": "mp3", "revision": "rev", "source_bytes": 1},
        ]
        previous = {"files": [
            {"key": key_native, "profile": reader_assets.NATIVE_MEDIA_PROFILE,
             "source_revision": "rev", "object": "media/audio/mp3/x/audio.mp3"},
            {"key": key_modern, "profile": reader_assets.AUDIO_OPUS_PROFILE,
             "source_revision": "rev", "object": "media/audio/aac/y/audio.webm"},
        ], "failures": []}
        args = SimpleNamespace(kind="audio", extension="all", shard_count=1, shard_index=0,
                               retry_failures=False, upgrade_profiles=True, search_data=Path("search.json"))
        with patch.object(media, "select_records", return_value=items), \
                patch.object(media, "unchanged_sources", return_value=set()) as unchanged:
            selected, unchanged_keys = media._pending_items(args, {}, previous, None)
        self.assertEqual([item["path"] for item in selected], ["a.mp3", "c.mp3"])
        self.assertEqual(unchanged_keys, set())
        self.assertEqual([entry["key"] for entry in unchanged.call_args.args[1]["files"]], [key_modern])
        args.upgrade_profiles = False
        with patch.object(media, "select_records", return_value=items), \
                patch.object(media, "unchanged_sources", return_value=set()):
            selected, _ = media._pending_items(args, {}, previous, None)
        self.assertEqual([item["path"] for item in selected], ["c.mp3"])

    def test_forced_modern_contract_transcodes_native_source(self):
        def fake_convert(queue_item, bundle, **kwargs):
            self.assertEqual(queue_item["profile"], reader_assets.AUDIO_OPUS_PROFILE)
            self.assertEqual(queue_item["output_name"], "audio.webm")
            target = bundle / "objects/hash/audio.webm"
            target.parent.mkdir(parents=True)
            target.write_bytes(b"converted")
            return {"path": target.relative_to(bundle).as_posix(), "reader_mode": "audio",
                    "source_sha256": "a" * 64, "sha256": "b" * 64,
                    "profile": queue_item["profile"], "source_bytes": 10}

        item = {"repo": "repo", "path": "a.mp3", "extension": "mp3",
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


class ModernImageWorkflowTests(unittest.TestCase):
    def test_image_cli_defaults_to_avif(self):
        with patch.object(sys, "argv", ["pilot_image_page_stream.py"]):
            args = image.parse_args()
        self.assertEqual((args.codec, args.upgrade_profiles), ("avif", False))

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
