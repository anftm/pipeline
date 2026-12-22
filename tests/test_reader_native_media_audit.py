import unittest

from scripts import reader_native_media_audit as audit


def probe(*streams, format_name="mov,mp4,m4a,3gp,3g2,mj2"):
    return {"streams": list(streams), "format": {"format_name": format_name}}


def video(codec="h264", pix_fmt="yuv420p", **extra):
    return {"codec_type": "video", "codec_name": codec, "pix_fmt": pix_fmt, **extra}


def audio(codec="aac", **extra):
    return {"codec_type": "audio", "codec_name": codec, **extra}


class NativeMediaAuditTests(unittest.TestCase):
    def test_audio_accepts_only_verified_native_codecs(self):
        self.assertTrue(audit.classify_probe("mp3", "audio", probe(
            audio("mp3"), format_name="mp3"))["supported"])
        self.assertFalse(audit.classify_probe("mp3", "audio", probe(
            audio("mp2"), format_name="mp3"))["supported"])
        self.assertFalse(audit.classify_probe("mpga", "audio", probe(
            audio("mp2"), format_name="mp2"))["supported"])
        self.assertTrue(audit.classify_probe("m4a", "audio", probe(
            audio("aac", profile="LC")))["supported"])
        self.assertFalse(audit.classify_probe("m4a", "audio", probe(
            audio("alac")))["supported"])
        self.assertTrue(audit.classify_probe("flac", "audio", probe(
            audio("flac"), format_name="flac"))["supported"])
        self.assertTrue(audit.classify_probe("wav", "audio", probe(
            audio("pcm_s16le"), format_name="wav"))["supported"])
        self.assertFalse(audit.classify_probe("wav", "audio", probe(
            audio("adpcm_ms"), format_name="wav"))["supported"])

    def test_video_accepts_only_h264_yuv420p_and_aac_or_silent(self):
        self.assertTrue(audit.classify_probe("mp4", "video", probe(
            video("h264", "yuv420p"), audio("aac")))["supported"])
        self.assertTrue(audit.classify_probe("mov", "video", probe(
            video("h264", "yuv420p")))["supported"])
        self.assertFalse(audit.classify_probe("mp4", "video", probe(
            video("hevc", "yuv420p"), audio("aac")))["supported"])
        self.assertFalse(audit.classify_probe("mp4", "video", probe(
            video("mpeg4", "yuv420p"), audio("aac")))["supported"])
        self.assertFalse(audit.classify_probe("mp4", "video", probe(
            video("h264", "yuv420p"), audio("ac3")))["supported"])
        self.assertFalse(audit.classify_probe("mp4", "video", probe(
            video("h264", "yuv422p"), audio("aac")))["supported"])
        self.assertFalse(audit.classify_probe("mov", "video", probe(
            video("h264", "yuv420p"), audio("aac"), audio("aac")))["supported"])

    def test_attached_cover_art_is_ignored_for_audio(self):
        verdict = audit.classify_probe("mp3", "audio", probe(
            audio("mp3"), video("mjpeg", disposition={"attached_pic": 1}), format_name="mp3"))
        self.assertTrue(verdict["supported"])
        self.assertTrue(verdict["streams"][1]["attached_pic"])

    def test_sampling_takes_bounded_rows_per_extension(self):
        rows = [{"extension": ext, "key": f"repo\\0{index}.{ext}"}
                for ext in ("mp3", "mp4") for index in range(3)]
        sampled = audit._sample_records(rows, 1)
        self.assertEqual({row["extension"] for row in sampled}, {"mp3", "mp4"})
        self.assertEqual(len(sampled), 2)
        self.assertEqual(audit._sample_records(rows, 0), rows)

    def test_options_are_exact_and_bounded(self):
        self.assertEqual(audit._parse_options(""),
                         {"workers": 16, "sample_per_extension": 0, "requests_per_second": 8.0})
        self.assertEqual(audit._parse_options(
            '{"workers": 2, "sample_per_extension": 1, "requests_per_second": 4}'),
            {"workers": 2, "sample_per_extension": 1, "requests_per_second": 4.0})
        with self.assertRaises(ValueError):
            audit._parse_options('{"extra": true}')
        with self.assertRaises(ValueError):
            audit._parse_options('{"workers": 0}')
        with self.assertRaises(ValueError):
            audit._parse_options('{"sample_per_extension": -1}')
        with self.assertRaises(ValueError):
            audit._parse_options('{"requests_per_second": 40}')

    def test_rate_limiter_constructs_and_spaces_requests(self):
        limiter = audit._RateLimiter(100.0)
        limiter.wait()
        limiter.wait()

    def test_error_sanitizer_keeps_reason_after_long_url(self):
        raw = ("https://huggingface.co/datasets/Org/Repo/resolve/" + "a" * 300
               + "/%E4%B8%AD: Server returned 429 Too Many Requests")
        clean = audit._sanitize_error(raw)
        self.assertIn("Server returned 429", clean)
        self.assertNotIn("huggingface.co", clean)
        self.assertLessEqual(len(clean), 400)
        self.assertIn("?<redacted>", audit._sanitize_error("https://x/y?token=secret timed out"))


if __name__ == "__main__":
    unittest.main()
