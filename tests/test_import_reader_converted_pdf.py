import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from scripts import import_reader_converted_pdf as subject
from scripts import reader_assets


def pdf_bytes():
    from pypdf import PdfWriter
    import io
    writer = PdfWriter()
    writer.add_blank_page(width=200, height=300)
    stream = io.BytesIO()
    writer.write(stream)
    return stream.getvalue()


class ImportConvertedPdfTests(unittest.TestCase):
    def args(self, root, **overrides):
        pdf = root / "converted.pdf"
        pdf.write_bytes(pdf_bytes())
        source = root / "source.pdz"
        source.write_bytes(b"%pdgzf-source")
        values = dict(repo="VoiceOfML/Test", path="books/book.pdz", revision="a" * 40,
                      extension="pdz", source_file=source, source_sha256="", source_bytes=0,
                      pdf=pdf, bucket=reader_assets.READER_ASSETS_BUCKET, apply=False,
                      output=None)
        values.update(overrides)
        return SimpleNamespace(**values)

    def test_make_entry_uses_immutable_static_pdf_layout(self):
        with tempfile.TemporaryDirectory() as directory:
            args = self.args(Path(directory))
            source_sha, source_bytes = subject.source_identity(args)
            raw, digest, size = subject.validate_pdf(args.pdf)
            entry, manifest, files = subject.make_entry(args, source_sha, source_bytes, raw, digest)
        self.assertEqual(entry["profile"], "chaoxing-pdz-pdf-v1")
        self.assertEqual(entry["object"], f"documents/pdf/pdz/{source_sha}/document.pdf")
        self.assertEqual(entry["manifest"], f"documents/pdf/pdz/{source_sha}/document-manifest.json")
        self.assertEqual(manifest["conversion_origin"], "local-converted-pdf")
        self.assertEqual(set(files), {entry["object"], entry["manifest"]})

    def test_apply_publishes_through_checkpoint_and_dry_run_does_not(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for apply in (False, True):
                args = self.args(root, apply=apply)
                with patch.object(subject, "read_index", return_value={"files": [], "failures": []}), \
                        patch.object(subject, "publish_checkpoint", return_value={"files": [{"key": "x"}]}) as publish, \
                        patch.dict(subject.os.environ, {"HF_TOKEN": "test-token"}):
                    result = subject.run(args)
                self.assertEqual(result["applied"], apply)
                self.assertEqual(result["remote_writes"], 1 if apply else 0)
                self.assertEqual(result["index_entries"], 1)
                self.assertEqual(publish.call_args.kwargs["apply"], apply)
                self.assertEqual(publish.call_args.kwargs["kind"], "static-pdf-stream-index")
                entries = publish.call_args.args[3]
                self.assertEqual(entries[0]["extension"], "pdz")
                self.assertEqual(entries[0]["source_revision"], "a" * 40)

    def test_rejects_non_pdf_and_unsupported_extension(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            args = self.args(root)
            bad = root / "bad.pdf"
            bad.write_bytes(b"not a pdf")
            with self.assertRaisesRegex(ValueError, "not a bounded PDF"):
                subject.validate_pdf(bad)
            args = self.args(root, extension="txt", path="books/book.txt")
            source_sha, source_bytes = subject.source_identity(args)
            raw, digest, _ = subject.validate_pdf(args.pdf)
            with self.assertRaisesRegex(ValueError, "unsupported locally converted"):
                subject.make_entry(args, source_sha, source_bytes, raw, digest)
            args = self.args(root, extension="", path="books/book.txt")
            with self.assertRaisesRegex(ValueError, "unsupported locally converted"):
                subject.make_entry(args, source_sha, source_bytes, raw, digest)
            args = self.args(root, extension="caj", path="books/book.pdz")
            with self.assertRaisesRegex(ValueError, "differs from source path suffix"):
                subject.make_entry(args, source_sha, source_bytes, raw, digest)

    def test_apply_requires_token_and_rejects_unsafe_source_path(self):
        with tempfile.TemporaryDirectory() as directory:
            args = self.args(Path(directory), apply=True)
            with patch.dict(subject.os.environ, {}, clear=True):
                with self.assertRaisesRegex(RuntimeError, "HF_TOKEN is required"):
                    subject.run(args)
            bad = self.args(Path(directory), path="../book.pdz")
            with self.assertRaisesRegex(ValueError, "exact repo/path"):
                subject.run(bad)


if __name__ == "__main__":
    unittest.main()
