import io
import gzip
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pypdf import PdfWriter

from scripts import publish_reader_v3 as publication, reader_assets, reader_caj_optimize as optimize
from tests.test_repair_gbk_pdf import fixture
from tests.test_publish_reader_v3 import Store


def blank_pdf(pages=2):
    writer = PdfWriter()
    for _ in range(pages):
        writer.add_blank_page(width=100, height=100)
    stream = io.BytesIO()
    writer.write(stream)
    return stream.getvalue()


class CajOptimizationPublicationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.workspace = Path(self.temp.name)
        self.store = Store()
        self.old_pdf = fixture()
        self.fixed_pdf = blank_pdf(2)
        self.path = "俄苏史/俄国内战与革命/论文.caj"
        self.key = "VoiceOfML/SovMaterials\0" + self.path
        old_path = "objects/" + "a" * 2 + "/" + "a" * 64 + "/" + "b" * 16 + "/document.pdf"
        self.previous = publication.metadata(optimize.shared.READER_ASSETS_BUCKET, old_path, self.old_pdf)
        self.spec = {"source_key": self.key, "source_revision": "b" * 40,
            "source_sha256": "c" * 64, "previous_pdf": self.previous,
            "optimized_sha256": optimize.digest(self.fixed_pdf), "optimized_bytes": len(self.fixed_pdf),
            "page_count": 2}
        self.entry = {"key": self.key, "repo": "VoiceOfML/SovMaterials", "source_path": self.path,
            "source_extension": "caj", "source_revision": "b" * 40, "source_sha256": "c" * 64,
            "derived_sha256": self.previous["sha256"], "derived_bytes": self.previous["bytes"],
            "profile": "manual-pdf-v1", "new_path": old_path, "path": old_path,
            "manifest_path": old_path.rsplit("/", 1)[0] + "/derived-manifest.json"}
        derived = {"version": 1, "kind": "pdf-derived-source-index", "files": [self.entry]}
        sidecar = {"v": 1, "f": {self.key: optimize.mapping(old_path)}}
        self.store.objects[(optimize.shared.READER_ASSETS_BUCKET, old_path)] = self.old_pdf
        self.store.objects[(optimize.shared.READER_ASSETS_BUCKET, optimize.DERIVED)] = publication.encode(derived)
        self.store.objects[(publication.ASSETS, optimize.SIDECAR)] = gzip.compress(publication.encode(sidecar), mtime=0)
        publication.unify(self.store, apply=True)
        self.store.writes.clear()
        publisher = patch.object(optimize, "publish_catalog", return_value="d" * 32)
        self.publisher = publisher.start()
        self.addCleanup(publisher.stop)
        self.optimizer = lambda raw, work: (self.fixed_pdf, {"algorithm": "test", "page_count": 2,
            "source_bytes": len(raw), "optimized_bytes": len(self.fixed_pdf)})

    def run_optimize(self, apply=False, options=None):
        return optimize.run(self.store, options or {"sources": [self.spec]}, self.workspace / "run",
                            apply=apply, optimize=self.optimizer)

    def test_dry_run_does_not_write(self):
        result = self.run_optimize()
        self.assertFalse(result["applied"])
        self.assertEqual(result["books"][0]["pdf"]["sha256"], self.spec["optimized_sha256"])
        self.assertEqual(self.store.writes, [])
        self.publisher.assert_not_called()

    def test_apply_replaces_route_and_preserves_previous_pdf(self):
        result = self.run_optimize(apply=True)
        pointer, catalog = publication.current(self.store)
        projected = publication.pinned_base(self.store, catalog, {})
        self.assertEqual(projected["f"][self.key], optimize.mapping(result["books"][0]["pdf"]["path"]))
        self.assertIn((self.previous["bucket"], self.previous["path"]), self.store.objects)
        derived = json.loads(self.store.read_bytes(optimize.shared.READER_ASSETS_BUCKET, optimize.DERIVED))
        updated = next(entry for entry in derived["files"] if entry["key"] == self.key)
        self.assertEqual(updated["profile"], reader_assets.CONVERTIBLE_EXTENSIONS["caj"][0])
        self.assertEqual(updated["previous_pdf"]["path"], self.previous["path"])
        self.assertEqual(updated["previous_pdf"]["role"], "provenance")
        marker = json.loads(self.store.read_bytes(publication.ASSETS, result["processing_root"]))
        self.assertEqual(marker["status"], "released")
        before = dict(self.store.objects)
        again = self.run_optimize(apply=True)
        self.assertEqual(again["generation"], result["generation"])
        self.assertEqual(self.store.objects, before)

    def test_bad_candidate_or_published_v3_book_does_not_write(self):
        bad = {**self.spec, "optimized_sha256": "e" * 64}
        with self.assertRaisesRegex(ValueError, "differs from the accepted candidate"):
            self.run_optimize(apply=True, options={"sources": [bad]})
        self.assertEqual(self.store.writes, [])
        pointer, catalog = publication.current(self.store)
        catalog.pop("generation")
        catalog["parent_generation"] = pointer["generation"]
        source = "f" * 64
        ref = publication.metadata(optimize.shared.READER_ASSETS_BUCKET,
            "objects/ff/" + source + "/" + "a" * 16 + "/reading-manifest.json", b"manifest")
        catalog["files"][self.key] = {"resource": ref, "source_sha256": source, "reading_generation": "e" * 64}
        publication.commit_catalog(self.store, catalog, pointer, apply=True)
        self.store.writes.clear()
        with self.assertRaisesRegex(ValueError, "published v3 book"):
            self.run_optimize(apply=True)
        self.assertEqual(self.store.writes, [])


if __name__ == "__main__":
    unittest.main()
