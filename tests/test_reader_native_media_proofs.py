import gzip
import hashlib
import json
import unittest
from unittest.mock import patch

from scripts import reader_assets
from scripts import reader_native_media_proofs as proofs
from scripts import reader_stream_index


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


class Store:
    def __init__(self, files=None):
        self.files = dict(files or {})
        self.writes = []

    def read_bytes(self, bucket, path):
        if (bucket, path) not in self.files:
            raise FileNotFoundError(path)
        return self.files[(bucket, path)]

    def put_bytes(self, bucket, path, raw):
        self.writes.append((bucket, path))
        self.files[(bucket, path)] = raw


def index_bytes(payload):
    return (json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()


class NativeMediaProofTests(unittest.TestCase):
    REV = "1" * 40
    REV_B = "2" * 40
    DIGEST = "a" * 64

    def _row(self, key, extension, mode, revision=None, size=100, status="supported"):
        repo, path = key.split("\0")
        return {"key": key, "repo": repo, "path": path, "extension": extension,
                "mode": mode, "source_revision": revision or self.REV,
                "source_bytes": size, "status": status}

    def _report(self, rows):
        return {"version": 1, "kind": proofs.REPORT_KIND, "remote_writes": 0,
                "publication_ready": False, "search_generation": "b" * 64,
                "results": rows}

    def _fixture(self):
        audio = index_bytes({"version": 1, "kind": "media-stream-index",
                             "files": [], "failures": []})
        video = index_bytes({"version": 1, "kind": "media-stream-index",
                             "files": [], "failures": []})
        store = Store({(proofs.ASSETS, proofs.INDEX_PATHS["audio"]): audio,
                       (proofs.ASSETS, proofs.INDEX_PATHS["video"]): video})
        return store

    def _options(self):
        return json.dumps({"seed_id": "native-proofs-20261222", "artifact_id": 123})

    def test_options_require_exact_bounded_identity(self):
        self.assertEqual(proofs._validate_options(self._options()),
                         {"seed_id": "native-proofs-20261222", "artifact_id": 123})
        for raw in ("", "{}", json.dumps({"seed_id": "bad id", "artifact_id": 1}),
                    json.dumps({"seed_id": "native-proofs-20261222", "artifact_id": 0}),
                    json.dumps({"seed_id": "native-proofs-20261222", "artifact_id": True}),
                    json.dumps({"seed_id": "native-proofs-20261222", "artifact_id": 1, "x": 1})):
            with self.assertRaises(ValueError):
                proofs._validate_options(raw)

    def test_verify_filters_stale_and_routed_sources_and_apply_writes_canonical_proofs(self):
        key_audio = "Org/A\0a.mp3"
        key_video = "Org/A\0v.mp4"
        key_stale = "Org/A\0s.mp3"
        key_routed = "Org/A\0r.mp3"
        records = {
            key_audio: {"key": key_audio, "repo": "Org/A", "path": "a.mp3", "extension": "mp3",
                        "revision": self.REV, "bytes": 100},
            key_video: {"key": key_video, "repo": "Org/A", "path": "v.mp4", "extension": "mp4",
                        "revision": self.REV, "bytes": 200},
            key_stale: {"key": key_stale, "repo": "Org/A", "path": "s.mp3", "extension": "mp3",
                        "revision": self.REV_B, "bytes": 100},
            key_routed: {"key": key_routed, "repo": "Org/A", "path": "r.mp3", "extension": "mp3",
                         "revision": self.REV, "bytes": 100},
        }
        report = self._report([
            self._row(key_audio, "mp3", "audio", size=100),
            self._row(key_video, "mp4", "video", size=200),
            self._row(key_stale, "mp3", "audio", size=100),
            self._row(key_routed, "mp3", "audio", size=100),
            self._row("Org/A\0u.mp3", "mp3", "audio", size=100, status="unsupported"),
        ])
        digests = {key_audio: self.DIGEST, key_video: self.DIGEST[::-1].translate(str.maketrans("a", "b"))}
        digests[key_video] = "c" * 64
        store = self._fixture()
        with patch.object(proofs, "_fetch_artifact", return_value=report), \
                patch.object(proofs, "_current_records", return_value=("d" * 64, records, {key_routed}, hashlib.sha256(b"sidecar").hexdigest())), \
                patch.object(proofs, "_source_digests", return_value=digests):
            planned = proofs.run(store=store, raw_options=self._options(), apply=False)
        self.assertEqual(planned["status"], "planned")
        self.assertEqual(planned["added_proofs"], {"audio": 1, "video": 1})
        self.assertEqual(planned["skipped"], {"existing_converted_route": 1,
                                              "stale_generation_record": 1})
        self.assertEqual(len(store.writes), 0)
        self.assertTrue(planned["plan_sha256"])

        sidecar_path = "reader-index/snapshots/" + "e" * 64 + "/reader_assets.json.gz"
        store.files[(proofs.ASSETS, sidecar_path)] = b"sidecar"
        current = ({"generation": "d" * 64}, {"base_sidecar": {"path": sidecar_path}})
        with patch.object(proofs, "_fetch_artifact", return_value=report), \
                patch.object(proofs, "_current_records", return_value=("d" * 64, records, {key_routed}, hashlib.sha256(b"sidecar").hexdigest())), \
                patch.object(proofs, "_source_digests", return_value=digests), \
                patch.object(proofs.publication, "assert_writer"), \
                patch.object(proofs.publication, "current", return_value=current), \
                patch.object(proofs.reclaim, "_active_writer_conflicts", return_value=[]):
            applied = proofs.run(store=store, raw_options=self._options(), apply=True)
        self.assertTrue(applied["applied"])
        self.assertTrue(applied["changed"])
        audio = json.loads(store.read_bytes(proofs.ASSETS, proofs.INDEX_PATHS["audio"]))
        video = json.loads(store.read_bytes(proofs.ASSETS, proofs.INDEX_PATHS["video"]))
        self.assertEqual([entry["key"] for entry in audio["native_direct"]], [key_audio])
        self.assertEqual(audio["native_direct"][0]["source_sha256"], self.DIGEST)
        self.assertEqual([entry["key"] for entry in video["native_direct"]], [key_video])
        reader_stream_index.validate_index(audio, "audio")
        reader_stream_index.validate_index(video, "video")
        self.assertIn((proofs.ASSETS, proofs._receipt_path("native-proofs-20261222")),
                      store.files)
        writes = len(store.writes)
        with patch.object(proofs, "_fetch_artifact", return_value=report), \
                patch.object(proofs, "_current_records", return_value=("d" * 64, records, {key_routed}, hashlib.sha256(b"sidecar").hexdigest())), \
                patch.object(proofs, "_source_digests", return_value=digests), \
                patch.object(proofs.publication, "assert_writer"), \
                patch.object(proofs.publication, "current", return_value=current), \
                patch.object(proofs.reclaim, "_active_writer_conflicts", return_value=[]):
            again = proofs.run(store=store, raw_options=self._options(), apply=True)
        self.assertTrue(again["existing_receipt"])
        self.assertFalse(again["changed"])
        self.assertEqual(len(store.writes), writes)

    def test_apply_refuses_index_changed_outside_frozen_plan(self):
        key_audio = "Org/A\0a.mp3"
        records = {key_audio: {"key": key_audio, "repo": "Org/A", "path": "a.mp3",
                               "extension": "mp3", "revision": self.REV, "bytes": 100}}
        report = self._report([self._row(key_audio, "mp3", "audio")])
        store = self._fixture()
        with patch.object(proofs, "_fetch_artifact", return_value=report), \
                patch.object(proofs, "_current_records", return_value=("d" * 64, records, set(), hashlib.sha256(b"sidecar").hexdigest())), \
                patch.object(proofs, "_source_digests", return_value={key_audio: self.DIGEST}):
            plan, plan_raw = proofs._build_plan(store, proofs._validate_options(self._options()))
        store.files[(proofs.ASSETS, proofs._plan_path("native-proofs-20261222"))] = plan_raw
        changed = index_bytes({"version": 1, "kind": "media-stream-index",
                               "files": [{"key": "Org/A\0other.mp3"}], "failures": []})
        store.files[(proofs.ASSETS, proofs.INDEX_PATHS["audio"])] = changed
        sidecar_path = "reader-index/snapshots/" + "e" * 64 + "/reader_assets.json.gz"
        store.files[(proofs.ASSETS, sidecar_path)] = b"sidecar"
        with patch.object(proofs.publication, "assert_writer"), \
                patch.object(proofs.reclaim, "_active_writer_conflicts", return_value=[]), \
                patch.object(proofs.publication, "current",
                             return_value=({"generation": "d" * 64},
                                           {"base_sidecar": {"path": sidecar_path}})), \
                self.assertRaises(ValueError):
            proofs.run(store=store, raw_options=self._options(), apply=True)

    def test_proof_plan_requires_matching_revision_and_source_digest(self):
        key = "Org/A\0a.mp3"
        records = {key: {"key": key, "repo": "Org/A", "path": "a.mp3", "extension": "mp3",
                         "revision": self.REV, "bytes": 100}}
        report = self._report([self._row(key, "mp3", "audio")])
        store = self._fixture()
        with patch.object(proofs, "_fetch_artifact", return_value=report), \
                patch.object(proofs, "_current_records", return_value=("d" * 64, records, set(), hashlib.sha256(b"sidecar").hexdigest())), \
                patch.object(proofs, "_source_digests", return_value={}):
            plan, _ = proofs._build_plan(store, proofs._validate_options(self._options()))
        self.assertEqual(plan["added_proofs"], {"audio": 0, "video": 0})
        self.assertEqual(plan["skipped"], {"missing_source_digest": 1})
        self.assertEqual(plan["updates"], [])


if __name__ == "__main__":
    unittest.main()
