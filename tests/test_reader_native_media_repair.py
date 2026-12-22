import gzip
import hashlib
import json
import unittest

from scripts import reader_native_reclaim as reclaim
from scripts import reader_native_media_repair as repair
from scripts import publish_reader_v3 as publication


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


class Store:
    def __init__(self, files=None):
        self.files = dict(files or {})

    def read_bytes(self, bucket, path):
        if (bucket, path) not in self.files:
            raise FileNotFoundError(path)
        return self.files[(bucket, path)]

    def put_bytes(self, bucket, path, raw):
        self.files[(bucket, path)] = raw


def index_bytes(payload):
    return reclaim._encode_index(payload)


class RepairUnitTests(unittest.TestCase):
    def test_options_require_exact_bounded_sorted_unique_keys(self):
        key_a = "Org/Repo\0a.mp3"
        key_b = "Org/Repo\0b.mp4"
        raw = json.dumps({"repair_id": "repair-20261222", "keys": sorted([key_a, key_b])})
        self.assertEqual(repair._validate_options(raw),
                         {"repair_id": "repair-20261222", "keys": sorted([key_a, key_b])})
        with self.assertRaises(ValueError):
            repair._validate_options("")
        with self.assertRaises(ValueError):
            repair._validate_options(json.dumps({"repair_id": "repair-20261222", "keys": [key_b, key_a]}))
        with self.assertRaises(ValueError):
            repair._validate_options(json.dumps({"repair_id": "bad id", "keys": [key_a]}))
        with self.assertRaises(ValueError):
            repair._validate_options(json.dumps({"repair_id": "repair-20261222", "keys": [],
                                                 "extra": True}))

    def test_converted_entry_validation_accepts_only_derived_profiles(self):
        key = "Org/Repo\0song.mp3"
        source = "1" * 64
        output = "2" * 64
        target = {"key": key, "repo": "Org/Repo", "path": "song.mp3", "extension": "mp3",
                  "mode": "audio", "source_revision": "3" * 40, "source_bytes": 100}
        entry = {
            "key": key, "repo": "Org/Repo", "path": "song.mp3", "extension": "mp3",
            "source_revision": "3" * 40, "source_sha256": source, "source_bytes": 100,
            "mode": "audio", "profile": "ffmpeg-audio-opus-webm-v3", "bucket": repair.ASSETS,
            "object": f"media/audio/mp3/{output}/audio.webm", "sha256": output, "bytes": 80,
        }
        uploads = {entry["object"]: "/tmp/audio.webm"}
        repair._validate_converted_entry(entry, target, uploads)
        native = {**entry, "profile": "native-media-cdn-v1"}
        with self.assertRaises(ValueError):
            repair._validate_converted_entry(native, target, uploads)
        wrong_name = {**entry, "object": f"media/audio/mp3/{output}/audio.mp3"}
        with self.assertRaises(ValueError):
            repair._validate_converted_entry(wrong_name, target, {wrong_name["object"]: "/tmp/x"})
        with self.assertRaises(ValueError):
            repair._validate_converted_entry({**entry, "bytes": 0}, target, uploads)

    def test_media_index_transform_adds_entry_to_canonical_and_own_shard(self):
        key = "Org/Repo\0song.mp3"
        shard = repair._shard_for(key)
        files = {}
        paths = [f"media/audio/index-{number:02d}.json" for number in range(8)] + ["media/audio/index.json"]
        for path in paths:
            payload = {"version": 1, "kind": "media-stream-index", "files": [],
                       "failures": [{"key": key, "error": "old"}] if path == "media/audio/index.json" else []}
            files[(repair.ASSETS, path)] = index_bytes(payload)
        store = Store(files)
        plan = {"repair_id": "repair-20261222",
                "baseline": {"sidecar_sha256": "0" * 64,
                             "media_indexes": {path: sha(store.files[(repair.ASSETS, path)]) for path in paths}}}
        entry = {"key": key, "extension": "mp3", "mode": "audio", "object": "x",
                 "profile": "ffmpeg-audio-opus-webm-v3"}
        next_files = repair._next_media_indexes(store, plan, [entry])
        by_path = {item["path"]: item for item in next_files}
        canonical = json.loads(by_path["media/audio/index.json"]["raw"])
        self.assertEqual([row["key"] for row in canonical["files"]], [key])
        self.assertEqual(canonical["failures"], [])
        for number in range(8):
            path = f"media/audio/index-{number:02d}.json"
            payload = json.loads(by_path[path]["raw"])
            expected = [key] if number == shard else []
            self.assertEqual([row["key"] for row in payload["files"]], expected)
            if number != shard:
                self.assertEqual(by_path[path]["new_sha256"], by_path[path]["old_sha256"])

    def test_sidecar_transform_adds_compact_route(self):
        key = "Org/Repo\0song.mp3"
        raw_sidecar = reclaim._encode_sidecar({"v": 1, "f": {}})
        store = Store({(repair.ASSETS, repair.SIDECAR): raw_sidecar})
        plan = {"repair_id": "repair-20261222",
                "baseline": {"sidecar_sha256": sha(raw_sidecar)}}
        entry = {"key": key, "mode": "audio",
                 "object": "media/audio/mp3/" + "2" * 64 + "/audio.webm"}
        result = repair._next_sidecar(store, plan, [entry])
        sidecar = json.loads(gzip.decompress(result["raw"]))
        self.assertEqual(sidecar["f"][key], {
            "s": 2, "m": "a", "p": entry["object"], "b": repair.ASSETS,
        })
        self.assertNotEqual(result["new_sha256"], result["old_sha256"])

    def test_apply_controls_adds_route_sidecar_and_advances_generation(self):
        from tests.test_reader_native_reclaim import Fixture, ASSETS
        fixture = Fixture()
        store = fixture.store
        plan = {
            "repair_id": "repair-20261222",
            "baseline": {
                "v3_generation": fixture.initial_pointer["generation"],
                "sidecar_sha256": sha(store.read_bytes(ASSETS, repair.SIDECAR)),
                "media_indexes": {
                    path: sha(store.read_bytes(ASSETS, path)) for path in reclaim.MEDIA_FILES
                },
            },
            "targets": [],
        }
        plan_raw = publication.encode(plan)
        key = "repo\0new.mp3"
        output = "9" * 64
        entry = {
            "key": key, "repo": "repo", "path": "new.mp3", "extension": "mp3",
            "source_revision": "3" * 40, "source_sha256": "5" * 64,
            "source_bytes": 100, "mode": "audio", "profile": "ffmpeg-audio-opus-webm-v3",
            "bucket": ASSETS, "object": f"media/audio/mp3/{output}/audio.webm",
            "sha256": output, "bytes": 60,
        }
        intent = {"entries": [entry], "skipped_supported": []}
        result = repair._apply_controls(store, plan, plan_raw, intent)
        self.assertNotEqual(result["generation"], fixture.initial_pointer["generation"])
        sidecar = reclaim._load_sidecar(store.read_bytes(ASSETS, repair.SIDECAR))
        self.assertEqual(sidecar["f"][key]["p"], entry["object"])
        canonical = json.loads(store.read_bytes(ASSETS, "media/audio/index.json"))
        self.assertIn(key, [row["key"] for row in canonical["files"]])
        shard_path = f"media/audio/index-{repair._shard_for(key):02d}.json"
        shard = json.loads(store.read_bytes(ASSETS, shard_path))
        self.assertIn(key, [row["key"] for row in shard["files"]])
        receipt = repair._save_receipt(store, plan, plan_raw, intent, result)
        self.assertTrue(repair._receipt_matches(store, receipt, plan, plan_raw))


if __name__ == "__main__":
    unittest.main()
