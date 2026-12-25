import gzip
import json
import unittest

from scripts.reader_gc_stream import catalog_identity, catalog_json, compact_catalog_stream

NEW = "1" * 32
OLD = "2" * 32
RECENT = "3" * 32
ANCIENT = "4" * 32


def snapshot(generation, digest):
    return {"bucket": "vomebook/reader-assets-v2",
            "path": f"reader-index/generations/{generation}/reader_assets.json.gz",
            "sha256": digest, "bytes": 10}


def catalog():
    return {
        "version": 1,
        "kind": "reader-catalog",
        "current": {"generation": NEW, "published_at": "2026-10-19T00:00:00+00:00"},
        "generations": {
            NEW: {"generation": NEW, "status": "current", "sidecar_sha256": "a" * 64,
                  "published_at": "2026-10-19T00:00:00+00:00",
                  "snapshot": snapshot(NEW, "c" * 64),
                  "references": [{"bucket": "vomebook/reader-assets-v2",
                                  "path": "objects/live/document.pdf"}]},
            OLD: {"generation": OLD, "status": "superseded",
                  "superseded_at": "2026-10-10T00:00:00+00:00", "sidecar_sha256": "b" * 64,
                  "snapshot": snapshot(OLD, "d" * 64),
                  "references": [{"bucket": "vomebook/reader-assets-v2",
                                  "path": "objects/dead/one.pdf"},
                                 {"bucket": "vomebook/reader-assets-v2",
                                  "path": "objects/dead/two.pdf"}]},
            RECENT: {"generation": RECENT, "status": "superseded",
                     "superseded_at": "2026-10-18T23:00:00+00:00", "sidecar_sha256": "f" * 64,
                     "references": [{"bucket": "vomebook/reader-assets-v2",
                                     "path": "objects/keep/three.pdf"}]},
        },
        "retired_generations": {
            ANCIENT: {"replacement_generation": OLD,
                      "replacement_acks": {"hf": True, "pages": True},
                      "snapshot": snapshot(ANCIENT, "e" * 64)},
        },
    }


def chunks(payload, size=7):
    return [payload[n:n + size] for n in range(0, len(payload), size)]


class CatalogCompactionStreamTests(unittest.TestCase):
    def test_streamed_graph_keeps_reading_png_mixed_codec_and_integrity(self):
        from scripts.reader_gc_stream import graph_json
        import hashlib
        value = {'kind': 'pdf-render', 'source_format': 'djvu', 'pages': [
            {'p': 1, 'r': 'objects/aa/book/pages/page-000001.png', 'rs': 'a' * 64,
             'rb': 40, 'rbucket': 'vomebook/reader-assets-v2', 'text': 'large recognized text'}],
            'codec': 'mixed', 'images': [{'codec': 'png', 'sha256': 'a' * 64, 'bytes': 40}]}
        raw = json.dumps(value).encode()
        for compressed in (False, True):
            wire = gzip.compress(raw) if compressed else raw
            result, sha = graph_json(chunks(wire), compressed)
            self.assertEqual(sha, hashlib.sha256(wire).hexdigest())
            self.assertNotIn('text', result['pages'][0])
            self.assertEqual(result['pages'][0]['rbucket'], 'vomebook/reader-assets-v2')
            self.assertEqual(result['pages'][0]['r'], value['pages'][0]['r'])
            self.assertEqual(result['images'], value['images'])

    def test_catalog_reference_deduplication_can_be_disabled_for_entry_validation(self):
        import hashlib
        source = catalog()
        current = source['generations'][NEW]
        earlier = source['generations'][RECENT]
        earlier['references'] = list(current['references'])
        # Keep an intra-entry duplicate too: exact-entry mode must not alter it.
        current['references'] *= 2
        retired = source['generations'][OLD]
        retired['replacement_acks'] = {'hf': True, 'pages': True}
        source['generations'] = {RECENT: earlier, NEW: current, OLD: retired}
        raw = json.dumps(source).encode()
        for compressed in (False, True):
            with self.subTest(compressed=compressed):
                wire = gzip.compress(raw) if compressed else raw
                default, default_digest = catalog_json(chunks(wire), compressed)
                exact, exact_digest = catalog_json(chunks(wire), compressed, deduplicate_references=False)
                self.assertEqual(default['generations'][NEW]['references'], [])
                self.assertEqual(default['generations'][RECENT]['references'], earlier['references'])
                self.assertEqual(exact['generations'][NEW], current)
                self.assertEqual(exact['generations'][RECENT], earlier)
                for result in (default, exact):
                    self.assertNotIn('references', result['generations'][OLD])
                    self.assertTrue(result['generations'][OLD]['gc_stub'])
                self.assertEqual(default_digest, hashlib.sha256(wire).hexdigest())
                self.assertEqual(exact_digest, default_digest)

    def test_compaction_keeps_current_references_and_grace_history(self):
        wire = json.dumps(catalog(), sort_keys=True).encode()
        for compressed in (False, True):
            with self.subTest(compressed=compressed):
                payload = gzip.compress(wire, mtime=0) if compressed else wire
                encoded, digest, stats = compact_catalog_stream(
                    chunks(payload), compressed, current=NEW, acknowledged=True,
                    grace_days=2, now="2026-10-19T01:00:00+00:00")
                result = json.loads(encoded)
                # "recent" is inside the grace window; "old" is outside it.
                self.assertEqual(set(result["generations"]), {NEW, RECENT})
                # A dropped reference here would silently lose live objects.
                self.assertEqual(result["generations"][NEW]["references"],
                                 [{"bucket": "vomebook/reader-assets-v2",
                                   "path": "objects/live/document.pdf"}])
                self.assertEqual(result["generations"][NEW]["sidecar_sha256"], "a" * 64)
                tombstone = result["retired_generations"][OLD]
                self.assertEqual(tombstone["snapshot"]["path"],
                                 f"reader-index/generations/{OLD}/reader_assets.json.gz")
                self.assertNotIn("references", tombstone)
                self.assertEqual(tombstone["replacement_acks"], {"hf": True, "pages": True})
                # Pre-existing tombstones are never discarded by compaction.
                self.assertIn(ANCIENT, result["retired_generations"])
                self.assertEqual(stats["kept"], 2)
                self.assertEqual(stats["retired_generations"], 2)

    def test_compaction_is_idempotent_on_the_wire(self):
        first, _, stats = compact_catalog_stream(
            chunks(json.dumps(catalog(), sort_keys=True).encode()),
            False, current=NEW, acknowledged=True, grace_days=0,
            now="2026-10-19T01:00:00+00:00")
        second, _, again = compact_catalog_stream(
            chunks(first), False, current=NEW, acknowledged=True, grace_days=0,
            now="2026-10-19T01:00:00+00:00")
        self.assertEqual(first, second)
        self.assertEqual(again["dropped"], 0)

    def test_rewritten_history_remains_live_even_after_replacement_ack(self):
        from scripts import reader_lifecycle as life
        from scripts.reader_gc_collect import retired_snapshots
        source = catalog()
        entry = source['generations'][OLD]
        digest = 'd' * 64
        entry['snapshot'] = {'bucket': 'vomebook/reader-assets-v2', 'bytes': 10, 'sha256': digest,
                             'path': f'reader-index/snapshots/{digest}/reader_assets.json.gz'}
        entry['replacement_acks'] = dict(hf=True, pages=True)
        self.assertTrue(life.generation_live(entry, NEW, now='2026-11-29T00:00:00Z'))
        original = json.dumps(source, sort_keys=True).encode()
        read, _ = catalog_json(chunks(original), deduplicate_references=False)
        self.assertEqual(read['generations'][OLD], entry)
        compacted = life.compact_catalog(source, NEW, now='2026-11-29T00:00:00Z')
        self.assertEqual(compacted['generations'][OLD], entry)
        self.assertNotIn(entry['snapshot']['path'], retired_snapshots(compacted))

    def test_stream_compactor_cannot_discard_rewritten_rollback(self):
        source = catalog()
        entry = source['generations'][OLD]
        digest = 'd' * 64
        entry['snapshot'] = {'bucket': 'vomebook/reader-assets-v2', 'bytes': 10, 'sha256': digest,
                             'path': f'reader-index/snapshots/{digest}/reader_assets.json.gz'}
        # Keep the rewritten entry (including shared references and opaque
        # fields), but still retire its eligible generation-owned sibling.
        entry['references'] += source['generations'][NEW]['references']
        source['opaque'] = {'flags': [1, False]}
        source['current']['extra'] = [True, 1]
        source['generations'][RECENT]['snapshot'] = snapshot(RECENT, 'e' * 64)
        wire = json.dumps(source, sort_keys=True).encode()
        for packed in (False, True):
            body = gzip.compress(wire) if packed else wire
            encoded, digest, stats = compact_catalog_stream(chunks(body), packed, current=NEW, acknowledged=True,
                                                           now='2026-11-29T00:00:00Z')
            result = json.loads(encoded)
            self.assertEqual(result['generations'], {NEW: source['generations'][NEW], OLD: entry})
            self.assertEqual(result['current'], source['current'])
            self.assertEqual(result['opaque'], source['opaque'])
            self.assertEqual(result['retired_generations'][RECENT]['snapshot'], source['generations'][RECENT]['snapshot'])
            self.assertEqual(result['retired_generations'][ANCIENT], source['retired_generations'][ANCIENT])
            self.assertEqual((stats['kept'], stats['dropped'], stats['source_bytes']), (2, 1, len(body)))
            self.assertEqual(digest, __import__('hashlib').sha256(body).hexdigest())
            self.assertEqual(catalog_identity(chunks(encoded))[0]['bound_sidecar_sha256'], 'a' * 64)
            reduced, _ = catalog_json(chunks(encoded))
            self.assertEqual(reduced['generations'][OLD]['snapshot'], entry['snapshot'])
            self.assertEqual({r['path'] for g in reduced['generations'].values() for r in g['references']},
                             {r['path'] for g in result['generations'].values() for r in g['references']})

    def test_malformed_or_ambiguous_parent_must_not_emit_a_target(self):
        wire = json.dumps(catalog(), sort_keys=True).encode()
        for bad in (wire[:-12], wire + b' {}', wire.replace(b'"snapshot":', b'"snapshot": null,"snapshot":', 1),
                    wire.replace(b'"current":', b'"current": {}, "current":', 1),
                    wire.replace(NEW.encode(), b'5' * 32, 1)):
            with self.subTest(prefix=bad[:24]), self.assertRaises(ValueError):
                compact_catalog_stream(chunks(bad), current=NEW, acknowledged=True)

    def test_unknown_protocol_and_dotted_identity_alias_refused(self):
        for changes in ({'version': True}, {'version': 2}, {'kind': 'future-catalog'},
                        {'current.generation': RECENT}, {'generations.' + NEW: {}}, {'kind': None}):
            source = {**changes, **catalog()}
            source.update(changes)
            if changes.get('kind', 'present') is None:
                del source['kind']
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                compact_catalog_stream([json.dumps(source).encode()], current=NEW, acknowledged=True)

    def test_publisher_can_compact_without_confirming_withdrawal(self):
        source = catalog(); entry = source['retired_generations'][ANCIENT]
        entry.update(withdrawal_reset_id='old', replacement_acks={'hf': False, 'pages': False})
        for confirm in (False, True):
            raw, _, stats = compact_catalog_stream(chunks(json.dumps(source).encode()), current=NEW,
                              acknowledged=True, acknowledge_withdrawals=confirm, now='2026-11-29T00:00:00Z')
            self.assertGreater(stats['dropped'], 0)
            self.assertEqual(stats['withdrawal_acks_updated'], int(confirm))
            result = json.loads(raw)['retired_generations'][ANCIENT]
            self.assertEqual(result['replacement_acks'], {'hf': confirm, 'pages': confirm})
            if not confirm:
                self.assertEqual(result, entry)

    def test_tombstone_never_names_a_foreign_snapshot(self):
        source = catalog()
        source["generations"][OLD]["generation"] = OLD
        source["generations"][OLD]["snapshot"] = {
            "bucket": "vomebook/reader-assets-v2",
            "path": "reader-index/snapshots/" + "0" * 64 + "/reader_assets.json.gz",
            "sha256": "d" * 64, "bytes": 10}
        encoded, _, _ = compact_catalog_stream(
            chunks(json.dumps(source, sort_keys=True).encode()),
            False, current=NEW, acknowledged=True, grace_days=0,
            now="2026-10-19T01:00:00+00:00")
        tombstone = json.loads(encoded)["retired_generations"][OLD]
        # The collector only deletes snapshots at the generation path; a
        # tombstone naming anything else must not be created.
        self.assertIsNone(tombstone["snapshot"])

    def test_unacknowledged_catalog_drops_no_generation(self):
        wire = json.dumps(catalog(), sort_keys=True).encode()
        encoded, _, _ = compact_catalog_stream(
            chunks(wire), False, current=NEW, acknowledged=False, grace_days=3650)
        self.assertEqual(set(json.loads(encoded)["generations"]), {NEW, OLD, RECENT})

    def test_stream_reports_the_exact_wire_digest(self):
        import hashlib
        wire = json.dumps(catalog(), sort_keys=True).encode()
        identity, digest = catalog_identity(chunks(wire))
        self.assertEqual(digest, hashlib.sha256(wire).hexdigest())
        self.assertEqual(identity["current"], NEW)
        self.assertEqual(identity["bound_sidecar_sha256"], "a" * 64)


if __name__ == "__main__":
    unittest.main()
