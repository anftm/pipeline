import gzip
import hashlib
import json
import shutil
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from huggingface_hub import HfApi
import yaml

from scripts import reader_gc_graph as gc
from scripts import reader_bucket


(ASSETS,) = gc.READER_BUCKETS
PDF = ASSETS
INPUT = gc.PDF_OCR_INPUT_BUCKET
CCRD = gc.ccrd_lifecycle.BUCKET
SIDECAR = "reader-index/reader_assets.json.gz"


class MemoryStore:
    def __init__(self):
        self.objects = {bucket: {} for bucket in gc.BUCKETS}
        self.put(ASSETS, SIDECAR, {"v": 1, "f": {}})

    def put(self, bucket, path, payload):
        raw = json.dumps(payload).encode() if isinstance(payload, dict) else payload
        self.objects[bucket][path] = gzip.compress(raw) if path.endswith(".gz") else raw

    def read_bytes(self, bucket, path):
        return self.objects[bucket][path]

    def list_files(self, bucket, prefixes):
        return {path for path in self.objects[bucket] if path.startswith(prefixes)}

    def put_json(self, bucket, path, payload):
        self.put(bucket, path, payload)

    def delete(self, bucket, paths):
        for path in paths:
            self.objects[bucket].pop(path, None)


class ReaderGcGraphTests(unittest.TestCase):
    def test_content_addressed_ccrd_control_uses_complete_document(self):
        from scripts import ccrd_lifecycle, reader_gc_stream
        payload = {'kind': 'ccrd-activation-evidence', 'observations': {'source': 'retained evidence'}}
        raw = ccrd_lifecycle.canonical(payload)
        digest = hashlib.sha256(raw).hexdigest()
        path = 'control/cw0-publications/' + 'a' * 32 + '/evidence/' + digest + '.json'
        projected, _ = reader_gc_stream.graph_json([raw])
        with self.assertRaises(ValueError):
            ccrd_lifecycle.references(projected, path)
        store = MemoryStore(); store.put(CCRD, path, raw)
        store.read_graph_json = Mock(side_effect=AssertionError('must preserve authenticated fields'))
        graph = gc.ReferenceGraph(store)
        loaded = graph.load((CCRD, path))
        self.assertEqual(loaded, payload)
        self.assertTrue(graph.validate(loaded, CCRD, path))
        store.read_graph_json.assert_not_called()
        store.put(CCRD, path, ccrd_lifecycle.canonical({**payload, 'observations': {'source': 'tampered'}}))
        self.assertFalse(graph.validate(graph.load((CCRD, path)), CCRD, path))

    def test_reader_ownership_does_not_reduce_reference_closure(self):
        self.assertEqual(gc.READER_BUCKETS, ('vomebook/reader-assets-v2',))
        self.assertEqual(gc.EXTERNAL_REFERENCE_BUCKETS, ('melsm/pdf-archive-v2', 'vomebook/ccrd-index'))
        self.assertEqual(gc.BUCKETS, (ASSETS, INPUT, CCRD))

    def test_derived_pdf_redirect_catalog_pins_both_old_and_new_paths(self):
        old = 'derived/legacy/' + 'b' * 32 + '/document.pdf'
        new = 'objects/aa/' + 'a' * 64 + '/' + 'c' * 16 + '/document.pdf'
        store = MemoryStore()
        store.put(PDF, old, b'old'); store.put(PDF, new, b'new')
        path = 'reader-index/v3/generations/' + 'd' * 64 + '/catalog.json'
        store.put(ASSETS, path, {'version': 3, 'kind': 'reader-reading-catalog', 'files': {},
                                 'derived_pdf_redirects': {old: new}})
        graph = gc.ReferenceGraph(store)
        for bucket in gc.BUCKETS:
            graph.set_inventory(bucket, set(store.objects[bucket]))
        graph.walk(json.loads(store.read_bytes(ASSETS, path)), ASSETS, path)
        self.assertIn((PDF, old), graph.references)
        self.assertIn((PDF, new), graph.references)
        graph.walk({'kind': 'reader-reading-catalog', 'derived_pdf_redirects': {'bad': new}}, ASSETS, path)
        self.assertTrue(any('invalid derived PDF redirects' in x for x in graph.blockers))

    def test_pending_sidecar_reconciliation_blocks_gc_even_if_references_are_complete(self):
        store = MemoryStore()
        store.put(ASSETS, 'reader-index/reader_catalog.json', {'version': 1, 'kind': 'reader-catalog',
            'current': {'generation': 'a' * 32}, 'generations': {'a' * 32: {'generation': 'a' * 32,
            'status': 'current', 'references': []}}, 'redirect_sidecar_pending': {'kind': 'pending'}})
        report = gc.ReferenceGraph(store).build()
        self.assertFalse(report['graph_complete'])
        self.assertTrue(any('sidecar reconciliation is pending' in b for b in report['blockers']))

    def test_pending_catalog_keeps_unacknowledged_rollback_and_reports_its_missing_edges(self):
        store = MemoryStore()
        snapshot = 'reader-index/snapshots/' + 'a' * 64 + '/reader_assets.json.gz'
        acknowledged = 'reader-index/snapshots/' + 'b' * 64 + '/reader_assets.json.gz'
        kept = 'objects/rollback/kept.pdf'
        missing = 'objects/rollback/missing.pdf'
        store.put(PDF, kept, b'rollback')
        store.put(ASSETS, snapshot, {'v': 1, 'f': {
            'kept': {'p': kept, 'b': PDF}, 'missing': {'p': missing, 'b': PDF}}})
        # Do not let an acknowledged rollback snapshot introduce another missing edge.
        rollback = {'withdrawal_reset_id': 'reset', 'replacement_generation': 'current'}
        store.put(*gc.CATALOG_REF, {
            'version': 1, 'kind': 'reader-catalog', 'current': {'generation': 'current'},
            'generations': {'current': {'generation': 'current', 'status': 'current'}},
            'redirect_sidecar_pending': None,
            'retired_generations': {
                'rollback': {**rollback, 'replacement_acks': {'hf': True, 'pages': False},
                             'snapshot': {'bucket': ASSETS, 'path': snapshot}},
                'acknowledged': {**rollback, 'replacement_acks': {'hf': True, 'pages': True},
                                 'snapshot': {'bucket': ASSETS, 'path': acknowledged}},
            },
        })
        graph = gc.ReferenceGraph(store)
        report = graph.build()
        self.assertFalse(report['graph_complete'])
        self.assertEqual(report['blockers'], ['referenced objects are missing',
                                             'sidecar reconciliation is pending; deletion is not authorized'])
        self.assertEqual(report['missing'], [f'{PDF}:{missing}'])
        self.assertIn((ASSETS, snapshot), graph.seen)
        self.assertIn((PDF, kept), graph.references)
        self.assertNotIn((ASSETS, acknowledged), graph.references)
        self.assertTrue(all(not data['candidates'] for data in report['buckets'].values()))

    def test_deadline_returns_incomplete_report_without_waiting_for_inflight_reads(self):
        import time
        from threading import Event
        started, release = Event(), Event()
        store = MemoryStore()
        store.put(ASSETS, 'reader-index/slow.json', {'version': 1, 'files': {}})
        real = store.read_bytes
        def slow(bucket, path):
            if path.endswith('/slow.json'):
                started.set()
                release.wait(3)
            return real(bucket, path)
        store.read_bytes = slow
        graph = gc.ReferenceGraph(store, workers=1, deadline=time.monotonic() + 0.25)
        start = time.monotonic()
        try:
            report = graph.build()
            elapsed = time.monotonic() - start
            self.assertTrue(started.is_set())
            self.assertLess(elapsed, 1.5)
            self.assertFalse(report['graph_complete'])
            self.assertFalse(report['deletion_authorized'])
            self.assertTrue(report['workers_may_still_be_running'])
            self.assertEqual(report['buckets'], {})
            self.assertTrue(any('deadline reached' in x for x in report['blockers']))
        finally:
            release.set()

    def test_deadline_before_inventory_never_treats_missing_buckets_as_complete(self):
        import time
        report = gc.ReferenceGraph(MemoryStore(), deadline=time.monotonic() - 1).build()
        self.assertFalse(report['graph_complete'])
        self.assertFalse(report['deletion_authorized'])
        self.assertEqual(report['buckets'], {})

    def test_external_pin_while_document_is_inflight_does_not_reread_or_lose_pin(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Event
        root=(ASSETS,'reader-index/processing/owner.json')
        release=Event();started=Event();reads=[];processed=[]
        class Controlled(gc.ReferenceGraph):
            def load(self,ref):
                reads.append(ref);started.set()
                if not release.wait(5):raise TimeoutError('fixture')
                return {'files':{}}
            def process(self,ref,payload):
                processed.append((ref,ref in self.external_pins))
                self.externally_traversed.add(ref)
        graph=Controlled(MemoryStore(),workers=1)
        for bucket in gc.BUCKETS:graph.set_inventory(bucket,{root[1]} if bucket==ASSETS else set())
        graph.pending.add(root)
        with ThreadPoolExecutor(max_workers=1) as outer:
            task=outer.submit(lambda: self._drain_with_pool(graph))
            self.assertTrue(started.wait(5))
            # Same document is rediscovered as an external pin before the
            # scheduled body arrives; it must be processed under that pin.
            graph.mark(*root,external_pin=True)
            release.set();task.result(timeout=5)
        self.assertEqual(reads,[root])
        self.assertEqual(processed,[(root,True)])
        self.assertIn(root,graph.seen)
        self.assertNotIn(root,graph.pending)

    def test_failed_inflight_pinned_read_is_not_spun_in_an_unbounded_retry(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Event
        ref=(ASSETS,'reader-index/processing/owner.json');release=Event();started=Event();reads=[]
        class Controlled(gc.ReferenceGraph):
            def load(self,item):
                reads.append(item);started.set()
                if not release.wait(5):raise TimeoutError('fixture')
                self.unreadable[item]='read failed';self.failures[item]+=1
                return None
        graph=Controlled(MemoryStore(),workers=1)
        for bucket in gc.BUCKETS:graph.set_inventory(bucket,{ref[1]} if bucket==ASSETS else set())
        graph.pending.add(ref)
        with ThreadPoolExecutor(max_workers=1) as outer:
            task=outer.submit(lambda:self._drain_with_pool(graph));self.assertTrue(started.wait(5))
            graph.mark(*ref,external_pin=True);release.set();task.result(timeout=5)
        self.assertEqual(reads,[ref]);self.assertIn(ref,graph.unreadable)
        self.assertIn(ref,graph.seen);self.assertNotIn(ref,graph.pending)

    @staticmethod
    def _drain_with_pool(graph):
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=1) as pool:graph.drain(pool)

    def test_unqualified_tree_lookup_uses_exact_sorted_inventory_without_losing_ambiguity(self):
        store=MemoryStore();graph=gc.ReferenceGraph(store)
        root='objects/aa/source/version'
        for bucket in gc.BUCKETS:
            graph.set_inventory(bucket,{root+'/child'} if bucket in (ASSETS,INPUT) else set())
        graph.path(root,ASSETS,'reader-index/test.json',False,'root')
        self.assertIn(root,graph.ambiguous)
        self.assertIn((ASSETS,root),graph.references)
        self.assertIn((INPUT,root),graph.references)

    def test_unqualified_tree_prefix_does_not_match_a_sibling_name(self):
        store=MemoryStore();graph=gc.ReferenceGraph(store)
        for bucket in gc.BUCKETS:
            graph.set_inventory(bucket,{'objects/aa/source/version-sibling/child'} if bucket==INPUT else set())
        graph.path('objects/aa/source/version',ASSETS,'reader-index/test.json',False,'root')
        self.assertNotIn((INPUT,'objects/aa/source/version'),graph.references)

    def test_sorted_tree_lookup_matches_linear_reference_for_all_bucket_cases(self):
        import random
        randomizer=random.Random(20261031)
        alphabet='abcdef'
        for _ in range(100):
            graph=gc.ReferenceGraph(MemoryStore())
            for bucket in gc.BUCKETS:
                files={'objects/'+''.join(randomizer.choices(alphabet,k=3))+'/'+
                       ''.join(randomizer.choices(alphabet,k=3))+'/child' for _ in range(50)}
                graph.set_inventory(bucket,files)
            candidates=['objects/'+''.join(randomizer.choices(alphabet,k=3))+'/'+
                        ''.join(randomizer.choices(alphabet,k=3)) for _ in range(20)]
            candidates += [path.rsplit('/',1)[0] for path in list(graph.files[ASSETS])[:10]]
            for value in candidates:
                expected={bucket for bucket,files in graph.files.items()
                          if value in files or any(path.startswith(value+'/') for path in files)}
                graph.references.clear();graph.ambiguous.clear();graph.trees.clear()
                graph.path(value,ASSETS,'reader-index/test.json',False,'root')
                actual={bucket for bucket in gc.BUCKETS if (bucket,value) in graph.references}
                if not expected:expected={ASSETS}
                self.assertEqual(actual,expected)
                self.assertEqual(value in graph.ambiguous,len(expected)>1)

    def test_sharded_ocr_progress_roots_are_accepted_and_keep_page_objects(self):
        store = MemoryStore()
        key = "VoiceOfML/Test\0book.pdf"
        page_path = "objects/aa/" + "a" * 64 + "/" + "b" * 16 + "/ocr/page-000001.json.gz"
        generation = "c" * 64
        store.put(PDF, page_path, b"ocr page")
        store.put(ASSETS, "reader-index/pdf_ocr_progress/index.json", {
            "version": 1, "kind": "pdf-ocr-progress-index",
            "books": {key: {"generation": generation, "pages": [1]}},
            "migrated_from": {"path": "reader-index/pdf_ocr_progress.json",
                              "sha256": "d" * 64, "bytes": 1024, "books": 1, "pages": 1},
            "legacy_retired": True,
        })
        store.put(ASSETS, "reader-index/pdf_ocr_progress.json", {
            "version": 1, "kind": "pdf-ocr-progress-legacy-tombstone", "files": {},
            "superseded_by": "reader-index/pdf_ocr_progress/index.json"})
        store.put(ASSETS, "reader-index/pdf_ocr_progress/books/aa/" + "e" * 64 + ".json.gz", {
            "version": 1, "kind": "pdf-ocr-progress-book", "key": key,
            "files": {key: {"generation": generation, "pages": {
                "1": {"p": 1, "o": page_path, "os": "f" * 64, "ob": 8}}}}})
        graph = gc.ReferenceGraph(store)
        report = graph.build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertIn((PDF, page_path), graph.references)

    def test_retired_input_root_releases_review_evidence_pngs(self):
        store = MemoryStore()
        source = "a" * 64
        root = f"objects/aa/{source}/{'b' * 16}/ocr-input"
        for n in (1, 2):
            store.put(INPUT, f"{root}/page-00000{n}.png", b"input")
        store.put(ASSETS, "reader-index/v3/retirement.json", {
            "version": 1, "kind": "reader-v3-retirement", "resources": [], "retired_paths": [],
            "replacement_acks": {"hf": True, "pages": True}, "retired_input_roots": {root: {
                "bucket": INPUT, "root": root, "source_sha256": source, "pages": 2}}})
        store.put(ASSETS, "reader-index/open-review.json", {"resources": [{
            "bucket": INPUT, "path": f"{root}/page-000001.png", "role": "review"}]})
        report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertEqual(sorted(report["buckets"][INPUT]["candidates"]),
                         [f"{root}/page-000001.png", f"{root}/page-000002.png"])

    def test_provenance_drift_warns_but_does_not_block(self):
        graph = gc.ReferenceGraph(MemoryStore())
        ref = (ASSETS, "documents/pdf/pptx/" + "a" * 64 + "/document-manifest.json")
        blocked = graph.note_checksum(ref, {"role": "provenance"})
        self.assertFalse(blocked)
        self.assertEqual(graph.blockers, set())
        self.assertTrue(any("provenance checksum drifted" in w for w in graph.resource_warnings))

    def test_runtime_drift_still_blocks(self):
        graph = gc.ReferenceGraph(MemoryStore())
        ref = (ASSETS, "documents/pdf/pptx/" + "a" * 64 + "/document-manifest.json")
        blocked = graph.note_checksum(ref, {"role": "runtime"})
        self.assertTrue(blocked)
        self.assertIn("retained resource checksum mismatch", " ".join(graph.blockers))

    def test_stale_pin_of_retired_input_is_not_a_missing_reference(self):
        store = MemoryStore()
        source = "a" * 64
        root = f"objects/aa/{source}/{'b' * 16}/ocr-input"
        path = f"{root}/page-000001.png"
        # The PNG is already collected, but an older manifest still names it.
        store.put(ASSETS, "reader-index/v3/retirement.json", {
            "version": 1, "kind": "reader-v3-retirement", "resources": [], "retired_paths": [],
            "replacement_acks": {"hf": True, "pages": True}, "retired_input_roots": {root: {
                "bucket": INPUT, "root": root, "source_sha256": source, "pages": 1}}})
        store.put(PDF, "objects/aa/" + "c" * 64 + "/" + "d" * 16 + "/ocr-manifest.json", {
            "version": 1, "kind": "pdf-ocr", "complete": True, "page_count": 1,
            "source_sha256": "c" * 64, "profile": "p", "pages": [
                {"p": 1, "source": "ocr", "i": path, "o": "objects/x.json.gz"}]})
        report = gc.ReferenceGraph(store).build()
        self.assertEqual(report["missing"], [])
        self.assertNotIn("referenced objects are missing", report["blockers"])

    def test_retired_input_with_open_review_evidence_is_collectible(self):
        store = MemoryStore()
        source = "a" * 64
        path = f"objects/aa/{source}/{'b' * 16}/ocr-input/page-000001.png"
        store.put(INPUT, path, b"input")
        store.put(ASSETS, "reader-index/v3/retirement.json", {
            "version": 1, "kind": "reader-v3-retirement", "resources": [], "retired_paths": [],
            "replacement_acks": {"hf": True, "pages": True}, "retired_inputs": {path: {
                "bucket": INPUT, "path": path, "source_sha256": source}}})
        store.put(ASSETS, "reader-index/open-review.json", {"resources": [{
            "bucket": INPUT, "path": path, "role": "review"}]})
        report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertIn(path, report["buckets"][INPUT]["candidates"])

    def test_pinned_all_format_sidecar_keeps_resources_without_mutable_base_reference(self):
        store = MemoryStore()
        document = "documents/text/txt/" + "a" * 64 + "/document.txt"
        snapshot = "reader-index/snapshots/" + "b" * 64 + "/reader_assets.json.gz"
        store.put(ASSETS, document, b"pinned text")
        store.put(ASSETS, snapshot, {"v": 1, "f": {"repo\0document.txt": {"s": 2, "m": "t", "p": document, "b": ASSETS}}})
        store.put(ASSETS, "reader-index/v3/current.json", {"resources": [{"bucket": ASSETS, "path": snapshot}]})
        report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertEqual(report["buckets"][ASSETS]["candidates"], [])

    def test_v3_automation_and_model_proposals_keep_pinned_inputs(self):
        store = MemoryStore()
        primary = "derived/migration-test/" + "a" * 32 + "/document.pdf"
        source = "objects/aa/source/ocr/page-000001.json.gz"
        store.put(PDF, primary, b"pdf")
        store.put(PDF, source, b"raw text")
        def ref(path):
            return {"bucket": PDF, "path": path, "sha256": "a" * 64, "bytes": 1, "role": "provenance"}
        store.put(ASSETS, "reader-index/v3/automation.json", {"version": 1, "kind": "reader-v3-automation",
            "tasks": {"task": {"spec": {"primary": ref(primary)}}}, "days": {}})
        store.put(ASSETS, "reader-index/v3/corrections/state.json", {"version": 1, "kind": "reader-v3-correction-state",
            "tasks": {"task": {"text_layer": ref(source)}}, "days": {}})
        store.put(ASSETS, "reader-index/v3/corrections/proposals/task/proposal.json", {
            "version": 1, "kind": "pdf-text-correction", "page": 1,
            "base_generation": "a" * 64, "raw_sha256": "b" * 64, "page_identity": "c" * 64,
            "replacements": [], "evidence": {"primary": ref(primary)}})
        report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertTrue(all(not value["candidates"] for value in report["buckets"].values()))

    def test_automation_keeps_pending_resources_but_not_unmaterialized_plans(self):
        store = MemoryStore()
        retired = 'reader-index/v3/candidates/' + 'a' * 64 + '.json'
        store.put(ASSETS, retired, {'resources': []})
        store.put(*gc.RETIREMENT_REF, {'version': 1, 'kind': 'reader-v3-retirement',
            'resources': [], 'replacement_acks': {'hf': True, 'pages': True}, 'retired_paths': [retired]})
        planned = 'objects/plan/absent.pdf'
        materialized = 'objects/plan/present.pdf'
        needed = 'objects/pending/needed.pdf'
        store.put(PDF, materialized, b'planned primary')
        store.put(ASSETS, 'reader-index/v3/automation.json', {
            'version': 1, 'kind': 'reader-v3-automation', 'days': {}, 'tasks': {
                'published': {'status': 'published', 'candidate': {'bucket': ASSETS, 'path': retired},
                              'resources': [{'bucket': PDF, 'path': 'objects/published/obsolete.pdf'}]},
                'pending': {'status': 'pending', 'spec': {
                    'primary_source': {'repo': 'fixture'}, 'primary': {'bucket': PDF, 'path': planned},
                    'resources': [{'bucket': PDF, 'path': needed}]}},
                'uploaded': {'status': 'uploaded', 'spec': {
                    'primary_source': {'repo': 'fixture'}, 'primary': {'bucket': PDF, 'path': materialized}}},
            },
        })
        graph = gc.ReferenceGraph(store)
        report = graph.build()
        self.assertEqual(report['blockers'], ['referenced objects are missing'])
        self.assertEqual(report['missing'], [f'{PDF}:{needed}'])
        self.assertIn((PDF, materialized), graph.references)
        self.assertNotIn((PDF, planned), graph.references)
        self.assertEqual(report['buckets'][ASSETS]['retired'], [retired])

    def test_native_djvu_primary_and_historical_visuals_are_retained_until_separate_retirement(self):
        import hashlib, shutil, tempfile
        from pathlib import Path
        from scripts import pdf_reading_v3 as v3
        from tests.djvu_fixture import build_djvu
        TOOLS = all(shutil.which(name) for name in ("cjb2", "c44", "djvm", "djvused", "ddjvu", "djvutxt"))
        if not TOOLS:
            self.skipTest("djvulibre command-line tools are not installed")
        store = MemoryStore()
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            raw = build_djvu(work).read_bytes()
            source = hashlib.sha256(raw).hexdigest()
            primary = f"objects/{source[:2]}/{source}/{'b' * 16}/document.djvu"
            orphan = f"objects/{source[:2]}/{source}/{'c' * 16}/document.djvu"
            old_page = f"objects/{source[:2]}/{source}/{'d' * 16}/pages/page-000001.png"
            store.put(PDF, primary, raw)
            store.put(PDF, orphan, raw)
            store.put(PDF, old_page, b'historical reading image')
            ref = {"bucket": PDF, "path": primary, "sha256": source, "bytes": len(raw), "role": "runtime"}
            read = lambda item: store.read_bytes(item["bucket"], item["path"])
            bundle = work / "bundle"
            spec = v3.generate_previews({"source_key": "book", "source_sha256": source, "primary": ref}, read, bundle)
            for path in (item for item in bundle.rglob("*") if item.is_file()):
                store.put(PDF, path.relative_to(bundle).as_posix(), path.read_bytes())
            reading, manifest = v3.build_reading(spec, read, bundle)
            self.assertEqual(manifest['preview']['status'], 'skipped')
            map_path = manifest['page_map']['path']
            for path in (item for item in bundle.rglob("*") if item.is_file()):
                store.put(PDF, path.relative_to(bundle).as_posix(), path.read_bytes())
        store.put(ASSETS, SIDECAR, {"v": 1, "f": {"book": {"s": 2, "m": "p", "p": reading["path"], "b": PDF}}})
        graph = gc.ReferenceGraph(store)
        report = graph.build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertIn((PDF, primary), graph.references)
        self.assertIn((PDF, map_path), graph.references)
        self.assertIn((PDF, reading['path']), graph.references)
        self.assertIn(orphan, report["buckets"][PDF]["candidates"])
        self.assertIn((PDF, old_page), graph.references)
        self.assertNotIn(old_page, report["buckets"][PDF]["candidates"])

        # A visual object that arrives between the first and final inventories
        # must receive the same protection before a deletion plan is produced.
        late = f"objects/{source[:2]}/{source}/{'e' * 16}/preview/page-000002.jxl"
        class LateStore(MemoryStore):
            def __init__(self, initial):
                self.objects = {bucket: dict(files) for bucket, files in initial.objects.items()}
                self.pdf_listings = 0
            def list_files(self, bucket, prefixes):
                if bucket == PDF:
                    self.pdf_listings += 1
                    if self.pdf_listings >= 2:
                        self.objects[PDF][late] = b'late visual'
                return super().list_files(bucket, prefixes)
        late_graph = gc.ReferenceGraph(LateStore(store))
        late_report = late_graph.build()
        self.assertTrue(late_report['graph_complete'], late_report['blockers'])
        self.assertIn((PDF, late), late_graph.references)
        self.assertNotIn(late, late_report['buckets'][PDF]['candidates'])

    def test_v3_text_review_retains_cross_bucket_evidence_and_raw_provenance(self):
        from scripts import pdf_reading_v3 as v3, pdf_text_layer as text
        from tests.test_pdf_text_layer import raw_page
        store = MemoryStore()
        raw_path = "objects/aa/raw/ocr/page-000001.json.gz"
        raw = raw_page("Text", .1)
        raw_bytes = gzip.compress(json.dumps(raw).encode())
        raw_ref = {"bucket": PDF, "path": raw_path, "sha256": hashlib.sha256(raw_bytes).hexdigest(),
                   "bytes": len(raw_bytes), "role": "provenance"}
        store.objects[PDF][raw_path] = raw_bytes
        layer = text.from_page(raw, "a" * 64, "en", raw_ref)
        evidence_path = "objects/aa/input/ocr-input/page-000001.png"
        evidence = b"lossless evidence"
        store.put(INPUT, evidence_path, evidence)
        page = {"p": 1, "i": evidence_path, "is": hashlib.sha256(evidence).hexdigest(), "ib": len(evidence)}
        with tempfile.TemporaryDirectory() as directory:
            bundle = Path(directory)
            ref = v3.build_text_bundle([layer], [page], Path("objects/aa/" + "a" * 64 + "/" + "b" * 16), bundle)
            for path in bundle.rglob("*"):
                if path.is_file():
                    store.objects[PDF][path.relative_to(bundle).as_posix()] = path.read_bytes()
        store.put(ASSETS, "reader-index/text-generation.json", {"resources": [ref]})
        report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertTrue(all(not b["candidates"] for b in report["buckets"].values()))

    def test_historical_pdf_page_manifest_still_protects_its_pages(self):
        store = MemoryStore()
        root = 'objects/aa/old-book/stream'
        manifest, first, second = (root + '/page-manifest.json',
                                   root + '/pages/page-000001.webp', root + '/pages/page-000002.webp')
        store.put(ASSETS, SIDECAR, {'v': 1, 'f': {'book': {'s': 2, 'm': 'p', 'p': manifest, 'b': PDF}}})
        store.put(PDF, manifest, {'version': 2, 'kind': 'pdf-pages', 'page_count': 2})
        store.put(PDF, first, b'historical page one')
        store.put(PDF, second, b'historical page two')
        report = gc.ReferenceGraph(store).build()
        self.assertTrue(report['graph_complete'], report['blockers'])
        self.assertNotIn(first, report['buckets'][PDF]['candidates'])
        self.assertNotIn(second, report['buckets'][PDF]['candidates'])
        store.objects[PDF].pop(second)
        report = gc.ReferenceGraph(store).build()
        self.assertFalse(report['graph_complete'])
        self.assertEqual(report['buckets'][PDF]['candidates'], [])

    def test_pdf_range_only_reference_protects_png_jxl_and_native_text(self):
        store = MemoryStore()
        root = "objects/aa/book/render"
        descriptor = f"{root}/render-range-000001-000001.json"
        png, jxl, text = f"{root}/ocr-input/page-000001.png", f"{root}/pages/page-000001.jxl", f"{root}/ocr/page-000001.json.gz"
        store.put(ASSETS, "reader-index/pdf_render_progress.json", {"version": 1, "files": {
            "book": {"ranges": {"000001-000001": {"path": descriptor}}},
        }})
        store.put(PDF, descriptor, {"version": 1, "kind": "pdf-render-range", "path": "upstream.pdf", "pages": [
            {"p": 1, "i": png, "j": jxl, "o": text, "ob": 50},
        ]})
        for bucket, path in ((INPUT, png), (INPUT, jxl), (PDF, text)):
            store.put(bucket, path, b"payload")
        store.put(INPUT, "objects/unused/ocr-input/page-000001.png", b"orphan")
        report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertEqual(report["buckets"][INPUT]["candidates"], ["objects/unused/ocr-input/page-000001.png"])
        self.assertEqual(report["buckets"][PDF]["candidates"], [])

    def test_mixed_djvu_manifest_keeps_lossless_reading_png_separate_from_retired_ocr_input(self):
        store = MemoryStore();source = 'a' * 64
        root = f'objects/aa/{source}/' + 'b' * 16
        page = root + '/pages/page-000001.png';color = root + '/pages/page-000002.jxl'
        manifest = {'version': 2, 'kind': 'pdf-pages', 'source_sha256': source,
            'source_format': 'djvu', 'page_count': 2, 'codec': 'mixed', 'images': [
                {'codec': 'png', 'sha256': 'c' * 64, 'bytes': 4},
                {'codec': 'jxl', 'sha256': 'd' * 64, 'bytes': 5}]}
        store.put(ASSETS, SIDECAR, {'v': 1, 'f': {'repo\0book.djvu': {'s': 2, 'm': 'p',
            'p': root + '/page-manifest.json', 'b': PDF}}})
        store.put(PDF, root + '/page-manifest.json', manifest)
        store.put(PDF, page, b'page');store.put(PDF, color, b'color')
        store.put(INPUT, root + '/ocr-input/page-000001.png', b'ocr')
        reference = gc.ReferenceGraph(store);report = reference.build()
        self.assertTrue(report['graph_complete'], report['blockers'])
        self.assertIn((PDF, page), reference.references)
        self.assertIn((PDF, color), reference.references)
        self.assertEqual(report['buckets'][PDF]['candidates'], [])
        self.assertEqual(report['buckets'][INPUT]['candidates'], [root + '/ocr-input/page-000001.png'])
        for changed in [{'codec': 'gif'}, {'source_format': 'pdf'},
                        {'images': manifest['images'][:1]}, {'images': [{**manifest['images'][0], 'codec': '../png'}, manifest['images'][1]]}]:
            store.put(PDF, root + '/page-manifest.json', {**manifest, **changed})
            self.assertFalse(gc.ReferenceGraph(store).build()['graph_complete'])

    def test_reading_png_in_render_range_uses_its_qualified_reading_bucket(self):
        store = MemoryStore();root = 'objects/aa/book/render'
        page = root + '/pages/page-000001.png'
        descriptor = root + '/render-range-000001-000001.json'
        store.put(ASSETS, 'reader-index/pdf_render_progress.json', {'version': 1, 'files': {
            'book': {'ranges': {'000001-000001': {'path': descriptor, 'bucket': PDF}}}}})
        store.put(PDF, descriptor, {'version': 1, 'kind': 'pdf-render-range', 'pages': [
            {'p': 1, 'r': page, 'rbucket': PDF, 'rs': 'a' * 64, 'rb': 4}]})
        store.put(PDF, page, b'page')
        graph = gc.ReferenceGraph(store);report = graph.build()
        self.assertTrue(report['graph_complete'], report['blockers'])
        self.assertIn((PDF, page), graph.references)

    def test_retiring_ocr_input_does_not_release_the_same_pages_lossless_reading_png(self):
        store = MemoryStore();source = 'a' * 64
        root = 'objects/aa/' + source + '/' + 'b' * 16
        reading = root + '/pages/page-000001.png'
        evidence = root + '/ocr-input/page-000001.png'
        store.put(ASSETS, 'reader-index/native-djvu.json', {'resources': [
            {'p': 1, 'r': reading, 'rs': 'c' * 64, 'rb': 4, 'rbucket': PDF,
             'i': evidence, 'is': 'd' * 64, 'ib': 3}]})
        store.put(ASSETS, 'reader-index/v3/retirement.json', {'version': 1, 'kind': 'reader-v3-retirement',
            'replacement_acks': {'hf': True, 'pages': True}, 'resources': [], 'retired_paths': [],
            'retired_inputs': {evidence: {'bucket': INPUT, 'path': evidence, 'source_sha256': source}}})
        store.put(PDF, reading, b'page');store.put(INPUT, evidence, b'ocr')
        graph = gc.ReferenceGraph(store);report = graph.build()
        self.assertTrue(report['graph_complete'], report['blockers'])
        self.assertIn((PDF, reading), graph.references)
        self.assertNotIn((INPUT, evidence), graph.references)
        self.assertEqual(report['buckets'][PDF]['candidates'], [])
        self.assertEqual(report['buckets'][INPUT]['candidates'], [evidence])

    def test_all_ebook_extensions_and_fallback_resources_are_kept(self):
        store = MemoryStore()
        for ext in ("epub", "mobi", "azw3", "fb2", "chm"):
            root = f"chapters/ebook/{ext}/hash/version"
            manifest = f"{root}/chapter-manifest.json"
            fallback = f"native/ebook/{ext}/hash/document.epub"
            store.put(ASSETS, f"chapters/ebook/{ext}/index.json", {"files": [
                {"manifest": manifest, "fallback": fallback, "bucket": ASSETS},
            ]})
            store.put(ASSETS, manifest, {"kind": "epub-chapters", "chapters": [
                {"path": "chapters/chapter-0001.xhtml"}], "search_index": {"path": "epub-search-index.json.gz"}})
            for path in ("chapters/chapter-0001.xhtml", "resources/chapter-0001/image.jpg",
                         "resources/chapter-0001/font.woff2", "epub-search-index.json.gz"):
                store.put(ASSETS, f"{root}/{path}", b"resource")
            store.put(ASSETS, fallback, b"epub")
        report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertEqual(report["buckets"][ASSETS]["candidates"], [])

    def test_retired_swf_index_does_not_pin_its_objects(self):
        store = MemoryStore()
        root = "media/swf/swf/" + "a" * 64
        store.put(ASSETS, "media/swf/index.json", {
            "version": 1, "kind": "media-stream-index",
            "files": [{"key": "fixture/reader\0clip.swf", "object": root + "/document.swf"}],
            "failures": []})
        store.put(ASSETS, "media/swf/index-00.json", {"files": [], "failures": []})
        store.put(ASSETS, root + "/document.swf", b"FWS")
        report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        candidates = set(report["buckets"][ASSETS]["candidates"])
        self.assertIn("media/swf/index.json", candidates)
        self.assertIn("media/swf/index-00.json", candidates)
        self.assertIn(root + "/document.swf", candidates)

    def test_legacy_pdf_bucket_provenance_does_not_block_or_pin_current_objects(self):
        store = MemoryStore()
        legacy = 'vomebook/pdf-pages-v2'
        old = 'objects/aa/' + 'a' * 64 + '/' + 'b' * 16 + '/document.pdf'
        current = 'objects/cc/' + 'c' * 64 + '/' + 'd' * 16 + '/document.pdf'
        manifest = 'objects/cc/' + 'c' * 64 + '/' + 'd' * 16 + '/derived-manifest.json'
        store.put(ASSETS, manifest, {
            'kind': 'pdf-derived-source', 'bucket': ASSETS, 'path': current,
            'previous_pdf': {'bucket': legacy, 'path': old, 'role': 'provenance'}})
        store.put(ASSETS, current, b'pdf')
        store.put(ASSETS, 'reader-index/derived_pdf_manifest.json', {
            'version': 1, 'kind': 'pdf-derived-source-index',
            'files': [{'new_path': current, 'bucket': ASSETS, 'previous_pdf': {
                'bucket': legacy, 'path': old, 'role': 'provenance'}}]})
        store.put(ASSETS, 'reader-index/reader_gc_consumers.json', {
            'version': 1, 'kind': 'reader-gc-consumers', 'receipts': {},
            'resources': [{'bucket': legacy, 'path': old}, {'bucket': ASSETS, 'path': current}]})
        graph = gc.ReferenceGraph(store)
        report = graph.build()
        self.assertTrue(report['graph_complete'], report['blockers'])
        self.assertNotIn((ASSETS, old), graph.references)
        self.assertIn((ASSETS, current), graph.references)
        self.assertTrue(all(not data['candidates'] for data in report['buckets'].values()))

    def test_static_pdf_web_office_text_spreadsheet_and_media_bundles(self):
        store = MemoryStore()
        for category, name in (("documents/pdf/pptx", "document.pdf"),
                               ("documents/web/mhtml", "document.html"),
                               ("documents/office/docx", "document.docx"),
                               ("documents/text/txt", "document.txt"),
                               ("documents/spreadsheet/xlsx", "document.html"),
                               ("media/audio/mp3", "audio.mp3"),
                               ("media/video/mp4", "video.mp4"),
                               ("media/swf/swf", "animation.swf")):
            root = f"{category}/hash"
            store.put(ASSETS, f"{category}/index.json", {"files": [{"object": f"{root}/{name}"}]})
            store.put(ASSETS, f"{root}/{name}", b"document")
            store.put(ASSETS, f"{root}/resources/cover.png", b"resource")
        report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertEqual(report["buckets"][ASSETS]["candidates"], [])

    def test_image_manifest_is_not_assumed_to_be_a_pdf_manifest(self):
        store = MemoryStore()
        root = "pages/image/tiff/hash"
        store.put(ASSETS, SIDECAR, {"v": 1, "f": {"image": {
            "s": 2, "p": f"{root}/page-manifest.json", "b": ASSETS}}})
        store.put(ASSETS, f"{root}/page-manifest.json", {"kind": "image-page-stream", "page_count": 1,
            "pages": [{"path": "pages/page-000001.webp"}]})
        store.put(ASSETS, f"{root}/pages/page-000001.webp", b"image")
        report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])

    def test_sidecar_associated_pdf_and_ocr_have_separate_buckets(self):
        store = MemoryStore()
        manifest = "objects/aa/book/stream/page-manifest.json"
        pdf = "documents/pdf/ppt/hash/document.pdf"
        ocr = "objects/aa/book/text/ocr-manifest.json"
        store.put(ASSETS, SIDECAR, {"v": 1, "f": {"book": {
            "p": manifest, "b": PDF, "pd": pdf, "pdb": ASSETS, "o": ocr, "ob": PDF}}})
        store.put(PDF, manifest, {"kind": "pdf-pages", "page_count": 1})
        store.put(PDF, "objects/aa/book/stream/pages/page-000001.webp", b"image")
        store.put(ASSETS, pdf, b"pdf")
        store.put(PDF, ocr, {"kind": "pdf-ocr", "book_text": {"path": "objects/aa/book/text/ocr/book-text.json.gz"}})
        store.put(PDF, "objects/aa/book/text/ocr/book-text.json.gz", b"text")
        report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertTrue(all(not data["candidates"] for data in report["buckets"].values()))

    def test_derived_pdf_shard_checkpoint_and_pending_review_are_roots(self):
        store = MemoryStore()
        pdf = "derived/weekly-djvu/hash/document.pdf"
        evidence = "objects/aa/book/render/ocr-input/page-000001.png"
        store.put(PDF, "reader-index/derived_pdf_manifest.json", {"files": [{"new_path": pdf, "bucket": PDF}]})
        store.put(PDF, pdf, b"pdf")
        store.put(ASSETS, "reader-index/review_queue.json", {"resources": [{"path": evidence, "bucket": INPUT}]})
        store.put(INPUT, evidence, b"evidence")
        store.put(ASSETS, "pages/image/index.json", {"files": []})
        store.put(ASSETS, "pages/image/index-00.json", {"files": [{"object": "pages/image/png/partial/image.webp"}]})
        store.put(ASSETS, "pages/image/png/partial/image.webp", b"checkpoint")
        report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertTrue(all(not data["candidates"] for data in report["buckets"].values()))

    def test_root_validation_preserves_kind_and_inherited_failure_precedence(self):
        # A recognized kind wins over the sidecar filename, but it doesn't
        # bypass the shared shape and per-entry checks on other collections.
        payload = {'kind': 'reader-v3-retirement', 'version': 1,
                   'replacement_acks': {'hf': True, 'pages': True}, 'retired_paths': [],
                   'files': 'invalid', 'resources': [None], 'leases': 'invalid'}
        cases = (
            ({'version': 2}, 'invalid retirement state'),
            ({}, 'invalid root entries'),
            ({'files': {}}, 'invalid root entry'),
            ({'files': {}, 'resources': []}, 'invalid root entries'),
        )
        ref = (ASSETS, SIDECAR)
        for overrides, first_error in cases:
            with self.subTest(overrides=overrides):
                graph = gc.ReferenceGraph(MemoryStore())
                graph.process(ref, {**payload, **overrides})
                self.assertEqual(graph.blockers, {f'{first_error}: {ASSETS}:{SIDECAR}'})
                self.assertEqual(graph.direct[ref], set())

        graph = gc.ReferenceGraph(MemoryStore())
        graph.expected_resources[ref] = {'role': 'runtime', 'sha256': 'a' * 64}
        graph.loaded_digests[ref] = 'b' * 64
        graph.process(ref, {**payload, 'version': 2})
        self.assertEqual(graph.blockers, {f'retained resource checksum mismatch: {ASSETS}:{SIDECAR}'})
        self.assertEqual(graph.direct[ref], set())

    def test_manifest_validation_rejects_bad_shape_before_emitting_implicit_pages(self):
        path = 'objects/book/stream/page-manifest.json'
        payload = {'kind': 'pdf-pages', 'page_count': 1, 'codec': 'mixed',
                   'source_format': 'djvu', 'images': [{'sha256': 'a' * 64, 'bytes': True, 'codec': 'png'}]}
        cases = (
            ({'page_count': True, 'codec': 'unknown'}, 'invalid page count'),
            ({'codec': 'unknown'}, 'unknown page codec'),
            ({}, 'invalid mixed DjVu page resources'),
        )
        for overrides, first_error in cases:
            with self.subTest(overrides=overrides):
                graph = gc.ReferenceGraph(MemoryStore())
                graph.process((PDF, path), {**payload, **overrides})
                self.assertEqual(graph.blockers, {f'{first_error}: {PDF}:{path}'})
                self.assertEqual(graph.references, set())

    def test_missing_or_invalid_manifest_blocks_all_candidates(self):
        for raw in (None, b"invalid JSON", b'{"kind":"future-format"}'):
            with self.subTest(raw=raw):
                store = MemoryStore()
                path = "objects/book/render-manifest.json"
                store.put(ASSETS, SIDECAR, {"v": 1, "f": {"book": {"p": path, "b": PDF}}})
                if raw is not None:
                    store.put(PDF, path, raw)
                store.put(INPUT, "objects/unclaimed/input.png", b"input")
                report = gc.ReferenceGraph(store).build()
                self.assertFalse(report["graph_complete"])
                self.assertEqual(report["buckets"][INPUT]["candidates"], [])

    def test_permission_failure_or_skipped_input_is_incomplete(self):
        store = MemoryStore()
        original = store.list_files
        def denied(bucket, prefixes):
            if bucket == INPUT:
                raise PermissionError("denied")
            return original(bucket, prefixes)
        with patch.object(store, "list_files", side_effect=denied):
            self.assertFalse(gc.ReferenceGraph(store).build()["graph_complete"])
        self.assertFalse(gc.ReferenceGraph(store, include_input=False).build()["graph_complete"])

    def test_root_change_and_new_root_during_scan_converge_on_latest_versions(self):
        store = MemoryStore()
        original = store.read_bytes
        reads = 0
        def racing_read(bucket, path):
            nonlocal reads
            if path == SIDECAR:
                reads += 1
                if reads == 2:
                    store.put(ASSETS, SIDECAR, {"v": 1, "f": {"new": {"s": 4}}})
            return original(bucket, path)
        with patch.object(store, "read_bytes", side_effect=racing_read):
            report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertGreaterEqual(reads, 3)
        original_list = store.list_files
        pdf_lists = 0
        def racing_list(bucket, prefixes):
            nonlocal pdf_lists
            if bucket == PDF:
                pdf_lists += 1
                if pdf_lists == 2:
                    store.put(PDF, "reader-index/new.json", {"files": {}})
            return original_list(bucket, prefixes)
        with patch.object(store, "list_files", side_effect=racing_list):
            report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertIn(f"{PDF}:reader-index/new.json", report["roots"])

    def test_root_that_never_stops_changing_blocks_the_report(self):
        store = MemoryStore()
        original = store.read_bytes
        reads = 0
        def churning_read(bucket, path):
            nonlocal reads
            if path == SIDECAR:
                reads += 1
                store.put(ASSETS, SIDECAR, {"v": 1, "f": {str(reads): {"s": reads}}})
            return original(bucket, path)
        with patch.object(store, "read_bytes", side_effect=churning_read):
            report = gc.ReferenceGraph(store, max_rounds=3).build()
        self.assertFalse(report["graph_complete"])
        self.assertIn("root inventory did not stabilize after 3 rounds", report["blockers"])

    def test_root_in_new_directory_found_by_full_pass_is_read(self):
        store = MemoryStore()
        roots_only = []
        def list_roots(bucket, parents):
            roots_only.append(bucket)
            return {path: None for path in store.objects[bucket] if gc.is_root(path) and (
                path.startswith("reader-index/") or any(
                    path.startswith(parent) and "/" not in path[len(parent):] for parent in parents))}
        store.list_roots = list_roots
        page = "chapters/ebook/new/objects/book/chapter-0001.xhtml"
        store.put(ASSETS, page, b"chapter")
        original = store.list_files
        calls = 0
        def late_index(bucket, prefixes):
            nonlocal calls
            if bucket == ASSETS:
                calls += 1
                if calls == 2:
                    store.put(ASSETS, "chapters/ebook/new/index.json", {"files": {"book": {"path": page}}})
            return original(bucket, prefixes)
        with patch.object(store, "list_files", side_effect=late_index):
            report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertIn(f"{ASSETS}:chapters/ebook/new/index.json", report["roots"])
        self.assertEqual(report["buckets"][ASSETS]["candidates"], [])
        self.assertTrue(roots_only)

    def test_deadline_writes_an_incomplete_report_instead_of_running_on(self):
        store = MemoryStore()
        store.put(ASSETS, "reader-index/manifest.json", {"files": {}})
        report = gc.ReferenceGraph(store, deadline=gc.time.monotonic() - 1).build()
        self.assertFalse(report["graph_complete"])
        self.assertTrue(any("deadline reached" in blocker for blocker in report["blockers"]))

    def test_handoff_published_after_catalog_read_resolves_without_blocker(self):
        store = MemoryStore()
        root = "objects/aa/book/render"
        store.put(PDF, root + "/pages/page-000001.webp", b"page")
        catalog = {"version": 1, "kind": "reader-catalog", "current": {"generation": "old"},
                   "generations": {"old": {"generation": "old", "status": "current", "references": []}}}
        store.put(ASSETS, "reader-index/reader_catalog.json", catalog)
        store.put(ASSETS, "reader-index/processing/released.json", {
            "kind": "reader-processing-roots", "status": "released", "generation": "new",
            "resources": [{"bucket": PDF, "root": root}]})
        original = store.read_bytes
        def publish_after_first_catalog_read(bucket, path):
            raw = original(bucket, path)
            if path == "reader-index/processing/released.json":
                store.put(ASSETS, "reader-index/reader_catalog.json", {
                    **catalog, "current": {"generation": "new"}, "generations": {
                        "old": {"generation": "old", "status": "superseded", "references": []},
                        "new": {"generation": "new", "status": "current", "references": []}}})
            return raw
        with patch.object(store, "read_bytes", side_effect=publish_after_first_catalog_read):
            report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])

    def test_object_listed_after_initial_inventory_is_not_missing(self):
        store = MemoryStore()
        path = "objects/late/book/document.pdf"
        store.put(ASSETS, "reader-index/manifest.json", {"files": {"book": {"object": path, "bucket": PDF}}})
        original = store.list_files
        calls = 0
        def late_list(bucket, prefixes):
            nonlocal calls
            if bucket == PDF:
                calls += 1
                if calls == 2:
                    store.put(PDF, path, b"pdf")
                    store.put(PDF, "objects/late/book/companion.css", b"css")
            return original(bucket, prefixes)
        with patch.object(store, "list_files", side_effect=late_list):
            report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertEqual(report["buckets"][PDF]["candidates"], [])

    def test_reference_dropped_by_newer_root_version_is_not_missing(self):
        store = MemoryStore()
        root_path = "reader-index/manifest.json"
        store.put(ASSETS, root_path, {"files": {"book": {"object": "objects/gone/book.pdf", "bucket": PDF}}})
        original = store.read_bytes
        reads = 0
        def replace_root(bucket, path):
            nonlocal reads
            raw = original(bucket, path)
            if path == root_path:
                reads += 1
                if reads == 1:
                    store.put(ASSETS, root_path, {"files": {}})
            return raw
        with patch.object(store, "read_bytes", side_effect=replace_root):
            report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertEqual(report["missing"], [])

    def test_catalog_stream_keeps_generation_ids_but_only_live_references(self):
        from scripts.reader_gc_stream import catalog_json
        shared = {"bucket": PDF, "path": "objects/shared.pdf"}
        catalog = {"version": 1, "kind": "reader-catalog", "current": {"generation": "c"}, "generations": {
            "a": {"generation": "a", "status": "superseded", "superseded_at": "2026-01-01T00:00:00+00:00",
                  "replacement_acks": {"hf": True, "pages": True},
                  "references": [{"bucket": PDF, "path": "objects/old.pdf"}]},
            "b": {"generation": "b", "status": "superseded", "superseded_at": "2026-01-01T00:00:00+00:00",
                  "references": [shared]},
            "c": {"generation": "c", "status": "current", "references": [shared, {"bucket": PDF, "path": "objects/new.pdf"}]}},
            "retired_generations": {"z": {"replacement_generation": "c", "replacement_acks": {"hf": True, "pages": True}}}}
        raw = json.dumps(catalog, sort_keys=True).encode()
        payload, digest = catalog_json([raw[:17], raw[17:]])
        self.assertEqual(digest, hashlib.sha256(raw).hexdigest())
        self.assertEqual(set(payload["generations"]), {"a", "b", "c"})
        self.assertTrue(payload["generations"]["a"]["gc_stub"])
        self.assertNotIn("references", payload["generations"]["a"])
        kept = payload["generations"]["b"]["references"] + payload["generations"]["c"]["references"]
        self.assertEqual(sorted(ref["path"] for ref in kept), ["objects/new.pdf", "objects/shared.pdf"])
        self.assertEqual(payload["retired_generations"], catalog["retired_generations"])
        self.assertEqual(payload["current"], {"generation": "c"})

    def test_retirement_journal_can_reclaim_its_own_superseded_roots(self):
        # GC's own bookkeeping used to be permanently unmanaged: the retirement
        # journal said these roots were released, but no tier could delete them.
        store = MemoryStore()
        generation = "a" * 64
        retired = [f"reader-index/v3/promotions/{generation}.json",
                   f"reader-index/v3/generations/{generation}/catalog.json",
                   "reader-index/processing/v3-" + "b" * 32 + ".json"]
        kept = "reader-index/v3/promotions/" + "c" * 64 + ".json"
        for path in retired + [kept]:
            store.put(ASSETS, path, {"kind": "reader-v3-history", "generation": generation,
                                     "resources": []})
        store.put(ASSETS, "reader-index/v3/retirement.json", {
            "version": 1, "kind": "reader-v3-retirement", "resources": [],
            "retired_paths": retired, "replacement_acks": {"hf": True, "pages": True}})
        report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertEqual(report["buckets"][ASSETS]["retired"], sorted(retired))
        self.assertEqual(report["buckets"][ASSETS]["candidates"], sorted(retired))
        self.assertEqual(report["buckets"][ASSETS]["unmanaged"], [])
        self.assertNotIn(kept, report["buckets"][ASSETS]["candidates"])

    def test_report_only_incomplete_graph_can_exit_zero(self):
        self.assertEqual(gc.report_exit_code({"graph_complete": True}), 0)
        self.assertEqual(gc.report_exit_code({"graph_complete": False}), 1)
        self.assertEqual(gc.report_exit_code({"graph_complete": False}, allow_incomplete=True), 0)

    def test_gc_run_journals_are_retained_not_reported_as_unknown_formats(self):
        store = MemoryStore()
        store.put(ASSETS, "reader-index/gc/123/collection.json", {"version": 1})
        store.put(ASSETS, "reader-index/gc/123/progress.json", {"version": 1})
        store.put(ASSETS, "reader-index/reader_gc_acknowledgments.json", {
            "version": 1, "kind": "reader-gc-acknowledgments",
            "current": {"generation": "a" * 32, "catalog_sha256": "b" * 64}})
        report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertEqual(report["buckets"][ASSETS]["retained"],
                         ["reader-index/gc/123/collection.json",
                          "reader-index/gc/123/progress.json",
                          "reader-index/reader_gc_acknowledgments.json"])
        self.assertEqual(report["buckets"][ASSETS]["unmanaged"], [])
        self.assertEqual(report["buckets"][ASSETS]["candidates"], [])

    def test_retired_root_that_is_still_pinned_is_not_a_candidate(self):
        store = MemoryStore()
        path = "reader-index/v3/promotions/" + "a" * 64 + ".json"
        store.put(ASSETS, path, {"kind": "reader-v3-history", "generation": "a" * 64,
                                 "resources": []})
        store.put(ASSETS, "reader-index/v3/retirement.json", {
            "version": 1, "kind": "reader-v3-retirement", "resources": [],
            "retired_paths": [path], "replacement_acks": {"hf": True, "pages": True}})
        store.put(ASSETS, "reader-index/audit.json", {"resources": [
            {"bucket": ASSETS, "path": path}]})
        report = gc.ReferenceGraph(store).build()
        self.assertTrue(report["graph_complete"], report["blockers"])
        self.assertEqual(report["buckets"][ASSETS]["retired"], [])
        self.assertNotIn(path, report["buckets"][ASSETS]["candidates"])

    def test_unknown_formats_are_reported_and_never_deleted(self):
        store = MemoryStore()
        store.put(ASSETS, "new-format/content.bin", b"data")
        store.put(PDF, "objects/orphan/page.svg", b"svg")
        graph = gc.ReferenceGraph(store)
        report = graph.build()
        self.assertEqual(report["buckets"][ASSETS]["unmanaged"], ["new-format/content.bin"])
        self.assertEqual(report["buckets"][PDF]["formats"][".svg"], 1)
        self.assertFalse(report["deletion_enabled"])

    def test_ambiguous_unqualified_paths_preserve_both_buckets(self):
        store = MemoryStore()
        path = "objects/shared/document.pdf"
        store.put(ASSETS, "reader-index/manifest.json", {"files": {"book": {"path": path}}})
        store.put(ASSETS, path, b"pdf1")
        store.put(INPUT, path, b"pdf2")
        report = gc.ReferenceGraph(store).build()
        self.assertEqual(report["ambiguous_paths"], [path])
        self.assertTrue(all(not data["candidates"] for data in report["buckets"].values()))

    def test_released_processing_root_does_not_keep_objects_but_uploaded_does(self):
        store = MemoryStore()
        root = "objects/aa/book/render"
        path = root + "/pages/page-000001.webp"
        store.put(PDF, path, b"page")
        store.put(ASSETS, "reader-index/processing/released.json", {
            "kind": "reader-processing-roots", "status": "released", "generation": "generation", "resources": [
                {"bucket": PDF, "root": root}],
        })
        store.put(ASSETS, "reader-index/reader_catalog.json", {
            "version": 1, "kind": "reader-catalog", "current": {"generation": "generation"},
            "generations": {"generation": {"generation": "generation", "status": "current", "references": []}},
        })
        report = gc.ReferenceGraph(store).build()
        self.assertIn(path, report["buckets"][PDF]["candidates"])
        store.put(ASSETS, "reader-index/processing/uploaded.json", {
            "kind": "reader-processing-roots", "status": "uploaded", "resources": [
                {"bucket": PDF, "root": root}],
        })
        report = gc.ReferenceGraph(store).build()
        self.assertNotIn(path, report["buckets"][PDF]["candidates"])

    def test_canonical_processing_reference_keeps_released_metadata_only(self):
        for index_bucket in (ASSETS, PDF):
            with self.subTest(index_bucket=index_bucket):
                store = MemoryStore()
                path = 'reader-index/processing/stream-upload-' + 'a' * 32 + '.json'
                orphan = 'documents/text/txt/old/document.txt'
                store.put(ASSETS, path, {
                    'kind': 'reader-processing-roots', 'status': 'released', 'generation': 'current',
                    'resources': [{'bucket': ASSETS, 'root': orphan.rsplit('/', 1)[0]}]})
                store.put(ASSETS, orphan, b'old')
                store.put(ASSETS, 'reader-index/reader_catalog.json', {
                    'version': 1, 'kind': 'reader-catalog', 'current': {'generation': 'current'},
                    'generations': {'current': {'generation': 'current', 'status': 'current',
                                                'references': []}}})
                index = 'documents/text/txt/index.json'
                store.put(index_bucket, index, {'files': [{'bucket': index_bucket,
                                                          'processing_roots': [path]}]})
                graph = gc.ReferenceGraph(store)
                report = graph.build()
                self.assertTrue(report['graph_complete'], report['blockers'])
                self.assertIn((ASSETS, path), graph.direct[(index_bucket, index)])
                self.assertIn((ASSETS, path), graph.references)
                self.assertNotIn(path, report['buckets'][ASSETS]['candidates'])
                self.assertEqual(report['processing_retirements'], [])
                self.assertIn(orphan, report['buckets'][ASSETS]['candidates'])
                # Removing the canonical owner makes the released row collectible.
                store.put(index_bucket, index, {'files': []})
                report = gc.ReferenceGraph(store).build()
                self.assertTrue(report['graph_complete'], report['blockers'])
                self.assertIn(path, report['buckets'][ASSETS]['candidates'])
                self.assertEqual([entry['path'] for entry in report['processing_retirements']], [path])

    def test_absent_canonical_processing_reference_is_not_recreated_or_traversed(self):
        store = MemoryStore()
        path = 'reader-index/processing/office-chapters-' + 'a' * 32 + '.json'
        store.put(ASSETS, 'chapters/ebook/epub/index.json', {'files': [{'processing_roots': [path]}]})
        store.put(ASSETS, 'reader-index/v3/retirement.json', {
            'version': 1, 'kind': 'reader-v3-retirement', 'resources': [],
            'retired_paths': [path], 'replacement_acks': {'hf': True, 'pages': True}})
        before = {bucket: dict(objects) for bucket, objects in store.objects.items()}
        graph = gc.ReferenceGraph(store)
        report = graph.build()
        self.assertTrue(report['graph_complete'], report['blockers'])
        self.assertEqual(report['missing'], [])
        self.assertNotIn((ASSETS, path), graph.references)
        self.assertNotIn((ASSETS, path), graph.seen)
        self.assertEqual(store.objects, before)

    def test_gc_observation_requires_two_pass_grace_and_never_deletes(self):
        store = MemoryStore()
        orphan = "objects/orphan/document.pdf"
        store.put(PDF, orphan, b"orphan")
        report = gc.ReferenceGraph(store).build()
        state, first = gc.plan_retention({"version": 1, "kind": "reader-gc-state", "orphans": {}}, report, 14, 0)
        self.assertEqual((first["marked"], first["past_grace"], first["deletion_authorized"]), (1, 0, False))
        state["orphans"][f"{PDF}:{orphan}"]["first_seen"] = (date.today() - timedelta(days=15)).isoformat()
        report = gc.ReferenceGraph(store).build()
        _state, second = gc.plan_retention(state, report, 14, 0)
        self.assertEqual((second["past_grace"], second["deletion_authorized"]), (1, False))
        self.assertIn(orphan, store.objects[PDF])

    def test_scheduled_observation_requires_24_exact_hours_and_restarts_after_a_pin(self):
        path = 'pages/image/png/' + 'a' * 64 + '/document.webp'
        key = f'{ASSETS}:{path}'
        report = {'graph_complete': True, 'buckets': {ASSETS: {'candidates': [path]}}}
        start = datetime(2026, 11, 18, 23, 59, 59, 500000, tzinfo=timezone.utc)
        state = {'orphans': {key: {'first_seen': '2020-01-01'}}}
        state, eligible = gc.plan_scheduled_retention(state, report, {key}, now=start)
        self.assertEqual(eligible, set())
        self.assertEqual(state['orphans'][key], {'first_seen': '2020-01-01', 'first_seen_at': start.isoformat()})
        for delta, expected in ((timedelta(seconds=1), set()),
                                (timedelta(days=1, microseconds=-1), set()),
                                (timedelta(days=1), {(ASSETS, path)})):
            same, eligible = gc.plan_scheduled_retention(state, report, {key}, now=start + delta)
            self.assertEqual(eligible, expected)
            self.assertEqual(same, state)
        later = start + timedelta(days=2)
        state, eligible = gc.plan_scheduled_retention(state, report, set(), now=later)
        self.assertEqual(state['orphans'][key], {'first_seen': '2020-01-01'})
        self.assertEqual(eligible, set())
        state, eligible = gc.plan_scheduled_retention(state, report, {key}, now=later)
        self.assertEqual(state['orphans'][key]['first_seen_at'], later.isoformat())
        self.assertEqual(eligible, set())
        empty = {**report, 'buckets': {ASSETS: {'candidates': []}}}
        state, eligible = gc.plan_scheduled_retention(state, empty, {key}, now=later)
        self.assertEqual(state['orphans'], {})
        self.assertEqual(eligible, set())

    def test_scheduled_observation_ignores_invalid_legacy_or_future_instants(self):
        now = datetime(2026, 11, 19, tzinfo=timezone.utc)
        path = 'test'
        key = f'{ASSETS}:{path}'
        report = {'graph_complete': True, 'buckets': {ASSETS: {'candidates': [path]}}}
        for value in ('2020-01-01', 'garbage', None, '2020-01-01T00:00:00', '2099-01-01T00:00:00Z'):
            with self.subTest(value=value):
                state = {'orphans': {key: {'first_seen_at': value}}}
                migrated, eligible = gc.plan_scheduled_retention(state, report, {key}, now=now)
                self.assertEqual(eligible, set())
                self.assertEqual(migrated['orphans'][key]['first_seen_at'], now.isoformat())
        old = {'orphans': {key: {'first_seen_at': '2026-11-18T08:00:00+08:00'}}}
        self.assertEqual(gc.plan_scheduled_retention(old, report, {key}, now=now)[1], {(ASSETS, path)})
        with self.assertRaisesRegex(RuntimeError, 'incomplete'):
            gc.plan_scheduled_retention(old, {**report, 'graph_complete': False}, {key}, now=now)

    def test_gc_observation_aborts_when_a_root_is_unreadable(self):
        store = MemoryStore()
        store.put(PDF, "reader-index/pdf_ocr_manifest.json", b"bad")
        report = gc.ReferenceGraph(store).build()
        with self.assertRaises(RuntimeError):
            gc.plan_retention({"version": 1, "kind": "reader-gc-state", "orphans": {}}, report, 14, 0)

    def test_released_record_without_generation_keeps_inputs_and_blocks_graph(self):
        store = MemoryStore()
        root = "objects/aa/book/render"
        store.put(INPUT, root + "/ocr-input/page-000001.png", b"input")
        store.put(ASSETS, "reader-index/processing/released.json", {
            "kind": "reader-processing-roots", "status": "released", "generation": "missing",
            "resources": [{"bucket": INPUT, "root": root}],
        })
        report = gc.ReferenceGraph(store).build()
        self.assertFalse(report["graph_complete"])
        self.assertEqual(report["buckets"][INPUT]["unreferenced"], [])

    def test_manual_gc_report_cannot_record_observations_or_delete(self):
        root = Path(__file__).resolve().parents[1]
        path = root / '.github/workflows/reader-gc.yml'
        if not path.is_file() and sorted(p.name for p in (root / '.github/workflows').glob('*.yml')) == ['pdf-account-worker.yml']:
            self.skipTest('central GC report workflow is not distributed to account workers')
        workflow = yaml.safe_load(path.read_text())
        triggers = workflow.get('on', workflow.get(True))
        self.assertEqual(set(triggers), {'workflow_dispatch'})
        self.assertNotIn('record_observations', triggers['workflow_dispatch']['inputs'])
        self.assertEqual(workflow['permissions'], {'contents': 'read'})
        self.assertEqual(workflow['concurrency']['group'], 'reader-gc-report')
        commands = "\n".join(step.get("run", "") for step in workflow["jobs"]["gc"]["steps"])
        self.assertIn("python scripts/reader_gc_graph.py", commands)
        self.assertIn("--storage s3", commands)
        self.assertLessEqual(workflow["jobs"]["gc"]["timeout-minutes"], 360)
        self.assertNotIn("--apply", commands)
        self.assertNotIn("--record-observations", commands)
        artifacts = [step for step in workflow["jobs"]["gc"]["steps"] if "upload-artifact" in step.get("uses", "")]
        self.assertEqual(artifacts[0]["if"], "always()")

    def test_conversion_processing_roots_are_valid_retirement_roots(self):
        import re
        pattern = re.compile(
            r"reader-index/(?:v3/(?:promotions/[0-9a-f]{64}\.json|generations/[0-9a-f]{64}/catalog\.json|candidates/[0-9a-f]{64}\.json)|processing/(?:v3|djvu|office-chapters)-[0-9a-f]{32}\.json)"
        )
        for path in (
                "reader-index/processing/djvu-" + "a" * 32 + ".json",
                "reader-index/processing/office-chapters-" + "b" * 32 + ".json"):
            self.assertRegex(path, pattern)


class CollectionPinVerificationTests(unittest.TestCase):
    def fixture(self):
        from tests.test_ccrd_raw_bootstrap_pin import BootstrapPinTests
        fixture = BootstrapPinTests('runTest')
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        return fixture

    def test_collection_pin_verification_enables_candidates_after_member_proof(self):
        from scripts import ccrd_raw_staging_pin as pin
        from tests.test_ccrd_raw_bootstrap_pin import exact_digest_spy
        fixture = self.fixture()
        path, _, objects, _ = fixture.complete_pin()
        reader = MemoryStore()
        reader.objects[pin.BUCKET].update(objects)
        exact_digest_spy(reader)
        unused = 'objects/unreferenced.bin'
        reader.put(gc.READER_ASSETS_BUCKET, unused, b'unrelated')
        reference = gc.ReferenceGraph(reader, verify_collection_pins=True)
        report = reference.build()
        self.assertTrue(report['graph_complete'], report['blockers'])
        self.assertEqual(report['verified_collection_pins'], [path])
        self.assertNotIn('verified_bootstrap_pins', report)
        self.assertIn(unused, report['buckets'][gc.READER_ASSETS_BUCKET]['candidates'])
        self.assertIn((pin.BUCKET, path), reference.references)
        now = datetime(2026, 12, 19, 12, tzinfo=timezone.utc)
        key = f'{gc.READER_ASSETS_BUCKET}:{unused}'
        state, eligible = gc.plan_scheduled_retention({}, report, {key}, now=now)
        self.assertEqual(eligible, set())
        self.assertEqual(state['orphans'][key]['first_seen_at'], now.isoformat())

    def test_default_graph_still_blocks_observed_pins_without_collection_mode(self):
        from scripts import ccrd_raw_staging_pin as pin
        fixture = self.fixture()
        path, _, objects, _ = fixture.complete_pin()
        reader = MemoryStore()
        reader.objects[pin.BUCKET].update(objects)
        report = gc.ReferenceGraph(reader).build()
        self.assertFalse(report['graph_complete'])
        self.assertTrue(any('collection remains blocked' in item for item in report['blockers']))
        self.assertTrue(all(not entry['candidates'] for entry in report['buckets'].values()))
        self.assertNotIn('verified_collection_pins', report)

    def test_collection_pin_verification_fails_closed_on_member_drift(self):
        from scripts import ccrd_raw_staging_pin as pin
        from tests.test_ccrd_raw_bootstrap_pin import exact_digest_spy
        fixture = self.fixture()
        path, _, objects, _ = fixture.complete_pin()
        changed = next(iter(paths for paths in sorted(objects)
                            if not paths.endswith('.json') and objects[paths]))
        objects[changed] = b'x' * len(objects[changed])
        reader = MemoryStore()
        reader.objects[pin.BUCKET].update(objects)
        exact_digest_spy(reader)
        reader.put(gc.READER_ASSETS_BUCKET, 'objects/unreferenced.bin', b'unrelated')
        report = gc.ReferenceGraph(reader, verify_collection_pins=True).build()
        self.assertFalse(report['graph_complete'])
        self.assertEqual(report['verified_collection_pins'], [])
        self.assertIn(f'bootstrap pin verification SHA-256 mismatch: {pin.BUCKET}:{changed}',
                      report['blockers'])
        self.assertTrue(all(not entry['candidates'] for entry in report['buckets'].values()))

    def test_report_and_collection_pin_modes_are_mutually_exclusive(self):
        with self.assertRaisesRegex(ValueError, 'mutually exclusive'):
            gc.ReferenceGraph(MemoryStore(), verify_bootstrap_pins=True, verify_collection_pins=True)


class CanonicalOcrPublicationTests(unittest.TestCase):
    def test_catalog_snapshot_precedes_pointer_and_does_not_claim_consumer_acceptance(self):
        sidecar = {"v": 1, "f": {"book": {"p": "objects/book/document.pdf", "b": PDF}}}
        writes = []
        with patch.object(reader_bucket, "read_json", side_effect=FileNotFoundError), \
                patch.object(reader_bucket, "publish_indexes", side_effect=lambda data, token: writes.append(("snapshot", data))), \
                patch.object(reader_bucket, "publish_json", side_effect=lambda path, data, token: writes.append(("catalog", data))):
            generation = reader_bucket.publish_catalog(sidecar)
        self.assertEqual([kind for kind, data in writes], ["snapshot", "catalog"])
        catalog = writes[1][1]
        entry = catalog["generations"][generation]
        self.assertEqual(entry["acks"], {"hf": False, "pages": False})
        compressed = writes[0][1][entry["snapshot"]["path"]]
        self.assertEqual(json.loads(gzip.decompress(compressed)), sidecar)
        self.assertEqual(entry["snapshot"]["bytes"], len(compressed))

    def test_acknowledgment_rejects_wrong_generation_or_sidecar_identity(self):
        catalog, generation = gc.reader_lifecycle.catalog_generation({"v": 1, "f": {}})
        with patch.object(reader_bucket, "read_json", return_value=catalog), \
                patch.object(reader_bucket, "publish_json") as write:
            for expected, digest in (("stale", catalog["generations"][generation]["sidecar_sha256"]),
                                     (generation, "wrong")):
                with self.assertRaises(ValueError):
                    reader_bucket.acknowledge_catalog("pages", expected, digest)
            write.assert_not_called()

    def test_index_batch_uses_only_current_bucket(self):
        observed = []
        def upload(bucket, add, token):
            from pathlib import Path
            observed.append((bucket, {remote: Path(local).read_bytes() for local, remote in add}))
        with patch.object(reader_bucket, "batch_bucket_files", side_effect=upload):
            reader_bucket.publish_indexes({"reader-index/a.json": b"{}", "reader-index/b.json.gz": b"gzip"})
        self.assertEqual(observed, [(ASSETS, {"reader-index/a.json": b"{}", "reader-index/b.json.gz": b"gzip"})])


if __name__ == "__main__":
    unittest.main()
