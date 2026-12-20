import io
import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import yaml

from scripts import reader_stream_index as index
from scripts import pilot_epub_chapters as ebook
from scripts import pilot_media_stream as media
from scripts import pilot_spreadsheet_stream as spreadsheet
from scripts import pilot_web_stream as web
from scripts import finalize_ebook_indexes as finalize_ebook
from scripts import finalize_media_indexes as finalize_media


BUCKET = "vomebook/reader-assets-v2"


class ReaderStreamCheckpointTests(unittest.TestCase):
    def test_index_reads_fail_closed_except_confirmed_missing(self):
        fs = Mock()
        with patch.object(index, "HfFileSystem", return_value=fs):
            fs.open.side_effect = FileNotFoundError("missing")
            self.assertEqual(index.read_index(BUCKET, "index.json", None, "fixture")["files"], [])
            for error in (PermissionError("denied"), OSError("network")):
                fs.open.side_effect = error
                with self.assertRaises(type(error)):
                    index.read_index(BUCKET, "index.json", None, "fixture")
            fs.open.side_effect = None
            for raw in (b"[]", b"not json", b'{"files":{}}', b'{"files":[],"failures":{}}',
                        b'{"files":[{"path":"missing key"}]}'):
                fs.open.return_value = io.BytesIO(raw)
                with self.assertRaises(ValueError):
                    index.read_index(BUCKET, "index.json", None, "fixture")

    def test_failed_new_revision_keeps_good_old_mapping_and_failure(self):
        key = "repo\0book.epub"
        good = {"key": key, "source_revision": "old"}
        failure = {"key": key, "source_revision": "new", "error": "bad"}
        result = index.merge_indexes({"files": [good]}, [], [failure], "fixture")
        self.assertEqual(result["files"], [good])
        self.assertEqual(result["failures"], [failure])
        self.assertEqual(index.completed_revisions(result)[key], "new")
        self.assertEqual(index.completed_revisions(result, True)[key], "old")
        recovered = {"key": key, "source_revision": "new"}
        self.assertEqual(index.merge_indexes(result, [recovered], [], "fixture")["failures"], [])
        recovered = {**recovered, "source_revision": "newer", "checkpointed_at": "2026-10-22T15:00:00+00:00"}
        self.assertEqual(index.merge_indexes({"files": [recovered]}, [], [failure], "fixture")["failures"], [])

    def test_later_failure_at_same_revision_is_not_hidden_by_previous_success(self):
        key = 'repo\0image.png'
        success = {'key': key, 'source_revision': 'same', 'checkpointed_at': '2026-11-07T10:00:00+00:00'}
        failure = {'key': key, 'source_revision': 'same', 'checkpointed_at': '2026-11-07T11:00:00+00:00'}
        result = index.merge_indexes({'files': [success]}, [], [failure], 'image-stream-index')
        self.assertEqual(result['files'], [success])
        self.assertEqual(result['failures'], [failure])
        repaired = {**success, 'checkpointed_at': '2026-11-07T12:00:00+00:00'}
        self.assertEqual(index.merge_indexes(result, [repaired], [], 'image-stream-index')['failures'], [])
        self.assertEqual(index.merge_indexes({'files': [repaired]}, [], [failure], 'image-stream-index')['failures'], [])

    def test_new_chm_profile_failure_is_not_hidden_by_old_same_revision_success(self):
        good = {"key": "repo\0book.chm", "source_revision": "same", "profile": "old"}
        failure = {**good, "profile": "new", "error": "bad"}
        result = index.merge_indexes({"files": [good]}, [], [failure], "fixture")
        self.assertEqual(result["failures"], [failure])

    def test_canonical_merge_preserves_office_and_ignores_other_shards_stale_copies(self):
        office = {"key": "repo\0book.docx", "source_revision": "new-office", "source_extension": "docx"}
        chapter = {"key": "repo\0book.epub", "source_revision": "old", "source_extension": "epub"}
        shard = index.shard_for(chapter["key"], 8)
        canonical = {"files": [office, chapter]}
        new = {**chapter, "source_revision": "new", "checkpointed_at": "2026-10-22T12:00:00+00:00"}
        stale = {"files": [{**office, "source_revision": "old-office"}, chapter]}
        result = index.merge_shards(canonical, [(shard, {"files": [new]}), ((shard + 1) % 8, stale)],
                                    "ebook-chapter-stream-index", {"epub"})
        self.assertEqual({e["key"]: e for e in result["files"]}, {office["key"]: office, chapter["key"]: new})
        later_canonical = {"files": [{**new, "checkpointed_at": "2026-10-22T13:00:00+00:00"}]}
        self.assertEqual(index.merge_shards(later_canonical, [(shard, {"files": [new]})],
                                           "fixture", {"epub"})["files"], later_canonical["files"])

    def test_ebook_finalizer_does_not_revert_exact_same_source_epub_upgrade(self):
        old = {'key': 'repo\0book.epub', 'source_extension': 'epub', 'source_sha256': 'a' * 64,
               'source_revision': 'old', 'profile': 'epub-chapters-v9-cover-toc', 'manifest': 'old-route'}
        upgraded = {**old, 'profile': index.EPUB_PROFILE, 'manifest': 'new-route'}
        kind = 'ebook-chapter-stream-index'
        shard = index.shard_for(old['key'], 8)
        for profile in (None, 'epub-chapters-v8-bucket', old['profile']):
            for extra in ({}, {'checkpointed_at': '2026-11-23T10:00:00Z', 'source_revision': 'new'}):
                with self.subTest(profile=profile, extra=extra):
                    stale = {**old, 'profile': profile, **extra}
                    result = index.merge_shards({'files': [upgraded]}, [(shard, {'files': [stale]})], kind, {'epub'})
                    self.assertEqual(result['files'], [upgraded])
        for incoming in ({**old, 'source_sha256': 'b' * 64}, {**old, 'profile': 'epub-v11'},
                         {**upgraded, 'manifest': 'superseding-route'}):
            with self.subTest(incoming=incoming):
                self.assertEqual(index.merge_shards({'files': [upgraded]}, [(shard, {'files': [incoming]})],
                                                    kind, {'epub'})['files'], [incoming])

    def test_source_authority_is_only_read_when_merge_guard_is_enabled(self):
        from scripts import reader_format_backlog as backlog
        with patch.dict(os.environ, {}, clear=True):
            self.assertIsNone(index.source_revisions_authority())
        with patch.dict(os.environ, {'READER_MERGE_SOURCE_GUARD': 'true'}, clear=True), \
                patch.object(backlog, 'current_source_revisions',
                             return_value={'repo': 'revision'}) as current:
            self.assertEqual(index.source_revisions_authority(), {'repo': 'revision'})
        current.assert_called_once_with()
        self.assertTrue(index.stale_source_update(
            {'source_revision': 'new', 'source_sha256': 'b' * 64},
            {'source_revision': 'old', 'source_sha256': 'a' * 64},
            {'repo': 'new'}))
        self.assertFalse(index.stale_source_update(
            {'source_revision': 'new', 'source_sha256': 'b' * 64},
            {'source_revision': 'new', 'source_sha256': 'b' * 64},
            {'repo': 'new'}))

    def test_stale_generation_results_never_replace_current_source_content(self):
        key = 'repo\0book.epub'
        old = {'key': key, 'source_revision': 'old', 'source_sha256': 'a' * 64,
               'checkpointed_at': '2026-11-01T00:00:00+00:00'}
        new = {'key': key, 'source_revision': 'new', 'source_sha256': 'b' * 64,
               'checkpointed_at': '2026-11-02T00:00:00+00:00'}
        stale_newer_timestamp = {**old, 'checkpointed_at': '2026-11-03T00:00:00+00:00'}
        authority = {'repo': 'new'}
        result = index.merge_indexes({'files': [new]}, [stale_newer_timestamp], [], 'ebook-chapter-stream-index',
                                     source_revisions=authority)
        self.assertEqual(result['files'], [new])
        result = index.merge_indexes({'files': [old]}, [new], [], 'ebook-chapter-stream-index',
                                     source_revisions=authority)
        self.assertEqual(result['files'], [new])
        # Stale results may fill an absent key, but not overwrite newer content.
        result = index.merge_indexes({'files': []}, [stale_newer_timestamp], [], 'ebook-chapter-stream-index',
                                     source_revisions=authority)
        self.assertEqual(result['files'], [stale_newer_timestamp])
        shard = index.shard_for(key, 8)
        result = index.merge_shards({'files': [new]}, [(shard, {'files': [stale_newer_timestamp]})],
                                    'ebook-chapter-stream-index', {'epub'}, source_revisions=authority)
        self.assertEqual(result['files'], [new])

    def test_image_merge_rejects_stale_generation_over_newer_content(self):
        from scripts import finalize_image_index
        key = 'repo\0page.jpg'
        old = {'key': key, 'source_revision': 'old', 'source_sha256': 'a' * 64,
               'checkpointed_at': '2026-11-01T00:00:00+00:00'}
        new = {'key': key, 'source_revision': 'new', 'source_sha256': 'b' * 64,
               'checkpointed_at': '2026-11-02T00:00:00+00:00'}
        stale = {**old, 'checkpointed_at': '2026-11-03T00:00:00+00:00'}
        shard = index.shard_for(key, 8)
        result = finalize_image_index.merge(
            {'version': 1, 'kind': 'image-stream-index', 'files': [new]},
            [(shard, {'version': 1, 'kind': 'image-stream-index', 'files': [stale]})],
            source_revisions={'repo': 'new'})
        self.assertEqual(result['files'], [new])

    def test_content_is_protected_and_uploaded_before_checkpoint(self):
        events = []
        entry = {"key": "repo\0book.html", "source_revision": "rev", "object": "documents/web/html/hash/document.html"}
        def upload(bucket, files, token, **options):
            self.assertEqual(options, {"reset_xet_on_retry": True})
            events.append([(remote, Path(local).read_bytes()) for local, remote in files])
        with tempfile.TemporaryDirectory() as temporary, patch.object(index, "batch_bucket_files_with_retry", side_effect=upload), \
                patch.object(index, "remote_identity", side_effect=[None, (hashlib.sha256(b'body').hexdigest(), 4)]), \
                patch.object(index, "read_index", side_effect=lambda *args: json.loads(events[-1][0][1])), \
                patch.object(index, "HfFileSystem"):
            work = Path(temporary)
            content = work / "document.html"
            content.write_bytes(b"body")
            result = index.publish_checkpoint(BUCKET, "documents/web/html/index.json", {"files": []},
                                               [entry], [], {entry["object"]: str(content)}, work,
                                               "token", apply=True, kind="fixture")
        self.assertEqual(len(events), 3)
        self.assertTrue(events[0][0][0].startswith("reader-index/processing/stream-upload-"))
        self.assertEqual(events[1], [(entry["object"], b"body")])
        self.assertEqual(events[2][0][0], "documents/web/html/index.json")
        self.assertTrue(result["files"][0]["processing_roots"])

    def test_chm_full_epub_upload_is_blocked_before_any_remote_write(self):
        epub='native/ebook/chm/'+'a'*64+'/document.epub'
        entry={'key':'repo\0book.chm','source_revision':'rev',
               'root':'chapters/ebook/chm/'+'a'*64+'/'+'b'*16}
        with tempfile.TemporaryDirectory() as temporary, \
             patch.object(index,'batch_bucket_files_with_retry') as upload:
            for apply in (False,True):
                with self.subTest(apply=apply), \
                     self.assertRaisesRegex(ValueError,'full CHM EPUB is prohibited'):
                    index.publish_checkpoint(BUCKET,'chapters/ebook/chm/index-00.json',{'files':[]},
                        [dict(entry)],[],{epub:'not-read'},Path(temporary),None,apply=apply,
                        kind='ebook-chapter-stream-index')
            upload.assert_not_called()

    def test_failure_only_batch_persists_before_strict_exit_and_limit_counts_attempts(self):
        events = []
        source = {"repo": "repo", "revision": "rev", "extension": "html"}
        def upload(_bucket, files, _token, **options):
            self.assertEqual(options, {"reset_xet_on_retry": True})
            events.extend(json.loads(Path(local).read_text()) for local, remote in files if remote.endswith("index.json"))
        with tempfile.TemporaryDirectory() as temporary, \
                patch.object(index, "read_index", side_effect=lambda *args: events[-1] if events else {"files": []}), \
                patch.object(index, "batch_bucket_files_with_retry", side_effect=upload):
            build = Mock(side_effect=RuntimeError("HTTP 429"))
            code = index.run_documents([{**source, "path": f"{i}.html"} for i in range(3)], bucket=BUCKET,
                token=None, limit=2, retry_failures=False, strict=True, apply=True, prefix="documents/web",
                kind="fixture", build=build, work=Path(temporary), checkpoint_every=1)
        self.assertEqual(code, 1)
        self.assertEqual(build.call_count, 2)
        self.assertEqual(len(events), 2)
        self.assertEqual(len(events[-1]["failures"]), 2)
        self.assertIn("HTTP 429", events[-1]["failures"][0]["error"])
        self.assertTrue(events[-1]["failures"][0]["checkpointed_at"])

    def test_corrupt_content_readback_never_advances_index(self):
        with tempfile.TemporaryDirectory() as temporary:
            work = Path(temporary)
            content = work / "document.html"
            content.write_bytes(b"body")
            entry = {"key": "repo\0book.html", "source_revision": "rev", "object": "documents/web/html/hash/document.html"}
            with patch.object(index, "batch_bucket_files_with_retry") as upload, \
                    patch.object(index, "remote_identity", side_effect=[None, ("wrong", 1)]), \
                    patch.object(index, "HfFileSystem"):
                with self.assertRaisesRegex(ValueError, "readback failed"):
                    index.publish_checkpoint(BUCKET, "documents/web/html/index.json", {"files": []},
                        [entry], [], {entry["object"]: str(content)}, work, None, apply=True, kind="fixture")
            self.assertEqual(upload.call_count, 2)
            self.assertFalse(any(remote.endswith("index.json") for call in upload.call_args_list
                                 for _local, remote in call.args[1]))

    def test_failed_processing_root_upload_preserves_previous_checkpoint_and_blocks_content(self):
        previous = {"files": [{"key": "repo\0old.epub", "source_revision": "saved"}], "failures": []}
        entry = {"key": "repo\0new.epub", "source_revision": "new",
                 "root": "chapters/ebook/epub/hash/version",
                 "manifest": "chapters/ebook/epub/hash/version/chapter-manifest.json"}
        error = RuntimeError("Previous task error: HTTP status client error (429 Too Many Requests), domain: xet-write-token")
        with tempfile.TemporaryDirectory() as temporary:
            work = Path(temporary)
            manifest = work / "chapter-manifest.json"
            manifest.write_bytes(b"{}")
            with patch.object(index, "batch_bucket_files_with_retry", side_effect=error) as upload, \
                    patch.object(index, "remote_identity") as identity:
                with self.assertRaises(RuntimeError) as raised:
                    index.publish_checkpoint(BUCKET, "chapters/ebook/epub/index-02.json", previous,
                        [entry], [], {entry["manifest"]: str(manifest)}, work, None,
                        apply=True, kind="ebook-chapter-stream-index")
            self.assertIs(raised.exception, error)
            upload.assert_called_once()
            self.assertEqual(upload.call_args.kwargs, {"reset_xet_on_retry": True})
            self.assertTrue(all(path.startswith("reader-index/processing/") for _, path in upload.call_args.args[1]))
            identity.assert_not_called()
        self.assertEqual(previous, {"files": [{"key": "repo\0old.epub", "source_revision": "saved"}], "failures": []})

    def test_s3_readback_streams_sha_and_missing_is_not_an_access_error(self):
        from botocore.exceptions import ClientError
        client = Mock()
        client.get_object.return_value = {"Body": io.BytesIO(b"complete bytes")}
        with patch.dict("os.environ", {"HF_S3_ACCESS_KEY_ID": "fixture", "HF_S3_SECRET_ACCESS_KEY": "fixture"}), \
                patch.object(index, "s3_client", return_value=client):
            self.assertEqual(index.remote_identity(Mock(), BUCKET, "documents/x"),
                             (hashlib.sha256(b"complete bytes").hexdigest(), 14))
            for code, expected in (("NoSuchKey", None), ("AccessDenied", PermissionError)):
                client.get_object.side_effect = ClientError({"Error": {"Code": code}}, "GetObject")
                if expected is None:
                    self.assertIsNone(index.remote_identity(Mock(), BUCKET, "documents/x"))
                else:
                    with self.assertRaises(ClientError):
                        index.remote_identity(Mock(), BUCKET, "documents/x")

    def test_exhausted_s3_throttling_verifies_same_hub_bytes_during_bounded_cooldown(self):
        from botocore.exceptions import ClientError
        throttled = ClientError({"Error": {"Code": "SlowDown"},
                                 "ResponseMetadata": {"HTTPStatusCode": 503}}, "GetObject")
        fs = Mock()
        fs.open.side_effect = lambda *args: io.BytesIO(b"complete bytes")
        expected = (hashlib.sha256(b"complete bytes").hexdigest(), 14)
        with patch.dict("os.environ", {"HF_S3_ACCESS_KEY_ID": "fixture", "HF_S3_SECRET_ACCESS_KEY": "fixture"}), \
                patch.object(index, "_s3_readback_retry_at", 0), \
                patch.object(index.time, "monotonic", side_effect=[10, 10, 20, 311, 700, 700]), \
                patch.object(index, "retry_s3", side_effect=throttled) as s3:
            self.assertEqual(index.remote_identity(fs, BUCKET, "documents/x"), expected)
            self.assertEqual(index.remote_identity(fs, BUCKET, "documents/x"), expected)
            self.assertEqual(s3.call_count, 2)
            self.assertEqual([call.kwargs.get("attempts") for call in s3.call_args_list], [None, 1])
            self.assertEqual(index.remote_identity(fs, BUCKET, "documents/x"), expected)
            self.assertEqual(s3.call_count, 3)
            self.assertEqual(s3.call_args_list[-1].kwargs.get("attempts"), None)
        self.assertEqual(fs.open.call_count, 3)
        for call in fs.open.call_args_list:
            self.assertEqual(call.args, (f"hf://buckets/{BUCKET}/documents/x", "rb"))
        self.assertEqual(fs.invalidate_cache.call_count, 3)

    def test_s3_access_and_integrity_errors_never_fall_back_to_hub(self):
        from botocore.exceptions import ChecksumError, ClientError, NoCredentialsError, SSLError
        for code in ("AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch"):
            fs = Mock()
            denied = ClientError({"Error": {"Code": code},
                                  "ResponseMetadata": {"HTTPStatusCode": 403}}, "GetObject")
            with self.subTest(code=code), \
                    patch.dict("os.environ", {"HF_S3_ACCESS_KEY_ID": "fixture", "HF_S3_SECRET_ACCESS_KEY": "fixture"}), \
                    patch.object(index, "_s3_readback_retry_at", 0), \
                    patch.object(index, "retry_s3", side_effect=denied):
                with self.assertRaises(ClientError):
                    index.remote_identity(fs, BUCKET, "documents/x")
            fs.open.assert_not_called()
        for error in (ValueError("invalid stream identity"), NoCredentialsError(),
                      ChecksumError(checksum_type="sha256", expected_checksum="expected", actual_checksum="wrong"),
                      SSLError(endpoint_url="https://s3.hf.co", error="certificate mismatch")):
            fs = Mock()
            with self.subTest(error=type(error).__name__), \
                    patch.dict("os.environ", {"HF_S3_ACCESS_KEY_ID": "fixture", "HF_S3_SECRET_ACCESS_KEY": "fixture"}), \
                    patch.object(index, "_s3_readback_retry_at", 0), \
                    patch.object(index, "retry_s3", side_effect=error):
                with self.assertRaises(type(error)):
                    index.remote_identity(fs, BUCKET, "documents/x")
            fs.open.assert_not_called()

    def test_hub_fallback_access_failure_is_not_a_missing_object(self):
        from botocore.exceptions import ClientError
        throttled = ClientError({"Error": {"Code": "SlowDown"}}, "GetObject")
        fs = Mock()
        fs.open.side_effect = PermissionError("Hub denied")
        with patch.dict("os.environ", {"HF_S3_ACCESS_KEY_ID": "fixture", "HF_S3_SECRET_ACCESS_KEY": "fixture"}), \
                patch.object(index, "_s3_readback_retry_at", 0), \
                patch.object(index, "retry_s3", side_effect=throttled):
            with self.assertRaisesRegex(PermissionError, "Hub denied"):
                index.remote_identity(fs, BUCKET, "documents/x")
        fs.open.assert_called_once()

    def test_hub_readback_retries_partial_stream_from_fresh_hash(self):
        import httpx
        class Interrupted(io.BytesIO):
            def read(self, size=-1):
                if self.tell():
                    raise httpx.RemoteProtocolError("stream interrupted")
                return super().read(7)
        fs = Mock()
        fs.open.side_effect = [Interrupted(b"partial bytes"), io.BytesIO(b"complete bytes")]
        with patch.dict("os.environ", {"HF_S3_ACCESS_KEY_ID": "", "HF_S3_SECRET_ACCESS_KEY": ""}), \
                patch("scripts.reader_bucket_store.time.sleep"):
            self.assertEqual(index.remote_identity(fs, BUCKET, "documents/x"),
                             (hashlib.sha256(b"complete bytes").hexdigest(), 14))
        self.assertEqual(fs.open.call_count, 2)

    def test_corrupt_hub_fallback_after_s3_throttling_never_advances_checkpoint(self):
        from botocore.exceptions import ClientError
        throttled = ClientError({"Error": {"Code": "SlowDown"}}, "GetObject")
        fs = Mock()
        fs.open.side_effect = [FileNotFoundError("new object"), io.BytesIO(b"wrong bytes")]
        with tempfile.TemporaryDirectory() as temporary:
            work = Path(temporary)
            content = work / "document.html"
            content.write_bytes(b"body")
            entry = {"key": "repo\0book.html", "source_revision": "rev", "object": "documents/web/hash/document.html"}
            with patch.dict("os.environ", {"HF_S3_ACCESS_KEY_ID": "fixture", "HF_S3_SECRET_ACCESS_KEY": "fixture"}), \
                    patch.object(index, "_s3_readback_retry_at", 0), \
                    patch.object(index, "retry_s3", side_effect=throttled), \
                    patch.object(index, "HfFileSystem", return_value=fs), \
                    patch.object(index, "batch_bucket_files_with_retry") as upload:
                with self.assertRaisesRegex(ValueError, "readback failed"):
                    index.publish_checkpoint(BUCKET, "documents/web/index.json", {"files": []},
                        [entry], [], {entry["object"]: str(content)}, work, None, apply=True, kind="fixture")
            self.assertEqual(upload.call_count, 2)
            self.assertFalse(any(remote.endswith("index.json") for call in upload.call_args_list
                                 for _local, remote in call.args[1]))

    def test_source_sha_reuses_only_verified_lfs_identity_at_pinned_revision(self):
        rows = [{"key": "repo\0same.mp3", "revision": "new"}, {"key": "repo\0changed.mp3", "revision": "new"}]
        previous = {"files": [{"key": row["key"], "source_revision": "old", "source_sha256": "a" * 64} for row in rows]}
        api = Mock()
        api.get_paths_info.return_value = [SimpleNamespace(path="same.mp3", lfs=SimpleNamespace(sha256="a" * 64)),
                                           SimpleNamespace(path="changed.mp3", lfs={"sha256": "b" * 64})]
        with patch.object(index, "HfApi", return_value=api):
            self.assertEqual(index.unchanged_sources(rows, previous, "token"), {"repo\0same.mp3"})
        api.get_paths_info.assert_called_once_with("repo", ["same.mp3", "changed.mp3"], revision="new", repo_type="dataset")

    def test_mislabeled_transcoded_checkpoint_is_requeued_even_with_same_source_sha(self):
        bad = {"key": "repo\0book.wav", "source_revision": "same", "source_sha256": "a" * 64,
               "profile": "ffmpeg-audio-mp3-v1", "object": "media/audio/wav/hash/audio.wav"}
        self.assertNotIn(bad["key"], index.completed_revisions({"files": [bad]}))
        with patch.object(index, "HfApi") as api:
            self.assertEqual(index.unchanged_sources([{"key": bad["key"], "revision": "new"}], {"files": [bad]}, None), set())
        api.return_value.get_paths_info.assert_not_called()

    def test_real_finalizer_entrypoints_preserve_canonical_and_read_back(self):
        for module, option, family, extension in ((finalize_ebook, "--extension", "chapters/ebook", "epub"),
                                                  (finalize_media, "--kind", "media", "audio")):
            with self.subTest(module=module.__name__):
                source_ext = "epub" if extension == "epub" else "mp3"
                key = "repo\0book." + source_ext
                shard = index.shard_for(key, 8)
                root = f"{family}/{extension}"
                canonical_path, shard_path = root + "/index.json", root + f"/index-{shard:02d}.json"
                kept = {"key": "repo\0keep.docx", "source_revision": "office"}
                values = {canonical_path: {"files": [kept]}, shard_path: {"files": [{"key": key, "source_revision": "rev"}]}}
                client = Mock()
                client.get_paginator.return_value.paginate.return_value = [{"Contents": [{"Key": shard_path}]}]
                def get(**kwargs): return {"Body": io.BytesIO(json.dumps(values[kwargs["Key"]]).encode())}
                def put(**kwargs): values[kwargs["Key"]] = json.loads(kwargs["Body"])
                client.get_object.side_effect = get
                client.put_object.side_effect = put
                with patch.dict("os.environ", {"HF_S3_ACCESS_KEY_ID": "fixture", "HF_S3_SECRET_ACCESS_KEY": "fixture"}), \
                        patch("sys.argv", ["finalize", option, extension]), \
                        patch.object(module.boto3, "client", return_value=client):
                    self.assertEqual(module.main(), 0)
                self.assertEqual({e["key"] for e in values[canonical_path]["files"]}, {key, kept["key"]})
                self.assertEqual(client.get_object.call_count, 3)


class FormatProducerRegressionTests(unittest.TestCase):
    def test_shared_source_download_honors_rate_limit_countdown(self):
        import urllib.error
        from scripts import convert_reader_assets as converter
        error = urllib.error.HTTPError("https://example.test/source", 429, "limited", {"Retry-After": "27"}, io.BytesIO(b"limited"))
        response = Mock(status=200, headers={})
        response.__enter__ = lambda value: value
        response.__exit__ = lambda *args: None
        response.read.side_effect = [b"complete", b""]
        with tempfile.TemporaryDirectory() as temporary, \
                patch.object(converter.urllib.request, "urlopen", side_effect=[error, response]), \
                patch.object(converter.time, "sleep") as sleep:
            digest, size = converter.download_source("https://example.test/source", Path(temporary) / "source")
        sleep.assert_called_once_with(27)
        self.assertEqual(size, 8)
        self.assertEqual(digest, hashlib.sha256(b"complete").hexdigest())

    def test_media_publishes_actual_transcoded_filename_kind_and_digest(self):
        cases = [("m4a", "audio", "audio.webm"), ("aac", "audio", "audio.webm"),
                 ("mov", "video", "video.mp4"), ("asx", "audio", "audio.webm")]
        for extension, mode, filename in cases:
            with self.subTest(extension=extension), tempfile.TemporaryDirectory() as temporary:
                work = Path(temporary)
                def convert(item, bundle):
                    target = bundle / "objects/hash" / filename
                    target.parent.mkdir(parents=True)
                    target.write_bytes(b"converted")
                    return {"path": target.relative_to(bundle).as_posix(), "reader_mode": mode,
                            "source_sha256": "a" * 64, "sha256": "b" * 64, "profile": "transcoded"}
                with patch.object(media, "convert_item", side_effect=convert):
                    entry, uploads = media.build_one({"repo": "repo", "path": "book." + extension,
                        "extension": extension, "revision": "rev", "source_bytes": 100}, work, BUCKET)
                self.assertEqual(entry["mode"], mode)
                self.assertEqual(entry["object"], f"media/{mode}/{extension}/{'b' * 64}/{filename}")
                self.assertEqual(Path(uploads[entry["object"]]).read_bytes(), b"converted")

    def test_csv_and_ods_do_not_use_office_encryption_parser(self):
        for extension in ("csv", "ods"):
            with self.subTest(extension=extension), tempfile.TemporaryDirectory() as temporary:
                work = Path(temporary)
                def download(_url, target, _token): target.write_bytes(b"source")
                def convert(_source, target, _work, _item): target.write_text("<p>complete</p>")
                with patch.object(spreadsheet, "download", side_effect=download), \
                        patch("scripts.convert_reader_assets.convert_spreadsheet_to_html", side_effect=convert), \
                        patch("msoffcrypto.OfficeFile", side_effect=AssertionError("not an Office container")):
                    entry, uploads = spreadsheet.build({"repo": "repo", "path": "book." + extension,
                        "extension": extension, "revision": "rev"}, work / "book", None, BUCKET)
                self.assertIn(entry["object"], uploads)

    def test_legacy_xls_honors_configured_conversion_password(self):
        from scripts import convert_reader_assets as converter
        encrypted = Mock()
        encrypted.is_encrypted.return_value = True
        encrypted.decrypt.side_effect = lambda handle: handle.write(b"plaintext")
        with tempfile.TemporaryDirectory() as temporary:
            work = Path(temporary)
            source = work / "source.xls"
            source.write_bytes(converter.OLE_SIGNATURE + b"encrypted")
            with patch.dict("os.environ", {"READER_CONVERSION_PASSWORD": "fixture"}), \
                    patch("msoffcrypto.OfficeFile", return_value=encrypted), \
                    patch.object(converter, "convert_spreadsheet_to_html") as convert:
                converter.convert_file({"repo": "repo", "path": "book.xls", "extension": "xls",
                    "profile": converter.SPREADSHEET_HTML_PROFILE}, source, work / "out.html", work)
            encrypted.load_key.assert_called_once_with(password="fixture")
            self.assertEqual(convert.call_args.args[0].read_bytes(), b"plaintext")

    def test_web_asset_identity_changes_with_inlined_resources(self):
        paths = []
        with tempfile.TemporaryDirectory() as temporary:
            for number, output in enumerate(("<p>same text</p>", "<p>same text, updated resource</p>")):
                work = Path(temporary) / str(number)
                def download(_url, target, _token): target.write_bytes(b"same-source")
                def inline(_source, _url, root):
                    result = root / "document.html"
                    result.write_text(output)
                    return result
                with patch.object(web, "download", side_effect=download), \
                        patch.object(web, "inline_html_resources", side_effect=inline):
                    entry, _ = web.build_one({"repo": "repo", "path": "book.html", "extension": "html", "revision": "rev"}, work, None, BUCKET)
                    paths.append(entry["object"])
        self.assertNotEqual(*paths)

    def test_ebook_strict_failure_checkpoints_before_returning_nonzero(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            revisions = root / "revisions.json"
            revisions.write_text('{}')
            args = SimpleNamespace(limit=0, max_source_bytes=0, workers=1, shard_count=1, shard_index=0,
                extension="epub", bucket=BUCKET, retry_failures=False, failed_only=False, strict=True,
                apply=True, plan_only=False, revisions=revisions, search_data=root / "search.json",
                chm_profile_proof=None)
            with patch.object(ebook, "parse_args", return_value=args), \
                    patch.object(ebook, "existing_index", return_value={"files": []}), \
                    patch.object(ebook, "select_records", return_value=[{"repo": "repo", "path": "bad.epub", "revision": "rev"}]), \
                    patch.object(ebook, "unchanged_sources", return_value=set()), \
                    patch.object(ebook, "build_one", side_effect=RuntimeError("broken EPUB")), \
                    patch.object(ebook, "publish_checkpoint", return_value={"files": []}) as publish:
                self.assertEqual(ebook.main(), 1)
            failure = publish.call_args.args[4][0]
            self.assertEqual(failure["source_extension"], "epub")
            self.assertIn("broken EPUB", failure["error"])

    def test_restored_workflows_are_strict_retryable_and_reconcile_empty_matrices(self):
        root = Path(__file__).resolve().parents[1] / ".github/workflows"
        for name, job in (("ebook", "ebook-stream"), ("web", "web-stream"),
                          ("spreadsheet", "spreadsheet-stream"), ("media", "media")):
            with self.subTest(format=name):
                workflow = yaml.safe_load((root / f"reader-{name}-stream.yml").read_text())
                commands = "\n".join(s.get("run", "") for s in workflow["jobs"][job]["steps"])
                self.assertIn("--apply --strict", commands)
                self.assertIn("--retry-failures", commands)
                if name in {'ebook', 'web', 'spreadsheet', 'media'}:
                    self.assertNotIn('schedule', workflow.get('on', workflow.get(True)))
                else:
                    self.assertIn('== "schedule" ||', commands)
                self.assertIn(f"needs.{job}.result == 'success'", workflow["jobs"]["finalize"]["if"])
                # An ordinary empty plan must not rebuild the sidecar or dispatch unify.
                # Ebook recovery explicitly skips both jobs via finalize_only instead.
                from tests.test_reader_format_workflow_automation import inputs_for, job_runs
                needs = {key: {'result': 'success'} for key in workflow['jobs']['finalize']['needs']}
                needs[job]['result'] = 'skipped'
                self.assertFalse(job_runs(workflow['jobs']['finalize'], inputs_for(workflow, apply=True), needs))
                self.assertNotIn("!= 'cancelled'", workflow["jobs"]["finalize"]["if"])
                self.assertEqual(workflow["jobs"]["finalize"]["concurrency"]["group"], "reader-sidecar")

    def test_web_and_spreadsheet_workflows_are_manual_bounded_and_serialized(self):
        import subprocess
        root = Path(__file__).resolve().parents[1] / '.github/workflows'
        for family, extensions in (('web', web.SUPPORTED_EXTENSIONS), ('spreadsheet', spreadsheet.EXTENSIONS)):
            workflow = yaml.safe_load((root / f'reader-{family}-stream.yml').read_text())
            triggers = workflow.get('on', workflow.get(True))
            self.assertEqual(set(triggers), {'workflow_dispatch'})
            inputs = triggers['workflow_dispatch']['inputs']
            self.assertEqual(set(inputs['extension']['options']), {'all'} | extensions)
            self.assertEqual(inputs['limit']['default'], '1')
            self.assertFalse(inputs['apply']['default'])
            for name in (f'{family}-stream', 'finalize'):
                self.assertEqual(workflow['jobs'][name]['concurrency']['group'], 'reader-sidecar')
            command = next(step['run'] for step in workflow['jobs']['plan']['steps'] if step.get('id') == 'matrix')
            guard = command.split('args=(', 1)[0]
            for limit, apply, valid in [('0', 'false', True), ('1', 'true', True), ('10', 'true', True),
                                        ('0', 'true', False), ('11', 'true', False), ('-1', 'false', False),
                                        ('1;echo injected', 'true', False)]:
                with self.subTest(family=family, limit=limit, apply=apply):
                    result = subprocess.run(['bash', '-e', '-c', guard],
                        env={'LIMIT': limit, 'APPLY': apply}, capture_output=True, text=True)
                    self.assertEqual(result.returncode == 0, valid, result.stderr)
            stream = '\n'.join(step.get('run', '') for step in workflow['jobs'][f'{family}-stream']['steps'])
            self.assertIn('^([1-9]|10)$', stream)
            self.assertNotIn('${{ inputs.limit', stream)

    def test_office_manual_stream_is_bounded_and_serializes_shared_epub_index(self):
        import subprocess
        root = Path(__file__).resolve().parents[1] / '.github/workflows'
        workflow = yaml.safe_load((root / 'reader-office-chapters.yml').read_text())
        triggers = workflow.get('on', workflow.get(True))
        self.assertEqual(set(triggers), {'workflow_dispatch'})
        inputs = triggers['workflow_dispatch']['inputs']
        self.assertEqual(set(inputs['extension']['options']), {'all', 'doc', 'docx', 'odt', 'rtf'})
        self.assertEqual(inputs['limit']['default'], '1')
        self.assertFalse(inputs['apply']['default'])
        for name in ('build', 'finalize'):
            self.assertEqual(workflow['jobs'][name]['concurrency']['group'], 'reader-sidecar')
        command = next(step['run'] for step in workflow['jobs']['plan']['steps'] if step.get('id') == 'matrix')
        guard = command.split('retry_args=()', 1)[0]
        for limit, apply, valid in [('0', 'false', True), ('1', 'true', True), ('5', 'true', True),
                                    ('0', 'true', False), ('6', 'true', False), ('-1', 'false', False),
                                    ('1;echo injected', 'true', False)]:
            with self.subTest(limit=limit, apply=apply):
                result = subprocess.run(['bash', '-e', '-c', guard],
                    env={'LIMIT': limit, 'APPLY': apply, 'EXTENSION': 'docx'}, capture_output=True, text=True)
                self.assertEqual(result.returncode == 0, valid, result.stderr)
        commands = '\n'.join(s.get('run', '') for s in workflow['jobs']['build']['steps'])
        self.assertIn('^[1-5]$', commands)
        self.assertIn('--apply --strict', commands)
        self.assertNotIn('${{ inputs.limit', commands)

    def test_ebook_manual_stream_is_bounded_and_uses_shared_writer_lock(self):
        import subprocess
        root = Path(__file__).resolve().parents[1] / '.github/workflows'
        workflow = yaml.safe_load((root / 'reader-ebook-stream.yml').read_text())
        triggers = workflow.get('on', workflow.get(True))
        self.assertEqual(set(triggers), {'workflow_dispatch'})
        inputs = triggers['workflow_dispatch']['inputs']
        self.assertEqual(set(inputs['extension']['options']), {'all', 'epub', 'mobi', 'azw3', 'fb2'})
        self.assertEqual(inputs['limit']['default'], '1')
        self.assertFalse(inputs['apply']['default'])
        self.assertEqual(workflow['jobs']['ebook-stream']['concurrency']['group'],
                         'reader-sidecar-shard-${{ matrix.shard }}')
        self.assertEqual(workflow['jobs']['finalize']['concurrency']['group'], 'reader-sidecar')
        command = next(step['run'] for step in workflow['jobs']['plan']['steps'] if step.get('id') == 'matrix')
        guard = command.split('args=(', 1)[0]
        for limit, apply, valid in [('0', 'false', True), ('1', 'true', True), ('3', 'true', True),
                                    ('0', 'true', False), ('4', 'true', False), ('-1', 'false', False),
                                    ('1;echo injected', 'true', False)]:
            with self.subTest(limit=limit, apply=apply):
                result = subprocess.run(['bash', '-e', '-c', guard],
                    env={'LIMIT': limit, 'APPLY': apply, 'MAX_SOURCE_BYTES': '0', 'WORKERS': '1'},
                    capture_output=True, text=True)
                self.assertEqual(result.returncode == 0, valid, result.stderr)
        commands = '\n'.join(s.get('run', '') for s in workflow['jobs']['ebook-stream']['steps'])
        self.assertIn('^[1-3]$', commands)
        self.assertNotIn('${{ inputs.limit', commands)
        self.assertIn('--apply --strict', commands)

    def test_media_retry_does_not_reuse_an_older_same_sha_success(self):
        key = 'VoiceOfML/Test\0bad.mp3'
        source = {'repo': 'VoiceOfML/Test', 'path': 'bad.mp3', 'extension': 'mp3',
                  'revision': 'new', 'source_bytes': 42}
        previous = {'files': [{'key': key, 'source_revision': 'old', 'source_sha256': 'a' * 64}],
                    'failures': [{'key': key, 'source_revision': 'new', 'error': 'bad'}]}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            revisions = root / 'revisions.json'
            revisions.write_text('{}')
            args = SimpleNamespace(limit=1, shard_count=1, shard_index=0, kind='audio', bucket=BUCKET,
                retry_failures=True, strict=True, apply=True, revisions=revisions, search_data=root/'search.json')
            with patch.object(media, 'parse_args', return_value=args), \
                    patch.object(media, 'existing_index', return_value=previous), \
                    patch.object(media, 'select_records', return_value=[source]), \
                    patch.object(media, 'unchanged_sources', return_value=set()) as reuse, \
                    patch.object(media, 'build_one', side_effect=RuntimeError('still bad')) as build, \
                    patch.object(media, 'publish_checkpoint', return_value=previous) as checkpoint:
                self.assertEqual(media.main(), 1)
            self.assertEqual(reuse.call_args.args[1]['files'], [])
            build.assert_called_once()
            self.assertEqual(len(checkpoint.call_args.args[4]), 1)

    def test_media_manual_stream_is_bounded_and_uses_shared_writer_lock(self):
        import subprocess
        root = Path(__file__).resolve().parents[1] / '.github/workflows'
        self.assertFalse((root / 'reader-media-backfill.yml').exists())
        workflow = yaml.safe_load((root / 'reader-media-stream.yml').read_text())
        triggers = workflow.get('on', workflow.get(True))
        self.assertEqual(set(triggers), {'workflow_dispatch'})
        inputs = triggers['workflow_dispatch']['inputs']
        self.assertEqual(inputs['limit']['default'], '1')
        self.assertFalse(inputs['apply']['default'])
        self.assertEqual(workflow['concurrency']['group'], 'reader-media')
        self.assertEqual(workflow['jobs']['media']['concurrency']['group'],
                         'reader-sidecar-shard-${{ matrix.shard }}')
        self.assertEqual(workflow['jobs']['media']['strategy']['max-parallel'], 8)
        self.assertEqual(workflow['jobs']['finalize']['concurrency']['group'], 'reader-sidecar')
        command = next(step['run'] for step in workflow['jobs']['plan']['steps'] if step.get('id') == 'matrix')
        guard = command.split('args=(', 1)[0]
        for limit, apply, valid in [('0', 'false', True), ('1', 'true', True), ('3', 'true', True),
                                    ('0', 'true', False), ('4', 'true', False), ('-1', 'false', False),
                                    ('1;echo injected', 'true', False)]:
            with self.subTest(limit=limit, apply=apply):
                result = subprocess.run(['bash', '-e', '-c', guard],
                    env={'LIMIT': limit, 'APPLY': apply}, capture_output=True, text=True)
                self.assertEqual(result.returncode == 0, valid, result.stderr)
        commands = '\n'.join(s.get('run', '') for s in workflow['jobs']['media']['steps'])
        self.assertIn('--apply --strict', commands)
        self.assertIn('^[1-3]$', commands)
        self.assertNotIn('${{ inputs.limit', commands)
        self.assertNotIn("!= 'cancelled'", workflow['jobs']['finalize']['if'])


    def test_automatic_low_volume_batches_allow_larger_limits_without_opening_manual_limits(self):
        import subprocess
        root = Path(__file__).resolve().parents[1] / '.github/workflows'
        cases = (
            ('text', 'reader-text-stream.yml', 'plan', 'text-stream', 500, 10, 'markdown'),
            ('office-chapters', 'reader-office-chapters.yml', 'plan', 'build', 50, 5, 'docx'),
            ('web', 'reader-web-stream.yml', 'plan', 'web-stream', 50, 10, 'html'),
            ('spreadsheet', 'reader-spreadsheet-stream.yml', 'plan', 'spreadsheet-stream', 50, 10, 'xlsx'),
            ('static-pdf', 'reader-static-pdf-stream.yml', 'plan', 'stream', 50, 10, 'pptx'),
            ('ebook', 'reader-ebook-stream.yml', 'plan', 'ebook-stream', 20, 3, 'epub'),
        )
        for family, filename, plan_job, build_job, auto_max, manual_max, extension in cases:
            workflow = yaml.safe_load((root / filename).read_text())
            plan_run = next(step['run'] for step in workflow['jobs'][plan_job]['steps']
                            if ('plan_reader_stream_matrix.py' in step.get('run', '')
                                or 'pilot_text_stream.py' in step.get('run', '')))
            build_run = next(step['run'] for step in workflow['jobs'][build_job]['steps']
                             if ('pilot_' in step.get('run', '') and '--apply' in step.get('run', '')))
            if family == 'office-chapters':
                plan_guard = plan_run.split('retry_args=()', 1)[0]
                build_guard = build_run.split('retry_args=()', 1)[0]
            elif family == 'ebook':
                plan_guard = plan_run.split('args=(', 1)[0]
                build_guard = build_run.split('SHARD_COUNT=8', 1)[0]
            else:
                plan_guard = plan_run.split('args=(', 1)[0]
                build_guard = build_run.split('args=(', 1)[0]
            base = {'APPLY': 'true', 'RETRY_FAILURES': 'false', 'EXTENSION': extension,
                    'MAX_SOURCE_BYTES': '0', 'WORKERS': '1', 'SHARD': '0'}
            for job, guard in (('plan', plan_guard), ('build', build_guard)):
                checks = (
                    ('auto-max', {'LIMIT': str(auto_max), 'AUTOMATION_ID': 'f' * 32, 'DEFER_UNIFY': 'true'}, True),
                    ('auto-over', {'LIMIT': str(auto_max + 1), 'AUTOMATION_ID': 'f' * 32, 'DEFER_UNIFY': 'true'}, False),
                    ('auto-no-id', {'LIMIT': str(auto_max), 'DEFER_UNIFY': 'true'}, False),
                    ('auto-no-defer', {'LIMIT': str(auto_max), 'AUTOMATION_ID': 'f' * 32, 'DEFER_UNIFY': 'false'}, False),
                    ('manual-max', {'LIMIT': str(manual_max)}, True),
                    ('manual-over', {'LIMIT': str(manual_max + 1)}, False),
                )
                for name, changes, valid in checks:
                    with self.subTest(family=family, job=job, case=name):
                        result = subprocess.run(['bash', '-e', '-c', guard], env={**base, **changes},
                                                capture_output=True, text=True)
                        self.assertEqual(result.returncode == 0, valid, result.stderr)

if __name__ == "__main__":
    unittest.main()
