"""Offline checks for Space fetch, private capsule intake and image fixture probes."""

import base64
import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit

import yaml

from scripts import ccrd_compact_ci as ci


WORKFLOWS = Path(__file__).resolve().parents[1] / ".github/workflows"


def workflow(name):
    return yaml.load((WORKFLOWS / name).read_text(encoding="utf-8"), Loader=yaml.BaseLoader)


class RollingFetchTests(unittest.TestCase):
    def fetch(self, name, paths, reject=False):
        job = workflow("search-spaces-ci.yml")["jobs"]["static-contracts"]
        matrix = next(row for row in job["strategy"]["matrix"]["include"] if row["name"] == name)
        step = next(s for s in job["steps"] if s.get("name") == "Fetch current Space sources and tests")
        code = step["run"].split("\n", 1)[1].rsplit("\nPY", 1)[0]
        revision = "a" * 40
        requests = []

        def urlopen(request, *, timeout):
            path = urlsplit(request.full_url).path
            requests.append(path)
            if path.startswith("/api/"):
                return io.BytesIO(json.dumps({"sha": revision, "siblings": [{"rfilename": p} for p in paths]}).encode())
            return io.BytesIO(b"file contents")

        with tempfile.TemporaryDirectory() as tmp, contextlib.chdir(tmp), patch("urllib.request.urlopen", urlopen), \
                patch.dict(os.environ, SPACE_REPO=matrix["repo"], SPACE_FILES=matrix["files"]), \
                contextlib.redirect_stdout(io.StringIO()):
            if reject:
                with self.assertRaisesRegex(ValueError, "incomplete CCRD raw snapshot helpers"):
                    exec(code, {})
                self.assertFalse(Path("space").exists())
            else:
                exec(code, {})
                expected = set(json.loads(matrix["files"])) | set(paths).intersection({"corpus_archive.py", "prepare_raw_snapshot.py"})
                self.assertEqual({str(p.relative_to("space")) for p in Path("space").rglob("*") if p.is_file()}, expected)
        prefix = f'/spaces/{matrix["repo"]}/resolve/{revision if name == "CCRD" else "main"}/'
        if name == "CCRD":
            self.assertEqual(requests.pop(0), "/api/spaces/vomebook/Search/revision/main")
        if reject:
            self.assertEqual(requests, [])
        else:
            self.assertEqual(set(requests), {prefix + p for p in expected})
            if name == "CCRD":
                self.assertIn(prefix + "tests/__init__.py", requests)

    def test_ccrd_incumbent_and_compact(self):
        self.fetch("CCRD", [])
        self.fetch("CCRD", ["data/raw-release.json", "prepare_raw_snapshot.py", "corpus_archive.py"])

    def test_ccrd_incomplete_pair_fails_before_fetching(self):
        self.fetch("CCRD", ["prepare_raw_snapshot.py"], reject=True)
        self.fetch("CCRD", ["data/raw-release.json"], reject=True)

    def test_bha_still_uses_its_existing_main_paths(self):
        self.fetch("BHA", [])


class CapsuleTests(unittest.TestCase):
    def setUp(self):
        self.build_proof()

    def build_proof(self, *, icon_mode="100644"):
        # Small synthetic Merkle proof with a redacted CW subtree. Real pins
        # and the frozen candidate are also checked in the private rehearsal.
        members = self.members = {}

        def put(path, kind, raw):
            members[path] = base64.b64encode(raw).decode("ascii")
            return ci.git_oid(kind, raw)

        def tree(path, rows):
            return put(path, "tree", b"".join(f"{mode} {name}\0".encode() + bytes.fromhex(oid)
                                              for name, mode, oid in sorted(rows)))

        self.icon = b"separately supplied icon"
        self.inputs = {"Dockerfile": b"FROM scratch\n", "start.sh": b"#!/bin/sh\n",
                       "data/index-release.json": b"{}", "data/raw-release.json": b"{}",
                       "static/icons/logo.png": b"fake logo", ci.ICON_PATH: self.icon}
        oids = {path: put(f"context/{path}", "blob", raw) for path, raw in self.inputs.items() if path != ci.ICON_PATH}
        oids[ci.ICON_PATH] = ci.git_oid("blob", self.icon)
        pointer = b"version https://git-lfs.github.com/spec/v1\noid sha256:" + b"a" * 64 + b"\nsize 42\n"
        data = tree("trees/data", [(Path(p).name, "100644", oid) for p, oid in oids.items() if p.startswith("data/")]
                    + [("legacy.gz", "100644", ci.git_oid("blob", pointer))])
        icons = tree("trees/static/icons", [(Path(p).name, icon_mode if p == ci.ICON_PATH else "100644", oid)
                                            for p, oid in oids.items() if p.startswith("static/icons/")])
        static = tree("trees/static", [("icons", "40000", icons)])
        self.root = tree("tree", [("Dockerfile", "100644", oids["Dockerfile"]), ("start.sh", "100755", oids["start.sh"]),
                                  ("CW", "40000", "a" * 40), ("data", "40000", data), ("static", "40000", static)])
        self.commit = put("commit", "commit", f"tree {self.root}\nparent {'b' * 40}\n\nfixture\n".encode())
        self.digest = hashlib.sha256(ci.encode_capsule(members)).hexdigest()
        self.pin_digests = {Path(path).name: hashlib.sha256(raw).hexdigest()
                            for path, raw in self.inputs.items() if path.startswith("data/")}

    def prepare(self, raw, digest, *, preplace=None, icon_sha256=None, pin_digests=None):
        with tempfile.TemporaryDirectory() as tmp, patch.multiple(
            ci, SPACE_COMMIT=self.commit, SPACE_TREE=self.root, CAPSULE_SHA256=digest,
            BUILD_INPUTS=["Dockerfile", "start.sh"], LFS_POINTERS={"legacy.gz": (42, "a" * 64)},
            ICON_BYTES=len(self.icon), ICON_SHA256=icon_sha256 or hashlib.sha256(self.icon).hexdigest(),
            PIN_SHA256=self.pin_digests if pin_digests is None else pin_digests,
        ), patch.object(ci, "make_fixture") as fixture_builder, contextlib.redirect_stdout(io.StringIO()):
            context, fixture, icon = (Path(tmp) / name for name in ("context", "fixture", "preplaced-icon.png"))
            if preplace is None:
                icon.write_bytes(self.icon)
            else:
                preplace(icon)
            try:
                ci.prepare(io.BytesIO(raw), context, fixture, icon_path=icon)
            except RuntimeError:
                fixture_builder.assert_not_called()
                self.assertFalse(context.exists())
                self.assertFalse(fixture.exists())
                raise
            fixture_builder.assert_called_once_with(context, fixture)
            self.assertEqual({p.relative_to(context).as_posix(): p.read_bytes() for p in context.rglob("*") if p.is_file()},
                             self.inputs)
            self.assertEqual((context / "start.sh").stat().st_mode & 0o777, 0o755)
            self.assertEqual((context / ci.ICON_PATH).stat().st_mode & 0o777, 0o644)

    def test_exact_projection_verified_before_fixture(self):
        self.assertNotIn(f"context/{ci.ICON_PATH}", self.members)
        self.prepare(ci.encode_capsule(self.members), self.digest)

    def test_capsule_cannot_carry_the_exact_external_icon(self):
        members = {**self.members, f"context/{ci.ICON_PATH}": base64.b64encode(self.icon).decode("ascii")}
        raw = ci.encode_capsule(members)
        with self.assertRaisesRegex(RuntimeError, "capsule contains the preplaced icon"):
            self.prepare(raw, hashlib.sha256(raw).hexdigest())

    def test_icon_must_be_present_at_an_exact_sized_regular_file(self):
        def symlink(path):
            exact = path.with_suffix(".original")
            exact.write_bytes(self.icon)
            path.symlink_to(exact)

        raw = ci.encode_capsule(self.members)
        for supply, error in [
            (lambda _path: None, "missing or unreadable"),
            (symlink, "missing or unreadable"),
            (os.mkfifo, "exact-sized regular file"),
            (Path.mkdir, "exact-sized regular file"),
            (lambda path: path.write_bytes(self.icon + b"\0"), "exact-sized regular file"),
        ]:
            with self.subTest(supply=supply), self.assertRaisesRegex(RuntimeError, error):
                self.prepare(raw, self.digest, preplace=supply)

    def test_icon_must_match_both_sha256_and_the_exact_git_blob(self):
        other = b"x" * len(self.icon)
        raw = ci.encode_capsule(self.members)

        def supply(path):
            path.write_bytes(other)

        with self.assertRaisesRegex(RuntimeError, "preplaced icon digest mismatch"):
            self.prepare(raw, self.digest, preplace=supply)
        with self.assertRaisesRegex(RuntimeError, "preplaced icon Git blob mismatch"):
            self.prepare(raw, self.digest, preplace=supply, icon_sha256=hashlib.sha256(other).hexdigest())

    def test_icon_requires_ordinary_nonexecutable_git_mode(self):
        self.build_proof(icon_mode="100755")
        with self.assertRaisesRegex(RuntimeError, "unexpected preplaced icon Git mode"):
            self.prepare(ci.encode_capsule(self.members), self.digest)

    def test_activation_digests_are_checked_before_materializing_any_files(self):
        for name in self.pin_digests:
            wrong = {**self.pin_digests, name: "0" * 64}
            with self.subTest(name=name), self.assertRaisesRegex(RuntimeError, "real activation digest mismatch"):
                self.prepare(ci.encode_capsule(self.members), self.digest, pin_digests=wrong)

    def test_byte_bound_and_outer_digest(self):
        with self.assertRaisesRegex(RuntimeError, "byte limit"):
            self.prepare(b" " * (ci.CAPSULE_MAX_BYTES + 1), self.digest)
        for raw in (b"", ci.encode_capsule(self.members) + b" "):
            with self.assertRaisesRegex(RuntimeError, "SHA-256 mismatch"):
                self.prepare(raw, self.digest)

    def test_duplicate_keys_fail_even_with_recomputed_digest(self):
        raw = b'{"commit":"",' + ci.encode_capsule(self.members)[1:]
        with self.assertRaisesRegex(RuntimeError, "noncanonical capsule"):
            self.prepare(raw, hashlib.sha256(raw).hexdigest())

    def test_tamper_missing_and_extra_paths_fail_even_with_recomputed_digest(self):
        for name, value, error in [
            ("commit", "YQ==", "commit identity mismatch"),
            ("trees/data", "YQ==", "tree identity mismatch"),
            ("context/Dockerfile", "YQ==", "blob identity mismatch"),
            ("context/static/icons/logo.png", None, "missing capsule path"),
            ("context/CW/bridge.txt", "YQ==", "extra capsule paths"),
            ("context/data/legacy.gz", "YQ==", "extra capsule paths"),
            ("parent", "YQ==", "extra capsule paths"),
            ("../outside", "YQ==", "extra capsule paths"),
        ]:
            with self.subTest(name=name):
                members = self.members.copy()
                if value is None:
                    del members[name]
                else:
                    members[name] = value
                raw = ci.encode_capsule(members)
                with self.assertRaisesRegex(RuntimeError, error):
                    self.prepare(raw, hashlib.sha256(raw).hexdigest())


class CompactFixtureTests(unittest.TestCase):
    def test_loader_changes_only_the_three_exact_baseline_constants(self):
        keys = ("archive", "manifest", "base_metadata")
        real = {key: {"bytes": 10 + i, "sha256": str(i) * 64} for i, key in enumerate(keys)}
        fake = {key: {"bytes": 100 + i, "sha256": str(i + 3) * 64} for i, key in enumerate(keys)}

        def source(refs):
            return "# retained\n" + "".join(
                f'BASE_{name} = ({refs[key]["bytes"]}, "{refs[key]["sha256"]}")\n'
                for name, key in zip(("ARCHIVE", "MANIFEST", "METADATA"), keys)
            ) + "def prepare(): pass\n"

        self.assertEqual(ci.fixture_loader(source(real), real, fake), source(fake))
        with self.assertRaisesRegex(RuntimeError, "one exact baseline constant"):
            ci.fixture_loader(source(fake), real, fake)

    def test_probe_checks_selected_readiness_and_bytes_not_just_http_200(self):
        expected = {"bucket": {"generation": "fixture"}, "downloads": {"CCRD:0": "ff000d0a"}}
        ready = {"ready": True, "state": "ready", "loaded_sources": ci.SOURCES,
                 "building_sources": [], "bucket": expected["bucket"]}

        def probe(report, data):
            responses = {"/api/index-status": (200, json.dumps(report)), "/api/download/CCRD:0": (200, data)}
            with patch.object(ci, "get", responses.__getitem__), contextlib.redirect_stdout(io.StringIO()):
                ci.verify_served(expected)

        probe(ready, b"\xff\x00\r\n")
        with self.assertRaisesRegex(RuntimeError, "pinned synthetic snapshot"):
            probe({**ready, "bucket": None}, b"\xff\x00\r\n")
        with self.assertRaisesRegex(RuntimeError, "wrong download bytes"):
            probe(ready, b"\xff\x00\n")

    def test_probe_requires_live_runtime_identity_config_and_worker(self):
        args = [b"/usr/local/bin/python", b"/usr/local/bin/uvicorn", b"app:snapshot_application", b"--factory",
                b"--lifespan", b"on", b"--workers", b"1", b"--host", b"0.0.0.0", b"--port", b"7860",
                b"--log-level", b"info"]
        command = b"\0".join([*args, b""])
        files = {"status": b"Uid:\t1000 1000 1000 1000\nGid:\t1000 1000 1000 1000\n", "cmdline": command,
                 "environ": b"CCRD_INDEX_BUCKET_DIR=/bucket\0CCRD_SNAPSHOT_PARENT=/tmp\0", "task/1/children": b"42 "}
        expected = {"fixture": True}
        verify_runtime = ci.verify_runtime
        with tempfile.TemporaryDirectory() as tmp, patch.multiple(ci.os, geteuid=lambda: 1000, getegid=lambda: 1000,
                                                                  getpid=lambda: 42), \
                patch.object(ci, "verify_served") as served, \
                patch.object(ci, "verify_runtime", side_effect=lambda: verify_runtime(Path(tmp))) as runtime, \
                contextlib.redirect_stdout(io.StringIO()):
            process = Path(tmp)
            (process / "task/1").mkdir(parents=True)
            for name, raw in files.items():
                (process / name).write_bytes(raw)
            ci.probe(expected)
            served.assert_called_once_with(expected)
            runtime.assert_called_once_with()
            for name, bad, error in [
                ("status", files["status"].replace(b"1000", b"0", 1), "UID/GID"),
                ("cmdline", command.replace(b"--factory", b"--reload"), "worker configuration"),
                ("cmdline", command.replace(b"--workers\x001\x00", b"--workers\x002\x00"), "worker configuration"),
                ("environ", files["environ"].replace(b"/bucket", b"/other"), "snapshot environment"),
                ("environ", files["environ"] + b"CCRD_INDEX_BUCKET_DIR=/other\0", "snapshot environment"),
                ("environ", files["environ"] + b"CCRD_RUNTIME_ROOT=/preselected\0", "snapshot environment"),
                ("task/1/children", b"42 43 ", "unexpected child process"),
            ]:
                with self.subTest(name=name):
                    (process / name).write_bytes(bad)
                    with self.assertRaisesRegex(RuntimeError, error):
                        ci.probe(expected)
                    (process / name).write_bytes(files[name])
            with patch.object(ci.os, "geteuid", return_value=0), self.assertRaisesRegex(RuntimeError, "UID/GID"):
                ci.probe(expected)

    def test_workflow_is_blocked_and_reads_only_the_fixed_capsule_from_its_checkout(self):
        flow = workflow("ccrd-compact-image-check.yml")
        self.assertEqual(flow["on"], {"workflow_dispatch": ""})
        self.assertEqual(flow["permissions"], {"contents": "read"})
        job = flow["jobs"]["fixture"]
        self.assertEqual(job["if"], "${{ false && github.event.repository.private && github.ref == 'refs/heads/main' }}")
        first, checkout, source, build, probe = job["steps"]
        self.assertEqual(first["run"], 'test "$GITHUB_RUN_ATTEMPT" = 1')
        self.assertEqual(checkout["with"], {"ref": "${{ github.sha }}", "fetch-depth": "1", "persist-credentials": "false",
                                            "lfs": "false", "submodules": "false"})
        self.assertIn('test "$(git rev-parse HEAD)" = "$GITHUB_SHA"', source["run"])
        self.assertEqual(source["env"]["GIT_ALLOW_PROTOCOL"], "")
        self.assertIn('capsule="$GITHUB_SHA:.github/ccrd-compact-capsule.json"', source["run"])
        self.assertIn('test "$bytes" -le $((2 * 1024 * 1024))', source["run"])
        self.assertIn('git cat-file blob "$capsule" |', source["run"])
        self.assertIn('ccrd_compact_ci.py prepare "$work/context" "$work/fixture"', source["run"])
        self.assertEqual(ci.PREPLACED_ICON, Path("/opt/ccrd-compact-inputs/icon-512.png"))
        self.assertNotRegex(str(flow), r"https?://|git fetch|git lfs|secrets\.|compact-space-proof|download-artifact")
        self.assertIn('"$work/context"', build["run"])
        self.assertIn('--entrypoint python "$image" -B - image-pins', probe["run"])
        self.assertIn('--user 1000:1000', probe["run"])
        self.assertIn('test "$status" = 3', probe["run"])
        self.assertIn("rejected '[Errno 2] snapshot input or staging I/O failed'", probe["run"])
        self.assertIn("rejected 'raw activation missing or unreadable'", probe["run"])
