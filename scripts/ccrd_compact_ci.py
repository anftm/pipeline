"""Verify the private CCRD build-input capsule and probe synthetic image fixtures."""

import base64
from functools import cache
import hashlib
import http.client
import json
import os
from pathlib import Path
import shutil
import stat
import sys
import time


SPACE_COMMIT = "26de1a9c083c500e42fb5d5b668ccbc5655693b5"
SPACE_TREE = "c14998ce9115b46f0f752b5b45d6214ddf9d5077"
CAPSULE_MAX_BYTES = 2 * 1024 * 1024
# Local rehearsal only. A canonical JSON map of proof paths to base64 Git
# object bodies, not a full checkout or Git bundle. No CW, legacy data blobs,
# or incumbent LFS payloads, including the now-regular 512px icon.
CAPSULE_SHA256 = "0fe61d0b2eb75b65dad3694b5a5a5ece897fcf9bc0bcc292f213c8893a505757"
ICON_PATH = "static/icons/icon-512.png"
ICON_BYTES = 26903
ICON_SHA256 = "754ab76274bc589d9dae333caff5bfc47e3cd83bc1a8868fc350b34b0ded0e30"
# Separate, already provisioned runner input, never supplied by the capsule.
PREPLACED_ICON = Path("/opt/ccrd-compact-inputs/icon-512.png")
# Explicit COPY inputs; static/ and data/*-release.json are proved from their trees.
BUILD_INPUTS = """
.coveragerc .dockerignore Dockerfile app.py build_fulltext_db.py corpus_archive.py
jsconfig.audit.json jsconfig.service-worker.json jsconfig.speech.json ocr_release.py
package-lock.json package.json prepare_fulltext_index.py prepare_raw_snapshot.py
pyrightconfig.json requirements-coverage.txt requirements.txt start.sh
tests/__init__.py tests/corpus_reader.py tests/js_coverage_report.py tests/simulate_update.py
tests/support.py tests/test_corpus_archive.py tests/test_corpus_reader.py tests/test_coverage_gate.py
tests/test_integration.py tests/test_js_coverage_report.py tests/test_ocr_release.py
tests/test_prepare_fulltext_index.py tests/test_prepare_raw_snapshot.py tests/test_runtime_root.py
tests/test_search.py tests/test_search_oracle.py tests/test_search_util_static.py tests/test_search_utils.cjs
tests/test_service_worker.cjs tests/test_speech_plan.cjs tests/test_speech_response.cjs
tests/test_speech_static.py tests/test_static_checks.py tests/test_typed_contracts.py
""".split()

PIN_SHA256 = {
    "index-release.json": "95d78d333dd08e6390fd3c8b6f187e13f81a98705593aa3caafb98a9c8c9e3b8",
    "raw-release.json": "858ad47b02997c8093d8d5a571cb0643acdfbd3beeebe078de532cbe5dabd4fb",
}
# These tracked blobs are pointers, not inputs to the final Dockerfile. Do not hydrate them.
LFS_POINTERS = {
    "folder_browser.json.gz": (18063525, "0e8b45a1a9d74ae96fba063da43ec87b216e08b2451486f54227d45be6553e9c"),
    "folder_tree.json.gz": (142907, "8c840bd95210e1593be68e605696f96844aa735edf3bcda655617063f0be13da"),
    "newspaper-catalog.tsv.gz": (47730221, "c3569252c42e8cea4586043119750abb282b2c562d23636a49f26f9c7a693d40"),
    "search_data.json.gz": (60651611, "a10242bab88c0981def9648282fa38885ef299fa10077f12b8ca175bd7907a0d"),
}
SOURCES = ["CCRD", "CW", "PLA", "RMRB"]


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def verify_pins(data):
    require({path.name for path in data.glob("*-release.json")} == set(PIN_SHA256), "unexpected activation files")
    actual = {name: sha(data / name) for name in PIN_SHA256}
    require(actual == PIN_SHA256, "real activation digest mismatch")
    print("Real activation SHA-256:", json.dumps(actual, sort_keys=True))


def git_oid(kind, raw):
    return hashlib.sha1(f"{kind} {len(raw)}\0".encode() + raw).hexdigest()


def read_preplaced_icon(path):
    """Read only an exact-sized, ordinary file, without following a final symlink."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
        try:
            info = os.fstat(fd)
            require(stat.S_ISREG(info.st_mode) and info.st_size == ICON_BYTES,
                    "preplaced icon must be an exact-sized regular file")
            with os.fdopen(fd, "rb", closefd=False) as source:
                raw = source.read(ICON_BYTES + 1)
        finally:
            os.close(fd)
    except OSError:
        raise RuntimeError("preplaced icon missing or unreadable") from None
    require(len(raw) == ICON_BYTES and hashlib.sha256(raw).hexdigest() == ICON_SHA256,
            "preplaced icon digest mismatch")
    return raw


def source_inputs(read, *, icon_path):
    """Verify the exact commit and build inputs, with the icon supplied separately."""
    def verified(member, kind, oid):
        raw = read(member, kind, oid)
        require(git_oid(kind, raw) == oid, f"capsule {kind} identity mismatch: {member}")
        return raw

    commit = verified("commit", "commit", SPACE_COMMIT)
    require(commit.split(b"\n", 1)[0] == f"tree {SPACE_TREE}".encode(), "capsule commit has wrong tree")

    @cache
    def tree(path):
        member, oid = "tree", SPACE_TREE
        if path:
            parent, _, name = path.rpartition("/")
            mode, oid = tree(parent).get(name, (None, None))
            require(mode == "40000", f"expected a Git tree: {path}")
            member = f"trees/{path}"
        raw = verified(member, "tree", oid)
        rows, start = {}, 0
        while start < len(raw):
            end = raw.find(b"\0", start)
            require(start < end and end + 21 <= len(raw), f"invalid Git tree: {member}")
            mode, name = raw[start:end].decode("ascii").split(" ", 1)
            require(name and name.lower() not in {".", "..", ".git"} and "/" not in name and "\\" not in name
                    and name not in rows, f"invalid Git tree path: {member}")
            start = end + 21
            rows[name] = mode, raw[end + 1:start].hex()
        return rows

    def files_under(path):
        for name, (mode, _) in tree(path).items():
            child = f"{path}/{name}"
            if mode == "40000":
                yield from files_under(child)
            else:
                yield child

    data = tree("data")
    require({name for name in data if name.endswith("-release.json")} == set(PIN_SHA256),
            "unexpected tracked activation files")
    # Prove the legacy LFS pointers by their tree entries; carry neither pointers nor payloads.
    for name, (size, oid) in LFS_POINTERS.items():
        pointer = f"version https://git-lfs.github.com/spec/v1\noid sha256:{oid}\nsize {size}\n".encode()
        require(data.get(name) == ("100644", git_oid("blob", pointer)), f"LFS pointer mismatch: {name}")

    inputs = {}
    for path in [*BUILD_INPUTS, *(f"data/{name}" for name in PIN_SHA256), *files_under("static")]:
        parent, _, name = path.rpartition("/")
        mode, oid = tree(parent).get(name, (None, None))
        require(mode in {"100644", "100755"}, f"missing or nonregular Git input: {path}")
        if path == ICON_PATH:
            require(mode == "100644", "unexpected preplaced icon Git mode")
            raw = read_preplaced_icon(icon_path)
            require(git_oid("blob", raw) == oid, "preplaced icon Git blob mismatch")
        else:
            raw = verified(f"context/{path}", "blob", oid)
        inputs[path] = int(mode, 8) & 0o777, raw
    require(ICON_PATH in inputs, "preplaced icon not selected by the Git tree")
    require({name: hashlib.sha256(inputs[f"data/{name}"][1]).hexdigest()
             for name in PIN_SHA256} == PIN_SHA256, "real activation digest mismatch")
    return inputs


def encode_capsule(members):
    return (json.dumps(members, sort_keys=True, separators=(",", ":")) + "\n").encode("ascii")


def verify_capsule(stream, *, icon_path):
    raw = stream.read(CAPSULE_MAX_BYTES + 1)
    require(len(raw) <= CAPSULE_MAX_BYTES, "capsule exceeds byte limit")
    require(hashlib.sha256(raw).hexdigest() == CAPSULE_SHA256, "capsule SHA-256 mismatch")
    members = json.loads(raw)
    # Canonical encoding rejects duplicate keys and hidden trailing contents.
    require(isinstance(members, dict) and encode_capsule(members) == raw, "noncanonical capsule")
    require(f"context/{ICON_PATH}" not in members, "capsule contains the preplaced icon")

    def read(member, _kind, _oid):
        require(member in members, f"missing capsule path: {member}")
        encoded = members.pop(member)
        require(isinstance(encoded, str), f"invalid capsule value: {member}")
        return base64.b64decode(encoded, validate=True)

    inputs = source_inputs(read, icon_path=icon_path)
    require(not members, "extra capsule paths")
    return inputs


def prepare(stream, context, fixture, *, icon_path):
    inputs = verify_capsule(stream, icon_path=icon_path)
    # Runner-owned fresh directory. Never extract archive paths or run any
    # candidate code until the entire capsule and its exact inventory pass.
    context.mkdir()
    for name, (mode, raw) in inputs.items():
        output = context / name
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_bytes(raw)
        output.chmod(mode)
    print(f"Verified build-input subset: commit={SPACE_COMMIT} tree={SPACE_TREE} "
          f"capsule_sha256={CAPSULE_SHA256} files={len(inputs)}")
    make_fixture(context, fixture)


def fixture_loader(source, real, synthetic):
    def line(name, ref):
        return f'{name} = ({ref["bytes"]}, "{ref["sha256"]}")\n'

    lines = source.splitlines(keepends=True)
    for name, key in (("BASE_ARCHIVE", "archive"), ("BASE_MANIFEST", "manifest"), ("BASE_METADATA", "base_metadata")):
        old = line(name, real[key])
        require(lines.count(old) == 1, f"expected one exact baseline constant for {key}")
        lines[lines.index(old)] = line(name, synthetic[key])
    return "".join(lines)


def make_fixture(space, fixture):
    verify_pins(space / "data")
    sys.path.insert(0, str(space.resolve()))
    from tests.test_prepare_raw_snapshot import SnapshotTests

    case = SnapshotTests()
    try:
        case.setUp()
        case.setup_index(b"Selected fixture CW original\r\n")
        case.install_fake_databases()
        fixture.mkdir()
        shutil.copytree(case.bucket, fixture / "bucket")
        # A mutable pointer must not participate in selection.
        (fixture / "bucket/current.json").write_bytes(b"not a pin\n")
        shutil.copytree(case.trusted / "data", fixture / "pins")
        (fixture / "without-raw").mkdir()
        shutil.copyfile(space / "data/index-release.json", fixture / "without-raw/index-release.json")
        raw = json.loads((space / "data/raw-release.json").read_bytes())
        loader = fixture / "prepare_raw_snapshot.py"
        loader.write_text(fixture_loader((space / loader.name).read_text(encoding="utf-8"), raw, case.raw), encoding="utf-8")
        # The original image is not modified. This loader and the fixture pins
        # are mounted over the real ones only for the synthetic runtime probe.
        for path in fixture.rglob("*"):
            path.chmod(0o755 if path.is_dir() else 0o644)
        expected = {
            "bucket": {"state": "ready", "source": "space-activation", "pointer_error": None,
                       "generation": case.generation, "sources": SOURCES,
                       "raw_activation_sha256": sha(fixture / "pins/raw-release.json"),
                       "base_metadata_sha256": case.index["base_metadata_sha256"],
                       "index_manifest_sha256": case.activation["sha256"]},
            "downloads": {"CCRD:0": case.base["CCRD/sample.txt"].hex(), "CW:0": case.content.hex()},
        }
        (fixture / "expected.json").write_text(json.dumps(expected), encoding="utf-8")
        print("Synthetic runtime identities:", json.dumps({
            "index_activation_sha256": sha(fixture / "pins/index-release.json"),
            "loader_sha256": sha(loader), "bucket_status": expected["bucket"],
        }, sort_keys=True))
    finally:
        case.doCleanups()


def get(path):
    connection = http.client.HTTPConnection("127.0.0.1", 7860, timeout=3)
    try:
        connection.request("GET", path)
        response = connection.getresponse()
        return response.status, response.read(1 << 20)
    finally:
        connection.close()


def verify_served(expected):
    deadline = time.monotonic() + 45
    while True:
        try:
            status, body = get("/api/index-status")
            break
        except (ConnectionError, TimeoutError):
            require(time.monotonic() < deadline, "no readiness response before timeout")
            time.sleep(0.5)
    require(status == 200, "index-status HTTP failure")
    report = json.loads(body)
    require(report["ready"] is True and report["state"] == "ready" and report["loaded_sources"] == SOURCES
            and report["building_sources"] == [] and report["bucket"] == expected["bucket"],
            "not ready from the pinned synthetic snapshot")
    for doc_id, data in expected["downloads"].items():
        require(get(f"/api/download/{doc_id}") == (200, bytes.fromhex(data)), f"wrong download bytes: {doc_id}")
    print("Synthetic snapshot ready with all four sources and byte-exact CCRD/CW downloads")


def verify_runtime(process=Path("/proc/1")):
    status = dict(line.split(b":", 1) for line in (process / "status").read_bytes().splitlines() if b":" in line)
    require(os.geteuid() == os.getegid() == 1000
            and all(status.get(key, b"").split() == [b"1000"] * 4 for key in (b"Uid", b"Gid")),
            "expected UID/GID 1000 for PID 1 and probe")
    args = (process / "cmdline").read_bytes().removesuffix(b"\0").split(b"\0")
    require(len(args) >= 2 and args[1].rsplit(b"/", 1)[-1] == b"uvicorn" and args[2:] == [
        b"app:snapshot_application", b"--factory", b"--lifespan", b"on", b"--workers", b"1",
        b"--host", b"0.0.0.0", b"--port", b"7860", b"--log-level", b"info",
    ], "unexpected PID 1 snapshot launcher or worker configuration")
    env = [var for var in (process / "environ").read_bytes().split(b"\0") if var.startswith(
        (b"CCRD_INDEX_BUCKET_DIR=", b"CCRD_SNAPSHOT_PARENT=", b"CCRD_RUNTIME_ROOT="))]
    require(sorted(env) == [b"CCRD_INDEX_BUCKET_DIR=/bucket", b"CCRD_SNAPSHOT_PARENT=/tmp"],
            "unexpected PID 1 snapshot environment")
    # Uvicorn serves directly as PID 1 in single-worker mode. Ignore the probe
    # itself if the container runtime reparents it to PID 1.
    children = {int(pid) for task in (process / "task").iterdir() for pid in (task / "children").read_bytes().split()}
    require(children <= {os.getpid()}, "unexpected child process under the single snapshot worker")
    print("Verified PID 1 UID/GID, snapshot configuration and one worker")


def probe(expected):
    verify_served(expected)
    verify_runtime()


if __name__ == "__main__":
    match sys.argv[1:]:
        case ["prepare", context, fixture]:
            prepare(sys.stdin.buffer, Path(context), Path(fixture), icon_path=PREPLACED_ICON)
        case ["image-pins"]:
            data = Path("/app/data")
            verify_pins(data)
            require({path.name for path in data.iterdir()} == set(PIN_SHA256)
                    and not any(Path("/app", source).exists() for source in SOURCES), "unexpected baked corpus or data")
        case ["probe", expected]:
            probe(json.loads(expected))
        case _:
            raise SystemExit("usage: ccrd_compact_ci.py prepare CONTEXT FIXTURE < CAPSULE | image-pins | probe EXPECTED_JSON")
