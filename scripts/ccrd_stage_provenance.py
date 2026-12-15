"""Verify first-attempt CCRD staging and its exact index-only recovery artifact."""
import argparse
import hashlib
import json
import os
import re
import stat
import zipfile
import zlib
from pathlib import Path


STAGE_WORKFLOW = '.github/workflows/publish-ccrd-index.yml'
STAGE_STEPS = ('Build and stage only if the upstream source changed',
               'Preserve exact staged candidate for recovery')
ARTIFACT_NAME = 'ccrd-staged-candidate'
MAX_API_JSON = 2 * 1024 * 1024
MAX_ARCHIVE = 64 * 1024 * 1024
# Match the flattened index-only format and per-file limits in _bundle.
BUNDLE_LIMITS = {'parent-pointer.json': 2 * 1024 * 1024,
                 'description.json': 2 * 1024 * 1024,
                 'staging-plan.json': 2 * 1024 * 1024,
                 'stage-result.json': 64 * 1024,
                 'new-source.txt': 32 * 1024 * 1024}


def _id(value):
    return type(value) is int and 0 < value < 2**63


def _matches_id(value, expected):
    return _id(value) and value == expected


def _validate_run(run, run_id, sha, require_success=False):
    conclusions = ('success',) if require_success else ('success', 'failure', 'timed_out', 'cancelled')
    if (not _id(run_id) or not isinstance(sha, str) or not re.fullmatch(r'[0-9a-f]{40}', sha)
            or not isinstance(run, dict) or not _matches_id(run.get('id'), run_id)
            or run.get('status') != 'completed' or run.get('conclusion') not in conclusions
            or run.get('head_branch') != 'main' or run.get('head_sha') != sha
            or run.get('event') not in ('schedule', 'workflow_dispatch')
            or run.get('path') not in (STAGE_WORKFLOW, STAGE_WORKFLOW + '@refs/heads/main', STAGE_WORKFLOW + '@main')
            or not _matches_id(run.get('run_attempt'), 1)):
        raise ValueError('staging run identity, conclusion or attempt differs')


def _single_staging_job(jobs):
    if (not isinstance(jobs, dict) or not _matches_id(jobs.get('total_count'), 1)
            or not isinstance(jobs.get('jobs'), list) or len(jobs['jobs']) != 1):
        raise ValueError('complete single staging job required')
    return jobs['jobs'][0]


def _staging_steps(job, run_id, sha):
    # Jobs are fetched from /attempts/1/jobs; also check the attempt if returned.
    if (not isinstance(job, dict) or not _matches_id(job.get('run_id'), run_id)
            or not _matches_id(job.get('run_attempt', 1), 1)
            or job.get('head_sha') != sha or job.get('name') != 'stage'):
        raise ValueError('foreign staging job')
    steps = job.get('steps')
    if not isinstance(steps, list) or not all(isinstance(step, dict) for step in steps):
        raise ValueError('staging steps missing or malformed')
    return steps


def _required_step_numbers(steps):
    numbers = []
    for name in STAGE_STEPS:
        selected = [step for step in steps if step.get('name') == name]
        if (len(selected) != 1 or selected[0].get('conclusion') != 'success'
                or selected[0].get('status') != 'completed' or not _id(selected[0].get('number'))):
            raise ValueError('exact staging and candidate upload must succeed')
        numbers.append(selected[0]['number'])
    if numbers[0] >= numbers[1]:
        raise ValueError('staging artifact order differs')


def validate(run, jobs, *, run_id, sha, require_success=False):
    _validate_run(run, run_id, sha, require_success=require_success)
    job = _single_staging_job(jobs)
    steps = _staging_steps(job, run_id, sha)
    _required_step_numbers(steps)
    return {'run': run_id, 'sha': sha, 'staging_verified': True, 'publication_conclusion': run['conclusion']}


def _artifact_inventory(inventory):
    artifacts = inventory.get('artifacts') if isinstance(inventory, dict) else None
    if (not isinstance(artifacts, list) or not 1 <= len(artifacts) <= 100
            or not _matches_id(inventory.get('total_count'), len(artifacts))
            or not all(isinstance(artifact, dict) for artifact in artifacts)):
        raise ValueError('complete staging artifact inventory required')
    return artifacts


def _artifact_identity(artifact):
    size, digest = artifact.get('size_in_bytes'), artifact.get('digest')
    if (not _id(artifact.get('id')) or artifact.get('expired') is not False
            or not _id(size) or size > MAX_ARCHIVE
            or not isinstance(digest, str) or not re.fullmatch(r'sha256:[0-9a-f]{64}', digest)):
        raise ValueError('staging artifact lacks bounded immutable identity')


def _artifact_run(artifact, run_id, sha):
    # The request is scoped to the approved run. Some API responses also embed it.
    if 'workflow_run' not in artifact:
        return
    source = artifact['workflow_run']
    if (not isinstance(source, dict) or not _matches_id(source.get('id'), run_id)
            or source.get('head_sha') != sha or source.get('head_branch') != 'main'):
        raise ValueError('foreign staging artifact')


def validate_artifact(inventory, *, run_id, sha):
    """Select exactly one immutable candidate from the run-scoped API inventory."""
    artifacts = _artifact_inventory(inventory)
    candidates = [artifact for artifact in artifacts if artifact.get('name') == ARTIFACT_NAME]
    if len(candidates) != 1:
        raise ValueError('exactly one staging candidate artifact required')
    artifact = candidates[0]
    _artifact_identity(artifact)
    _artifact_run(artifact, run_id, sha)
    return artifact


def _invalid_archive_entry(entry):
    return (not 0 < entry.file_size <= BUNDLE_LIMITS[entry.orig_filename]
            or stat.S_IFMT(entry.external_attr >> 16) not in (0, stat.S_IFREG)
            or entry.flag_bits & 1 or entry.compress_type not in (zipfile.ZIP_DEFLATED, zipfile.ZIP_STORED))


def _validate_archive_entries(entries):
    if len(entries) != len(BUNDLE_LIMITS) or {entry.orig_filename for entry in entries} != BUNDLE_LIMITS.keys():
        raise ValueError('staging artifact must contain exactly the flat index-only bundle')
    if any(_invalid_archive_entry(entry) for entry in entries):
        raise ValueError('staging artifact contains an invalid bundle entry')


def _read_archive_entries(archive):
    entries = archive.infolist()
    _validate_archive_entries(entries)
    # Bound each decompression request, and check sizes and CRC before creating the bundle.
    files = {}
    for entry in entries:
        with archive.open(entry) as member:
            raw = b''.join(iter(lambda: member.read(64 * 1024), b''))
        if len(raw) != entry.file_size:
            raise ValueError('staging artifact entry size differs')
        files[entry.orig_filename] = raw
    return files


def _verified_archive_files(archive_path, artifact):
    with archive_path.open('rb') as source:
        info = os.fstat(source.fileno())
        if (not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= MAX_ARCHIVE
                or info.st_size != artifact['size_in_bytes']):
            raise ValueError('downloaded staging artifact size differs')
        if 'sha256:' + hashlib.file_digest(source, 'sha256').hexdigest() != artifact['digest']:
            raise ValueError('downloaded staging artifact digest differs')
        source.seek(0)
        with zipfile.ZipFile(source) as archive:
            return _read_archive_entries(archive)


def extract_artifact(archive_path, bundle, artifact):
    """Check exact downloaded ZIP bytes before unpacking only the five index files."""
    files = _verified_archive_files(archive_path, artifact)
    bundle.mkdir(mode=0o700)
    for name, raw in files.items():
        with (bundle / name).open('xb') as output:
            output.write(raw)


def _read_json(path):
    with path.open('rb') as source:
        raw = source.read(MAX_API_JSON + 1)
    if len(raw) > MAX_API_JSON:
        raise ValueError('staging API response exceeds the size limit')
    return json.loads(raw)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--run', type=Path, required=True)
    p.add_argument('--jobs', type=Path, required=True)
    p.add_argument('--run-id', type=int, required=True)
    p.add_argument('--sha', required=True)
    p.add_argument('--require-success', action='store_true', help='require original workflow success for fresh activation')
    p.add_argument('--artifacts', type=Path, help='run artifact inventory; print the exact ID if not extracting')
    p.add_argument('--archive', type=Path, help='download of that exact artifact ID')
    p.add_argument('--bundle', type=Path, help='new directory for the verified index-only files')
    a = p.parse_args(argv)
    if (a.archive is None) != (a.bundle is None) or (a.archive is not None and a.artifacts is None):
        p.error('--archive and --bundle must be supplied together with --artifacts')
    try:
        proof = validate(_read_json(a.run), _read_json(a.jobs), run_id=a.run_id, sha=a.sha,
                         require_success=a.require_success)
        if a.artifacts is not None:
            artifact = validate_artifact(_read_json(a.artifacts), run_id=a.run_id, sha=a.sha)
            if a.archive is None:
                print(artifact['id'])
                return
            extract_artifact(a.archive, a.bundle, artifact)
            proof.update(artifact_id=artifact['id'], artifact_digest=artifact['digest'], artifact_verified=True)
        print(json.dumps(proof))
    except (OSError, EOFError, RecursionError, zipfile.BadZipFile, zlib.error):
        p.error('could not read staging evidence or unpack the exact artifact')
    except ValueError as exc:
        p.error(str(exc))


if __name__ == '__main__':
    main()
