"""Historical repositories to fence during Reader maintenance, not OCR routing."""
import json
import re
from pathlib import Path

SCOPE = Path(__file__).resolve().parents[1] / 'config/producer-isolation-scope.json'
REPOSITORY = re.compile(r'[A-Za-z0-9-]+/[A-Za-z0-9._-]+')


def _valid_config_header(value):
    return not (value.get('version') != 1 or value.get('kind') != 'reader-producer-isolation-scope'
                or value.get('status') != 'isolation-only')


def _valid_config_repositories(repos):
    if not isinstance(repos, list) or not repos:
        return False
    if any(not isinstance(repo, str) or not REPOSITORY.fullmatch(repo) for repo in repos):
        return False
    return len({repo.lower() for repo in repos}) == len(repos)


def _valid_config_central(central, repos):
    if not isinstance(central, str):
        return False
    return central.lower() in {repo.lower() for repo in repos}


def load_config(path=SCOPE):
    value = json.loads(Path(path).read_text(encoding='utf-8'))
    repos = value.get('repositories')
    central = value.get('publisher_repository')
    if (not _valid_config_header(value) or not _valid_config_repositories(repos)
            or not _valid_config_central(central, repos)):
        raise ValueError('invalid producer isolation scope')
    return value
