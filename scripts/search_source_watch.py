"""Read-only source revision check for bounded event-driven search updates."""
import http.client
import json
import os
import time
import urllib.error

from . import fetch_and_parse as fetch, search_daily as daily
from .search_source_registry import accepts_baseline, valid_revisions


WAIT_SECONDS = 600
RETRYABLE_HTTP = frozenset({429, 500, 502, 503, 504})
TRANSIENT_MESSAGES = (
    'Space has not loaded the expected generation',
    'Pages does not advertise the expected immutable generation',
    'Pages loaded corpus bytes do not match the generation',
    'Pages initial payload count differs',
    'published pointer changed during consumer verification',
)


def _transient(error):
    if isinstance(error, json.JSONDecodeError):
        return True
    if isinstance(error, ValueError):
        return any(message in str(error) for message in TRANSIENT_MESSAGES)
    if isinstance(error, urllib.error.HTTPError):
        return error.code in RETRYABLE_HTTP
    return isinstance(error, (urllib.error.URLError, http.client.HTTPException, ConnectionError, TimeoutError))


def _observe_with_wait(observe, *, clock, sleep, wait_seconds):
    deadline = clock() + wait_seconds
    while True:
        try:
            return observe()
        except Exception as error:
            if not _transient(error) or clock() >= deadline:
                raise
            sleep(min(5.0, max(0.1, deadline - clock())))


def inspect(*, observe=daily.inspect_published, revision=fetch.get_repo_sha, token=None,
            clock=time.monotonic, sleep=time.sleep, wait_seconds=WAIT_SECONDS):
    if not isinstance(wait_seconds, (int, float)) or isinstance(wait_seconds, bool) or wait_seconds < 0:
        raise ValueError('invalid source watch wait')

    def observe_once():
        return _observe_with_wait(observe, clock=clock, sleep=sleep, wait_seconds=wait_seconds)

    before = observe_once()
    revisions = before.get('source_revisions')
    if not accepts_baseline(revisions, fetch.REPOS):
        raise ValueError('published source revision set is incomplete')
    token = os.environ.get('HF_TOKEN', '') if token is None else token
    heads = {repo: revision(repo, token) for repo in fetch.REPOS}
    if not valid_revisions(heads, fetch.REPOS):
        raise ValueError('source head identity unavailable')
    after = observe_once()
    if before != after:
        raise ValueError('published generation changed during source check')
    changed = sorted(repo for repo in fetch.REPOS if heads[repo] != revisions.get(repo))
    return {'kind': 'search-source-watch', 'generation': before['generation'],
            'changed': changed, 'update_needed': bool(changed), 'remote_writes': 0}


def main():
    result = inspect()
    print(json.dumps(result, sort_keys=True))
    path = os.environ.get('GITHUB_OUTPUT')
    if path:
        with open(path, 'a', encoding='utf8') as output:
            output.write('update_needed=' + str(result['update_needed']).lower() + '\n')


if __name__ == '__main__':
    main()
