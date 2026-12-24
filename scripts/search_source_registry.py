"""Exact Search corpus admission; only these additions may bridge the old parent."""
import re

PREVIOUS_SOURCES = (
    'VoiceOfML/VOMEBOOK', 'VoiceOfML/SovMaterials', 'VoiceOfML/GPCREducation',
    'VoiceOfML/Teachers', 'VoiceOfML/MLMRL-Library', 'VoiceOfML/Japanese-Materials',
    'VoiceOfML/A-Historical-Learning-Data', 'VoiceOfML/MLMRL-Hub', 'VoiceOfML/Omnibus',
    'VoiceOfML/Marxists-Library',
)
MZDBL = 'VoiceOfML/MZDBL-Library'
ADDED_SOURCES = ('VoiceOfML/Scan-m', MZDBL)
NEW_SOURCES = ('VoiceOfML/VOMEDIA', 'VoiceOfML/VOMPAPER', 'VoiceOfML/CCRD')
SOURCES = PREVIOUS_SOURCES + ('VoiceOfML/Scan-m',) + NEW_SOURCES + (MZDBL,)
# No source repository generates or stores catalogue files; the Search builder
# reads every pinned repository tree directly (names.txt is applied when present).
CATALOG_TREE_SOURCES = SOURCES
TREE_SOURCES = SOURCES
PUBLISHED_BASELINES = (
    PREVIOUS_SOURCES,
    PREVIOUS_SOURCES + ADDED_SOURCES,
    # The 14-source generation published before CCRD was added.
    PREVIOUS_SOURCES + ('VoiceOfML/Scan-m', 'VoiceOfML/VOMEDIA', 'VoiceOfML/VOMPAPER', MZDBL),
)
REVISION = re.compile(r'[a-f0-9]{40}\Z')


def valid_revisions(value, expected):
    return (isinstance(value, dict) and set(value) == set(expected)
            and all(isinstance(sha, str) and REVISION.fullmatch(sha) for sha in value.values()))


def accepts_baseline(value, expected):
    """Allow exact previously published source sets while reading a baseline."""
    if valid_revisions(value, expected):
        return True
    return tuple(expected) == SOURCES and any(
        valid_revisions(value, baseline) for baseline in PUBLISHED_BASELINES
    )


def snapshot_catalog_name(repo):
    """Stable local filename for a read-only source directory snapshot."""
    return repo.replace('/', '__') + '.txt'
