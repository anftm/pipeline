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
SOURCES = PREVIOUS_SOURCES + ADDED_SOURCES
REVISION = re.compile(r'[a-f0-9]{40}\Z')


def valid_revisions(value, expected):
    return (isinstance(value, dict) and set(value) == set(expected)
            and all(isinstance(sha, str) and REVISION.fullmatch(sha) for sha in value.values()))


def accepts_baseline(value, expected):
    """Allow the exact ten-source parent only when reading a published baseline."""
    return valid_revisions(value, expected) or (
        set(expected) == set(SOURCES) and valid_revisions(value, PREVIOUS_SOURCES)
    )
