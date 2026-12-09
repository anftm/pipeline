"""Compare a separately reviewed Space pin with normalized offline captures.

The pin is detached from the v1 managed ZIP (including for no-hold batches).
There is no first-observation pinning. This does not interpret raw HF API
metadata, establish freshness or authorize requesting a possibly sleeping app.
"""
from datetime import datetime
import re

from .reader_web_pages_artifact import _json
from .search_default_receipts import SPACE

MAX_STATUS = 1024**2
_PIN_FIELDS = {'version', 'kind', 'repo', 'sha', 'generation', 'updated_at', 'api_generation'}
_METADATA_FIELDS = {'repo', 'repo_sha', 'runtime_sha', 'stage', 'configured_generation', 'updated_at'}


def _timestamp(value):
    # The normalized probe must preserve the exact UTC update timestamp, not
    # round off fractions or accept a later update to the same value.
    if type(value) is str and re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,9})?Z', value):
        try:
            datetime.fromisoformat(value[:-1] + '+00:00')
            return True
        except ValueError:
            pass
    return False


def compare(pin, metadata, loaded_raw, *, generation, files, records):
    """Check repo/runtime, configured variable and loaded Search separately.

    ``pin`` and ``metadata`` are independently supplied JSON-shaped values;
    their shape is not a claim about a hosted HF response schema. ``loaded_raw``
    is the public /api/search-data-generation response body, not config JSON.
    """
    if (type(pin) is not dict or pin.keys() != _PIN_FIELDS
            or type(pin['version']) is not int or pin['version'] != 1
            or pin['kind'] != 'reader-web-managed-space-pin' or pin['repo'] != SPACE
            or type(pin['sha']) is not str or not re.fullmatch(r'[0-9a-f]{40}', pin['sha']) or pin['sha'] == '0' * 40
            or type(generation) is not str or not re.fullmatch(r'[0-9a-f]{64}', generation)
            or pin['generation'] != generation or not _timestamp(pin['updated_at'])
            or type(pin['api_generation']) is not str or not re.fullmatch(r'[!-~]{1,256}', pin['api_generation'])):
        raise ValueError('invalid independently reviewed Space pin')
    if type(metadata) is not dict or metadata.keys() != _METADATA_FIELDS or (
            metadata['repo'], metadata['repo_sha'], metadata['runtime_sha'], metadata['stage']) != (
                SPACE, pin['sha'], pin['sha'], 'RUNNING'):
        raise ValueError('Space repository or RUNNING runtime differs from reviewed pin')
    if (metadata['configured_generation'], metadata['updated_at']) != (generation, pin['updated_at']):
        raise ValueError('Space configured Search generation or update timestamp differs')
    if type(loaded_raw) is not bytes or not 0 < len(loaded_raw) <= MAX_STATUS:
        raise ValueError('invalid Space Search status size or type')
    loaded = _json(loaded_raw, 'Space Search status')
    if (type(loaded) is not dict or loaded.get('surface') != 'space' or loaded.get('verified') is not True
            or loaded.get('generation') != generation or loaded.get('api_generation') != pin['api_generation']
            or any(type(loaded.get(k)) is not int or type(n) is not int or not 0 < n == loaded[k]
                   for k, n in (('files', files), ('records', records)))):
        raise ValueError('Space loaded Search generation, counts or API generation differs')
