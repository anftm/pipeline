"""Offline reference validation without opening stores or building a GC graph."""
import unittest

from scripts import ccrd_lifecycle as lifecycle


BUCKET = lifecycle.BUCKET
SHA = 'a' * 64
GENERATION = 'ccrd-four-' + 'b' * 64
PREFIX = f'generations/{GENERATION}'
MANIFEST = f'{PREFIX}/manifest.json'
ROLLOUT = 'control/newspaper-rollout.json'


def ref(path, *, bucket=BUCKET, sha256=SHA):
    return {'bucket': bucket, 'path': path, 'sha256': sha256, 'bytes': 1, 'role': 'runtime'}


def db(path, documents=1):
    return {'path': path, 'sha256': SHA, 'bytes': 1, 'documents': documents, 'fts_rows': documents}


def four_source():
    profile = 'newspaper-hybrid-texts-v1'
    databases = {
        'PLA': dict(db(f'indexes/newspapers/PLA/{SHA}.sqlite3', 2), source='PLA', index_profile=profile, text_rows=2),
        'CW': db(f'{PREFIX}/CW.sqlite3'),
        'RMRB': dict(db(f'{PREFIX}/RMRB.sqlite3'), source='RMRB', index_profile=profile, text_rows=1),
        'CCRD': db(f'{PREFIX}/CCRD.sqlite3'),
    }
    metadata = [ref(f'{PREFIX}/data/extra.json'), ref(f'{PREFIX}/data/search_data.json.gz')]
    archives = [dict(ref(f'{PREFIX}/archives/{name}/{name}-{year}.tar.gz'), source=name, year=year, documents=1)
                for name, year in [('PLA', 1956), ('RMRB', 1946), ('PLA', 1976)]]
    return {'format': 2, 'kind': 'ccrd-four-source-generation', 'tokenizer_version': lifecycle.TOKENIZER,
            'generation': GENERATION, 'base_metadata_sha256': SHA, 'databases': databases,
            'metadata': metadata, 'archives': archives}


def rollout():
    index = ref(MANIFEST)
    ocr = ref(f'releases/ocr-{"c" * 64}/manifest.json')
    old = ref(f'releases/ocr-{"d" * 64}/manifest.json')
    previous = {'version': 1, 'kind': 'ccrd-ocr-current', 'generation': 'd' * 64, 'release': old, 'resources': [old]}
    return {'version': 1, 'kind': 'ccrd-newspaper-rollout', 'status': 'staging', 'generation': GENERATION,
            'base_metadata_sha256': SHA, 'previous_space_revision': 'e' * 40, 'previous_ocr_pointer': previous,
            'index_activation': {**index, 'kind': 'ccrd-index-activation', 'version': 1},
            'ocr_activation': {**ocr, 'kind': 'ccrd-ocr-activation', 'version': 1},
            'resources': [old, ocr, index]}


class ReferenceValidationTests(unittest.TestCase):
    def assert_invalid(self, payload, path, message):
        with self.assertRaises(ValueError) as caught:
            lifecycle.references(payload, path)
        self.assertEqual(str(caught.exception), message)

    def test_path_and_transaction_dispatch_precede_lifecycle_schema(self):
        self.assert_invalid([], '../current.json', 'invalid release relative path')
        self.assert_invalid([], 'current.json', 'CCRD lifecycle document must be an object')
        head = {'version': 1, 'kind': 'ccrd-cw0-transaction-head', 'transaction': 'b' * 32,
                'sequence': 0, 'record': SHA}
        self.assertEqual(lifecycle.references(head, 'control/cw0-publication-head.json'), [])
        control = {'version': 1, 'kind': 'ccrd-ocr-intent', 'resources': []}
        self.assert_invalid(control, 'control/cw0-publications/unknown.json', 'unknown CCRD transaction control path')
        self.assert_invalid(control, 'current.json', 'unknown CCRD lifecycle document')
        self.assert_invalid({**control, 'version': 2}, 'control/ocr-intent.json', 'invalid CCRD control root')

    def test_legacy_pointer_preserves_database_order_and_checks_identity_before_resource(self):
        prefix = 'generations/ccrd-legacy-fixture'
        databases = {name: db(f'{prefix}/{name}.sqlite3') for name in ('CW', 'CCRD')}
        payload = {'format': 1, 'tokenizer_version': lifecycle.TOKENIZER, 'databases': databases}
        self.assertEqual(lifecycle.references(payload, 'current.json'),
                         [ref(f'{prefix}/CW.sqlite3'), ref(f'{prefix}/CCRD.sqlite3')])
        databases['CW'].update(fts_rows=0, bytes=True)
        self.assert_invalid(payload, 'current.json', 'invalid legacy CCRD database identity')
        databases['CW']['fts_rows'] = 1
        self.assert_invalid(payload, 'current.json', 'invalid qualified CCRD lifecycle resource')

    def test_four_source_accepts_both_pointer_paths_and_preserves_declared_order(self):
        payload = four_source()
        expected = [ref(f'indexes/newspapers/PLA/{SHA}.sqlite3'), ref(f'{PREFIX}/CW.sqlite3'),
                    ref(f'{PREFIX}/RMRB.sqlite3'), ref(f'{PREFIX}/CCRD.sqlite3'),
                    *payload['metadata'], *payload['archives']]
        for path in ('current.json', MANIFEST):
            with self.subTest(path=path):
                self.assertEqual(lifecycle.references(payload, path), expected)

    def test_four_source_envelope_precedes_generation_path_and_database_validation(self):
        payload = four_source()
        metadata = payload['metadata']
        payload.update(metadata=[], base_metadata_sha256='invalid', generation='invalid')
        payload['databases']['PLA'].update(documents=True, path='bad.sqlite3', index_profile='lite', bytes=True)
        self.assert_invalid(payload, MANIFEST, 'unknown four-source CCRD pointer')
        payload['metadata'] = metadata
        self.assert_invalid(payload, MANIFEST, 'invalid release SHA-256')
        payload['base_metadata_sha256'] = SHA
        self.assert_invalid(payload, MANIFEST, 'invalid four-source generation name')
        payload['generation'] = 'ccrd-other'
        self.assert_invalid(payload, MANIFEST, 'immutable four-source manifest path differs from its generation')
        self.assert_invalid(payload, 'current.json', 'invalid four-source CCRD database identity')
        pla = payload['databases']['PLA']
        pla['documents'] = 2
        self.assert_invalid(payload, 'current.json', 'invalid immutable four-source database path')
        pla['path'] = f'indexes/newspapers/PLA/{SHA}.sqlite3'
        self.assert_invalid(payload, 'current.json', 'four-source newspaper database lacks complete TXT')
        pla['index_profile'] = 'newspaper-hybrid-texts-v1'
        self.assert_invalid(payload, 'current.json', 'invalid qualified CCRD lifecycle resource')

    def test_generation_file_guards_precede_the_base_pin_and_archive_semantics(self):
        payload = four_source()
        extra = {**payload['metadata'][0], 'source': 'other', 'bytes': True}
        payload['archives'].append(extra)
        payload['base_metadata_sha256'] = 'f' * 64
        self.assert_invalid(payload, MANIFEST, 'invalid qualified CCRD lifecycle resource')
        extra['bytes'] = 1
        self.assert_invalid(payload, MANIFEST, 'four-source metadata/archive reference outside its generation')
        extra['path'] = f'{PREFIX}-other/unique.txt'
        self.assert_invalid(payload, MANIFEST, 'four-source metadata/archive reference outside its generation')
        extra.update(path=f'{PREFIX}/unique.txt', bucket=lifecycle.BUCKETS[0])
        self.assert_invalid(payload, MANIFEST, 'four-source metadata/archive reference outside its generation')
        extra['bucket'] = BUCKET
        self.assert_invalid(payload, MANIFEST, 'four-source metadata does not retain its pinned base')
        payload['base_metadata_sha256'] = SHA
        self.assert_invalid(payload, MANIFEST, 'unknown newspaper archive source')

    def test_newspaper_archive_years_and_counts_are_checked_in_source_order(self):
        payload = four_source()
        pla, rmrb, _ = payload['archives']
        rmrb['documents'] = 2
        pla['year'] = 1955
        payload['archives'].append({**ref(f'{PREFIX}/extra.tar.gz'), 'source': 'other'})
        self.assert_invalid(payload, MANIFEST, 'newspaper archives do not cover the complete document count')
        rmrb['documents'] = 1
        self.assert_invalid(payload, MANIFEST, 'invalid newspaper yearly archive identity')
        pla['year'] = 1956
        repeat = {**pla, 'path': f'{PREFIX}/archives/PLA/duplicate.tar.gz'}
        payload['archives'].append(repeat)
        self.assert_invalid(payload, MANIFEST, 'invalid newspaper yearly archive identity')
        payload['archives'].pop()
        self.assert_invalid(payload, MANIFEST, 'unknown newspaper archive source')

    def test_rollout_retains_activation_and_rollback_until_committed(self):
        payload = rollout()
        old, ocr, index = payload['resources']
        for status in ('staging', 'activated', 'committed'):
            with self.subTest(status=status):
                payload.update(status=status, space_revision='f' * 40, resources=[old, ocr, index])
                self.assertEqual(lifecycle.references(payload, ROLLOUT), [old, ocr, index])
                payload['resources'] = [index]
                if status == 'committed':
                    self.assertEqual(lifecycle.references(payload, ROLLOUT), [index])
                    payload['ocr_activation']['sha256'] = 'invalid'
                    self.assert_invalid(payload, ROLLOUT, 'invalid release SHA-256')
                else:
                    self.assert_invalid(payload, ROLLOUT, 'newspaper rollout activation/rollback is not retained')

    def test_rollout_validation_precedence_and_exact_retention_identity(self):
        payload = rollout()
        old, ocr, index = payload['resources']
        previous = payload['previous_ocr_pointer']
        previous['resources'] = [{**old, 'bytes': 2}]
        payload.update(status='activated', resources=[{**index, 'sha256': 'f' * 64}, ocr, old])
        payload['index_activation']['path'] = 'generations/other/manifest.json'
        payload['ocr_activation']['bucket'] = lifecycle.BUCKETS[0]
        self.assert_invalid(payload, ROLLOUT, 'current release is not retained by its root')
        previous['resources'] = [old]
        self.assert_invalid(payload, ROLLOUT, 'newspaper rollout lacks its exact index activation')
        payload['index_activation']['path'] = MANIFEST
        self.assert_invalid(payload, ROLLOUT, 'newspaper rollout lacks its exact OCR activation')
        payload['ocr_activation']['bucket'] = BUCKET
        self.assert_invalid(payload, ROLLOUT, 'newspaper rollout activation/rollback is not retained')
        payload['resources'][0] = {**index, 'bytes': True}
        self.assert_invalid(payload, ROLLOUT, 'committed newspaper rollout lacks an immutable Space revision')
        payload['space_revision'] = 'f' * 40
        self.assert_invalid(payload, ROLLOUT, 'invalid qualified CCRD lifecycle resource')

    def test_id_registry_and_quarantine_are_validated_before_returning_resources(self):
        resource = ref('text/objects/local.txt')
        ids = {SHA: {'doc_id': 'OCR:1'}, 'b' * 64: {'doc_id': 'OCR:2'}}
        registry = {'version': 1, 'kind': 'ccrd-ocr-id-registry', 'ids': ids, 'resources': [resource]}
        path = 'control/ocr-id-registry.json'
        self.assertEqual(lifecycle.references(registry, path), [resource])
        ids['b' * 64]['doc_id'] = 'OCR:1'
        self.assert_invalid(registry, path, 'invalid stable OCR ID registry')

        failure = {'key': 'other', 'fingerprint': 'invalid', 'error_type': 'ValueError'}
        quarantine = {'version': 1, 'kind': 'ccrd-ocr-automation', 'failures': {'book': failure}, 'resources': [resource]}
        path = 'control/ocr-automation.json'
        self.assert_invalid(quarantine, path, 'invalid exact OCR quarantine identity')
        failure['key'] = 'book'
        self.assert_invalid(quarantine, path, 'invalid release SHA-256')
        failure['fingerprint'] = SHA
        self.assertEqual(lifecycle.references(quarantine, path), [resource])

    def test_search_release_is_content_addressed_and_retains_only_local_objects_in_order(self):
        exports = [ref(f'text/exports/{book}/{SHA}/manifest.json') for book in ('b' * 64, SHA)]
        identity = {'version': 1, 'kind': 'ccrd-ocr-search-release', 'base_metadata_sha256': SHA,
                    'builder_sha256': SHA, 'tokenizer_version': lifecycle.TOKENIZER, 'exports': exports}
        generation = lifecycle.digest(lifecycle.canonical(identity))
        path = f'releases/ocr-{generation}/manifest.json'
        database = ref(f'indexes/ocr/{generation}/OCR.sqlite3')
        payload = {**identity, 'generation': generation, 'documents': 2, 'database': database}
        self.assertEqual(lifecycle.references(payload, path), [*exports, database])
        self.assert_invalid(payload, f'releases/ocr-{SHA}/manifest.json', 'CCRD release identity mismatch')
        payload['database'] = {**database, 'bucket': lifecycle.BUCKETS[0]}
        self.assert_invalid(payload, path, 'CCRD release must point to qualified local objects')
        exports.reverse()
        self.assert_invalid(payload, path, 'CCRD release identity mismatch')

    def test_export_retains_local_txt_then_all_reader_inputs_but_not_human_paths(self):
        path = f'text/exports/{SHA}/{SHA}/manifest.json'
        text = ref('text/objects/body.txt')
        retained = [ref(f'objects/fixture/{i}.json', bucket=bucket)
                    for i, bucket in enumerate(reversed(lifecycle.BUCKETS[:3]))]
        payload = {'version': 1, 'kind': 'ccrd-ocr-text-export', 'complete': True, 'book_id': SHA,
                   'generation': SHA, 'page_count': 1, 'pages': [{'path': 'human/readable.pdf'}],
                   'text': text, 'retained_reader_resources': retained}
        self.assertEqual(lifecycle.references(payload, path), [text, *retained])
        self.assert_invalid(payload, f'text/exports/{SHA}/{"b" * 64}/manifest.json', 'CCRD export storage identity mismatch')
        retained[0]['bytes'] = True
        retained[-1]['bucket'] = BUCKET
        text['path'] = 'text/snapshots/not-the-txt.json'
        self.assert_invalid(payload, path, 'CCRD export does not retain its actual TXT')
        text['path'] = 'text/objects/body.txt'
        self.assert_invalid(payload, path, 'export provenance uses an unknown Reader bucket')
        retained[-1]['bucket'] = lifecycle.BUCKETS[0]
        self.assert_invalid(payload, path, 'invalid qualified CCRD lifecycle resource')
        payload['page_count'] = True
        self.assert_invalid(payload, path, 'incomplete CCRD OCR export retention manifest')


if __name__ == '__main__':
    unittest.main()
