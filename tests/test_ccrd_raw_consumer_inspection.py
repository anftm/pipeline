"""Strict raw readback fixtures for the candidate Space API, without HTTP."""
import hashlib
import json
import unittest
from unittest.mock import Mock, call, patch

from scripts import ccrd_consumer_inspection as check

GEN = 'ccrd-four-' + 'a' * 64
RAW = 'b' * 64
INDEX = 'c' * 64
METADATA = 'd' * 64
OCR = 'e' * 64
BASE_SOURCES = ['CCRD', 'CW', 'PLA', 'RMRB']
# The Space uses the repository slug, falling back to OCR:<owner>-<repo> on collision.
ALIASES = ('Test', 'OCR:other-CCRD')
TEXT = '源文本\r\n'.encode()
CW0 = {'bytes': len(TEXT), 'sha256': hashlib.sha256(TEXT).hexdigest()}
EXPECTED = {'expected_generation': GEN, 'expected_raw_activation_sha256': RAW,
            'expected_index_manifest_sha256': INDEX, 'expected_base_metadata_sha256': METADATA,
            'expected_text': CW0}
OCR_EXPECTED = {'expected_ocr_generation': OCR, 'expected_ocr_aliases': ALIASES}
STATUS_CALL = call(check.BASE + '/api/index-status', check.MAX_STATUS_BYTES)
SOURCES_CALL = call(check.BASE + '/api/sources', check.MAX_STATUS_BYTES)
DOWNLOAD_CALL = call(check.BASE + '/api/download/CW:0', check.MAX_TEXT_BYTES)


def wire(value):
    return json.dumps(value, ensure_ascii=False).encode()


def report(ocr=None, aliases=()):
    loaded = sorted([*BASE_SOURCES, *aliases])
    return {'ready': True, 'state': 'ready', 'loaded_sources': loaded, 'building_sources': [],
            'versions': dict.fromkeys(loaded, 'fixture-tokenizer'), 'ocr_release': ocr,
            'bucket': {'state': 'ready', 'source': 'space-activation', 'generation': GEN,
                       'raw_activation_sha256': RAW, 'index_manifest_sha256': INDEX,
                       'base_metadata_sha256': METADATA, 'sources': list(BASE_SOURCES),
                       'pointer_error': None}}


def catalog():
    return [{'slug': slug, 'name': slug, 'count': 3} for slug in BASE_SOURCES] + [
        {'slug': 'Test', 'name': 'Test', 'count': 7},
        {'slug': 'OCR:other-CCRD', 'name': 'CCRD', 'count': 2},
    ]


class RawConsumerInspectionTests(unittest.TestCase):
    def observe_raw(self, get, **overrides):
        return check.observe_raw(get=get, **{**EXPECTED, **overrides})

    def reject_status(self, status, message=None, **overrides):
        get = Mock(return_value=status)
        with self.assertRaisesRegex(ValueError, message or 'CCRD consumer'):
            self.observe_raw(get, **overrides)
        self.assertEqual(get.call_args_list, [STATUS_CALL])

    def test_explicit_no_ocr_and_exact_cw0_bracket(self):
        after = report()
        after['loaded_sources'].reverse()
        after['bucket']['sources'].reverse()
        get = Mock(side_effect=[wire(report()), TEXT, wire(after)])
        proof = self.observe_raw(get)
        self.assertEqual(get.call_args_list, [STATUS_CALL, DOWNLOAD_CALL, STATUS_CALL])
        self.assertEqual(proof, {
            'version': 1, 'kind': 'ccrd-raw-consumer-observation', 'source': 'space-activation',
            'generation': GEN, 'raw_activation_sha256': RAW, 'index_manifest_sha256': INDEX,
            'base_metadata_sha256': METADATA, 'base_sources': BASE_SOURCES, 'loaded_sources': BASE_SOURCES,
            'ocr_generation': None, 'ocr_aliases': [], 'cw0': CW0,
            'status_observed_twice': True, 'cw0_bytes_verified': True,
            'scope': 'raw activation status and CW:0 download only; other document bytes and future state not verified',
        })
        self.assertEqual(json.loads(wire(proof)), proof)

    def test_index_ready_impostor_can_pass_legacy_but_not_raw(self):
        value = report()
        # Legacy prepare_fulltext_index also reports ready and "space-activation".
        del value['bucket']['raw_activation_sha256']
        del value['bucket']['index_manifest_sha256']
        status = wire(value)
        self.assertTrue(check.observe(GEN, CW0, get=Mock(side_effect=[status, TEXT, status]))['cw0_bytes_verified'])
        self.reject_status(status, 'raw_activation_sha256')

    def test_same_index_and_text_do_not_approve_a_different_raw_activation(self):
        value = report()
        value['bucket']['raw_activation_sha256'] = 'f' * 64
        self.reject_status(wire(value), 'raw_activation_sha256')

    def test_required_fields_cannot_be_absent(self):
        for in_bucket, fields in (
            (False, ('ready', 'state', 'loaded_sources', 'building_sources', 'bucket', 'ocr_release')),
            (True, tuple(report()['bucket'])),
        ):
            for field in fields:
                with self.subTest(in_bucket=in_bucket, field=field):
                    value = report()
                    del (value['bucket'] if in_bucket else value)[field]
                    self.reject_status(wire(value))

    def test_status_types_readiness_and_exact_source_sets(self):
        for changes in ({'ready': 1}, {'state': 'building'}, {'building_sources': False},
                        {'building_sources': ['CW']}, {'loaded_sources': BASE_SOURCES + ['CW']},
                        {'loaded_sources': [*BASE_SOURCES[:-1], True]}, {'bucket': []}):
            with self.subTest(changes=changes):
                self.reject_status(wire({**report(), **changes}))
        for changes in ({'state': 'building'}, {'source': 'last-known-good'}, {'pointer_error': False},
                        {'sources': BASE_SOURCES[:-1]}, {'sources': BASE_SOURCES + ['CW']},
                        {'sources': BASE_SOURCES + ['OCR:unapproved']}, {'base_metadata_sha256': False}):
            with self.subTest(changes=changes):
                value = report()
                value['bucket'].update(changes)
                self.reject_status(wire(value))

    def test_post_download_status_must_match_every_pinned_identity(self):
        for field, changed in (('generation', 'ccrd-four-' + 'f' * 64), ('raw_activation_sha256', 'f' * 64),
                               ('index_manifest_sha256', 'f' * 64), ('base_metadata_sha256', 'f' * 64)):
            with self.subTest(field=field):
                after = report()
                after['bucket'][field] = changed
                get = Mock(side_effect=[wire(report()), TEXT, wire(after)])
                with self.assertRaisesRegex(ValueError, field):
                    self.observe_raw(get)
                self.assertEqual(get.call_args_list, [STATUS_CALL, DOWNLOAD_CALL, STATUS_CALL])
        # A valid raw status followed by the same identity with unapproved OCR is drift too.
        get = Mock(side_effect=[wire(report()), TEXT, wire(report(OCR, ALIASES))])
        with self.assertRaisesRegex(ValueError, 'OCR generation'):
            self.observe_raw(get)
        self.assertEqual(get.call_args_list, [STATUS_CALL, DOWNLOAD_CALL, STATUS_CALL])

    def test_exact_bytes_not_decoded_or_normalized(self):
        for text in (TEXT.replace(b'\r\n', b'\n'), TEXT[:-1] + b'!'):
            with self.subTest(text=text):
                get = Mock(side_effect=[wire(report()), text])
                with self.assertRaisesRegex(ValueError, 'CW:0 bytes differ'):
                    self.observe_raw(get)
                self.assertEqual(get.call_args_list, [STATUS_CALL, DOWNLOAD_CALL])
        get = Mock(side_effect=[wire(report()), TEXT])
        with self.assertRaisesRegex(ValueError, 'CW:0 bytes differ'):
            self.observe_raw(get, expected_text={**CW0, 'bytes': len(TEXT) - 1})

    def test_approved_ocr_aliases_are_separate_from_base_indexes(self):
        status = wire(report(OCR, ALIASES))
        get = Mock(side_effect=[status, wire(catalog()), TEXT, wire(catalog()[::-1]), status])
        proof = self.observe_raw(get, **OCR_EXPECTED)
        self.assertEqual(get.call_args_list, [STATUS_CALL, SOURCES_CALL, DOWNLOAD_CALL, SOURCES_CALL, STATUS_CALL])
        self.assertEqual(proof['ocr_generation'], OCR)
        self.assertEqual(proof['ocr_aliases'], sorted(ALIASES))
        self.assertEqual(proof['base_sources'], BASE_SOURCES)
        self.assertEqual(proof['loaded_sources'], sorted([*BASE_SOURCES, *ALIASES]))

    def test_unapproved_or_missing_ocr_and_unknown_aliases_fail_closed(self):
        self.reject_status(wire(report(OCR, ALIASES)), 'OCR generation')
        self.reject_status(wire(report()), 'OCR generation', **OCR_EXPECTED)
        self.reject_status(wire(report('f' * 64, ALIASES)), 'OCR generation', **OCR_EXPECTED)
        self.reject_status(wire(report(False)), 'OCR generation')
        self.reject_status(wire(report(None, ALIASES)), 'loaded sources')
        for aliases in ((), ('Test',), (ALIASES[0], ALIASES[0]), (*ALIASES, 'unreviewed-repo')):
            with self.subTest(aliases=aliases):
                self.reject_status(wire(report(OCR, aliases)), 'loaded sources', **OCR_EXPECTED)
        value = report(OCR, ALIASES)
        value['bucket']['sources'].append(ALIASES[0])
        self.reject_status(wire(value), **OCR_EXPECTED)

    def test_ocr_source_catalog_must_match_exact_scope_and_remain_stable(self):
        status = wire(report(OCR, ALIASES))
        invalid_catalogs = ({'sources': catalog()}, catalog()[:-1], catalog()[:-1] + [catalog()[0]],
                            catalog()[:-1] + [{'slug': 'unreviewed-repo', 'name': 'CCRD', 'count': 1}])
        for rows in (*invalid_catalogs, *(catalog()[:-1] + [{**catalog()[-1], 'count': count}]
                                          for count in (False, True, 1.0, 0, -1))):
            with self.subTest(rows=rows):
                get = Mock(side_effect=[status, wire(rows)])
                with self.assertRaisesRegex(ValueError, 'source catalog'):
                    self.observe_raw(get, **OCR_EXPECTED)
                self.assertEqual(get.call_args_list, [STATUS_CALL, SOURCES_CALL])
        after = catalog()
        after[-1]['count'] += 1
        get = Mock(side_effect=[status, wire(catalog()), TEXT, wire(after), status])
        with self.assertRaisesRegex(ValueError, 'catalog changed'):
            self.observe_raw(get, **OCR_EXPECTED)
        status_after = wire(report(OCR, (ALIASES[0], 'different-repo')))
        get = Mock(side_effect=[status, wire(catalog()), TEXT, wire(catalog()), status_after])
        with self.assertRaisesRegex(ValueError, 'loaded sources'):
            self.observe_raw(get, **OCR_EXPECTED)
        self.assertEqual(get.call_args_list, [STATUS_CALL, SOURCES_CALL, DOWNLOAD_CALL, SOURCES_CALL, STATUS_CALL])

    def test_strict_bounded_json_and_raw_bytes(self):
        status = wire(report())
        for invalid in (
            status.replace(b'"ready": true', br'"ready": false, "\u0072eady": true', 1),
            status.replace(b'"pointer_error": null', b'"pointer_error": null, "pointer_error": null'),
            status.replace(b'"ocr_release": null', b'"ocr_release": NaN'),
            status.decode().encode('utf-16'), b'{', b'[]', b'\xff',
            b' ' * check.MAX_STATUS_BYTES + status, b'', bytearray(status),
        ):
            with self.subTest(label=invalid[:40]):
                self.reject_status(invalid)
        rows = wire(catalog()).replace(b'"count": 3', b'"count": 3, "count": 3', 1)
        for response in (rows, b' ' * check.MAX_STATUS_BYTES + wire(catalog())):
            get = Mock(side_effect=[wire(report(OCR, ALIASES)), response])
            with self.assertRaisesRegex(ValueError, '/api/sources'):
                self.observe_raw(get, **OCR_EXPECTED)
        with patch.object(check, 'MAX_TEXT_BYTES', len(TEXT)):
            for download in (TEXT + b'!', bytearray(TEXT)):
                get = Mock(side_effect=[status, download])
                with self.assertRaisesRegex(ValueError, 'CW:0 response bytes or size'):
                    self.observe_raw(get)

    def test_expected_identities_must_be_well_formed_before_read(self):
        variants = (
            {'expected_generation': ''}, {'expected_generation': True},
            {'expected_raw_activation_sha256': None}, {'expected_index_manifest_sha256': INDEX.upper()},
            {'expected_base_metadata_sha256': METADATA + '\n'},
            {'expected_text': {**CW0, 'sha256': False}},
            *({'expected_text': {**CW0, 'bytes': n}} for n in (True, 1.0, 0, -1, check.MAX_TEXT_BYTES + 1)),
            {'expected_ocr_generation': True}, {'expected_ocr_generation': OCR},
            {'expected_ocr_aliases': ALIASES}, {**OCR_EXPECTED, 'expected_ocr_aliases': ('CW',)},
            {**OCR_EXPECTED, 'expected_ocr_aliases': ('Test', 'Test')},
            {**OCR_EXPECTED, 'expected_ocr_aliases': 'Test'},
        )
        for overrides in variants:
            with self.subTest(overrides=overrides):
                get = Mock()
                with self.assertRaisesRegex(ValueError, 'expected CCRD'):
                    self.observe_raw(get, **overrides)
                get.assert_not_called()

    def test_errors_do_not_echo_server_supplied_content(self):
        marker = 'unexpected-server-content-' * 1000
        value = report()
        value['bucket']['pointer_error'] = {'detail': marker}
        with self.assertRaises(ValueError) as status_error:
            self.observe_raw(Mock(return_value=wire(value)))
        with self.assertRaises(RuntimeError) as http_error:
            self.observe_raw(Mock(side_effect=OSError(marker)))
        for error in (status_error.exception, http_error.exception):
            self.assertNotIn(marker[:40], str(error))
            self.assertLess(len(str(error)), 160)
            self.assertIsNone(error.__cause__)


if __name__ == '__main__':
    unittest.main()
