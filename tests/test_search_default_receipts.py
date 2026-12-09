"""A build-default receipt observes only the exact configured variable."""
from io import BytesIO
import json
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import requests
from urllib3.response import HTTPResponse

from scripts import search_default_receipts as defaults

G = "a" * 64
VARIABLE_URL = "https://api.github.com/repos/vomebook/search/actions/variables/SEARCH_DATA_GENERATION"
VARIABLE_BODY = json.dumps({"name": defaults.VARIABLE, "value": G}).encode()


class DefaultReceiptTests(unittest.TestCase):
    def test_pages_requires_successful_exact_variable_response(self):
        response = Mock()
        response.json.return_value = {"name": defaults.VARIABLE, "value": G}
        session = Mock()
        session.get.return_value = response
        result = json.loads(defaults.observe_pages(G, session=session, timestamp="2026-01-01T00:00:00Z"))
        self.assertEqual(result["site"], "pages")
        self.assertEqual(result["generation"], G)
        response.raise_for_status.assert_called_once()
        session.get.assert_called_once_with(VARIABLE_URL, timeout=20)
        response.json.return_value = {"name": defaults.VARIABLE, "value": "b" * 64}
        with self.assertRaisesRegex(ValueError, "does not match"):
            defaults.observe_pages(G, session=session)
        response.json.return_value = {}
        with self.assertRaisesRegex(ValueError, "invalid Pages"):
            defaults.observe_pages(G, session=session)

    def test_space_requires_explicit_matching_variable(self):
        api = Mock()
        api.get_space_variables.return_value = {defaults.VARIABLE: SimpleNamespace(value=G)}
        result = json.loads(defaults.observe_space(G, api=api, timestamp="2026-01-01T00:00:00Z"))
        self.assertEqual(result["site"], "space")
        self.assertEqual(result["generation"], G)
        api.get_space_variables.assert_called_once_with(defaults.SPACE)
        api.get_space_variables.return_value = {}
        with self.assertRaisesRegex(ValueError, "missing"):
            defaults.observe_space(G, api=api)
        api.get_space_variables.return_value = {defaults.VARIABLE: SimpleNamespace(value="b" * 64)}
        with self.assertRaisesRegex(ValueError, "does not match"):
            defaults.observe_space(G, api=api)

    def test_invalid_site_generation_or_timestamp_is_not_a_receipt(self):
        with self.assertRaises(ValueError):
            defaults.from_observation("bad", G, G)
        with self.assertRaises(ValueError):
            defaults.from_observation("pages", G, "bad")
        with self.assertRaises(ValueError):
            defaults.from_observation("space", G, G, timestamp="x" * 65)


class StandalonePagesReceiptTests(unittest.TestCase):
    def setUp(self):
        self.session = self.enterContext(requests.Session())
        self.session.trust_env = False
        self.send = self.enterContext(patch.object(requests.adapters.HTTPAdapter, "send", autospec=True))

    def reply(self, body=VARIABLE_BODY, *, status=200, headers=None):
        raw = HTTPResponse(body=BytesIO(body), status=status, headers=headers, preload_content=False)
        self.send.reset_mock()
        self.send.side_effect = lambda adapter, request, **_: adapter.build_response(request, raw)
        return raw

    def observe(self, **kwargs):
        return defaults.observe_pages(G, session=self.session, standalone=True, **kwargs)

    def test_exact_streamed_request_uses_supplied_session_without_mutating_it(self):
        self.reply()
        self.session.headers["Accept-Encoding"] = "gzip"
        timestamp = "2026-01-01T00:00:00Z"
        with patch.object(self.session, "get", wraps=self.session.get) as get:
            self.assertEqual(self.observe(timestamp=timestamp),
                             defaults.from_observation("pages", G, G, timestamp=timestamp))
        get.assert_called_once()
        self.assertIs(get.call_args.kwargs["allow_redirects"], False)
        self.send.assert_called_once()
        request = self.send.call_args.args[1]
        self.assertEqual((request.method, request.url), ("GET", VARIABLE_URL))
        self.assertIs(self.send.call_args.kwargs["stream"], True)
        self.assertEqual(self.send.call_args.kwargs["timeout"], 20)
        self.assertEqual(request.headers["Accept-Encoding"], "identity")
        self.assertEqual(self.session.headers["Accept-Encoding"], "gzip")
        self.assertEqual(self.session.hooks["response"], [])

    def test_requires_an_explicit_session_with_environment_disabled(self):
        with self.assertRaises(TypeError):
            defaults.observe_pages(G, standalone=True)
        with self.assertRaisesRegex(ValueError, "requires a supplied session"):
            defaults.observe_pages(G, session=None, standalone=True)
        self.session.trust_env = True
        with self.assertRaisesRegex(ValueError, "must disable trust_env"):
            self.observe()
        self.send.assert_not_called()

    def test_requires_the_exact_variable_name_and_generation(self):
        for body, message in (([], "invalid Pages variable"),
                              ({"name": defaults.VARIABLE.lower(), "value": G}, "invalid Pages variable"),
                              ({"name": defaults.VARIABLE}, "invalid search generation"),
                              ({"name": defaults.VARIABLE, "value": "b" * 64}, "does not match")):
            with self.subTest(body=body):
                self.reply(json.dumps(body).encode())
                with self.assertRaisesRegex(ValueError, message):
                    self.observe()
                self.send.assert_called_once()

    def test_rejects_paginated_variable_instead_of_following_next(self):
        self.reply(headers={"Link": f'<{VARIABLE_URL}?page=2>; rel="next"'})
        with self.assertRaisesRegex(ValueError, "incomplete Pages variable response"):
            self.observe()
        self.send.assert_called_once()

    def test_rejects_non_200_or_encoded_responses_without_reading_the_body(self):
        for status, headers in ((302, {"Location": VARIABLE_URL + "?redirected"}),
                                (206, {}), (404, {}), (200, {"Content-Encoding": "gzip"})):
            with self.subTest(status=status):
                raw = self.reply(status=status, headers=headers)
                if status == 200:
                    with self.assertRaisesRegex(ValueError, "unexpected encoding"):
                        self.observe()
                else:
                    with self.assertRaisesRegex(RuntimeError, f"Pages metadata HTTP {status}"):
                        self.observe()
                self.send.assert_called_once()
                self.assertEqual(raw.tell(), 0)
                self.assertTrue(raw.closed)

    def test_rejects_truncated_http_body_even_if_its_json_would_match(self):
        self.reply(headers={"Content-Length": str(len(VARIABLE_BODY) + 1)})
        with self.assertRaises(requests.exceptions.ChunkedEncodingError):
            self.observe()
        self.send.assert_called_once()

    def test_enforces_shared_size_cap_while_streaming(self):
        cap = 2 * 1024 * 1024
        body_at_cap = VARIABLE_BODY.ljust(cap, b" ")
        self.reply(body_at_cap)
        self.assertEqual(json.loads(self.observe())["generation"], G)
        raw = self.reply(body_at_cap + b" " * (128 * 1024))
        with self.assertRaisesRegex(ValueError, "oversized Pages metadata"):
            self.observe()
        self.send.assert_called_once()
        self.assertLessEqual(raw.tell(), cap + 65536)
        self.assertTrue(raw.closed)


if __name__ == "__main__":
    unittest.main()
