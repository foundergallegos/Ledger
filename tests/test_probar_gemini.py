from unittest import TestCase
from contextlib import redirect_stdout
from io import StringIO
from unittest.mock import patch

import probar_gemini


class ProbeGeminiTests(TestCase):
    def test_discovers_mock_gateway_and_sends_one_request_without_credentials(self):
        gateway_calls = []
        generate_calls = []

        def request_json(url, payload=None):
            gateway_calls.append((url, payload))
            return {
                "connections": [
                    {
                        "provider": "google_gemini",
                        "gateway_base_url": (
                            "http://sprite.internal/v1/gateway/google_gemini/conn"
                        ),
                        "usage_snippet": (
                            "curl -X POST "
                            "$GATEWAY/v1beta/models/gemini-2.0-flash:generateContent"
                        ),
                    }
                ]
            }

        class MockResponse:
            status = 200

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return None

            def getcode(self):
                return self.status

            def read(self):
                return (
                    b'{"candidates":[{"content":{"parts":[{"text":"ok"}]}}]}'
                )

        def open_url(request, timeout):
            generate_calls.append(request)
            self.assertEqual(timeout, 30)
            return MockResponse()

        status, text = probar_gemini.probe(
            "models/gemini-3.5-flash-lite",
            request_json=request_json,
            open_url=open_url,
        )

        self.assertEqual(status, 200)
        self.assertEqual(text, "ok")
        self.assertEqual(len(gateway_calls), 1)
        self.assertEqual(gateway_calls[0][0], probar_gemini.collector.GATEWAY_LIST_URL)
        self.assertEqual(len(generate_calls), 1)
        request = generate_calls[0]
        self.assertTrue(
            request.full_url.endswith(
                "/v1beta/models/gemini-3.5-flash-lite:generateContent"
            )
        )
        self.assertNotIn("Authorization", request.headers)
        self.assertEqual(
            request.data,
            b'{"contents": [{"role": "user", "parts": [{"text": "Responde solo: ok"}]}]}',
        )

    def test_cli_prints_http_status_and_truncates_text_to_200_characters(self):
        output = StringIO()
        with patch(
            "probar_gemini.probe",
            return_value=(200, "x" * 250),
        ), redirect_stdout(output):
            self.assertEqual(
                probar_gemini.main(["models/gemini-3.5-flash-lite"]),
                0,
            )
        self.assertEqual(output.getvalue(), "HTTP 200: " + ("x" * 200) + "\n")


if __name__ == "__main__":
    import unittest

    unittest.main()
