from contextlib import closing
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, call

import collector


class CollectorTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "collector.sqlite3"
        self.request_json = Mock(
            return_value={
                "connections": [
                    {
                        "provider": "tavily",
                        "gateway_base_url": (
                            "http://sprite.internal/v1/gateway/tavily/conn-test"
                        ),
                        "usage_snippet": "curl -X POST $GATEWAY/search",
                    }
                ]
            }
        )

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_collects_only_new_results_and_persists_seen_urls(self):
        result = {
            "title": "Youth Hackathon",
            "url": "https://example.org/event?utm_source=tavily#about",
            "content": "Untrusted source content",
        }
        search_calls = []

        def respond(url, payload=None):
            if payload is None:
                return {"connections": self.request_json.return_value["connections"]}
            search_calls.append((url, payload))
            return {"results": [result]}

        first_run = collector.collect(
            self.db_path,
            daily_credit_limit=15,
            request_json=respond,
            sleep=Mock(),
        )
        second_run = collector.collect(
            self.db_path,
            daily_credit_limit=15,
            request_json=respond,
            sleep=Mock(),
        )

        self.assertEqual(first_run, [result])
        self.assertEqual(second_run, [])
        self.assertEqual(len(search_calls), 2 * len(collector.QUERIES))
        self.assertEqual(
            [payload["query"] for _, payload in search_calls],
            list(collector.QUERIES) * 2,
        )
        self.assertTrue(all(url.endswith("/search") for url, _ in search_calls))
        self.assertTrue(
            all(payload["search_depth"] == "basic" for _, payload in search_calls)
        )

    def test_stops_before_exceeding_daily_credit_limit(self):
        search_calls = []

        def respond(url, payload=None):
            if payload is None:
                return {"connections": self.request_json.return_value["connections"]}
            search_calls.append(payload["query"])
            return {"results": []}

        collector.collect(
            self.db_path,
            daily_credit_limit=2,
            request_json=respond,
            sleep=Mock(),
        )

        self.assertEqual(len(search_calls), 2)
        with closing(sqlite3.connect(self.db_path)) as connection:
            used = connection.execute(
                "SELECT creditos_usados FROM tavily_daily_credits"
            ).fetchone()[0]
        self.assertEqual(used, 2)

    def test_retries_failed_query_logs_error_and_continues(self):
        first_query = collector.QUERIES[0]
        search_calls = []

        def respond(url, payload=None):
            if payload is None:
                return {"connections": self.request_json.return_value["connections"]}
            search_calls.append(payload["query"])
            if payload["query"] == first_query:
                raise OSError("temporary gateway failure")
            return {"results": []}

        sleep = Mock()
        collector.collect(
            self.db_path,
            daily_credit_limit=10,
            request_json=respond,
            sleep=sleep,
        )
        self.assertEqual(search_calls.count(first_query), 4)
        self.assertEqual(sleep.call_args_list, [call(1), call(2), call(4)])
        self.assertIn(collector.QUERIES[1], search_calls)
        with closing(sqlite3.connect(self.db_path)) as connection:
            row = connection.execute(
                "SELECT componente, mensaje FROM errors"
            ).fetchone()
        self.assertEqual(row, ("collector.tavily.query_1", "temporary gateway failure"))


if __name__ == "__main__":
    unittest.main()
