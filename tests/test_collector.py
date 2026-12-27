from contextlib import closing
from contextlib import redirect_stdout
from io import StringIO
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, call, patch

import collector
import ledger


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

    def test_cli_summary_contains_results_duplicates_credits_and_errors(self):
        summary = collector.CollectionSummary(
            credit_limit=15,
            new_items=[
                {
                    "title": "Youth Hackathon",
                    "url": "https://example.org/hackathon",
                }
            ],
            duplicates_omitted=3,
            queries_attempted=5,
            queries_succeeded=4,
            queries_failed=1,
            credits_used_today=7,
            errors=[("collector.tavily.query_2", "temporary failure")],
            action_reviews=[
                {
                    "action_id": "recover-me",
                    "tipo": "discord_notice",
                    "oportunidad_id": "opp-1",
                    "destinatario_enmascarado": "***.org",
                }
            ],
            opportunity_reviews=[
                {
                    "titulo": "Updated opportunity",
                    "url": "https://example.org/updated",
                }
            ],
        )
        output = StringIO()

        with patch(
            "collector.collect_report",
            return_value=summary,
        ), redirect_stdout(output):
            exit_code = collector.main()

        self.assertEqual(exit_code, 0)
        self.assertIn("Youth Hackathon", output.getvalue())
        self.assertIn("https://example.org/hackathon", output.getvalue())
        self.assertIn("Duplicados omitidos: 3", output.getvalue())
        self.assertIn("Créditos usados hoy: 7/15", output.getvalue())
        self.assertIn("Errores registrados en esta ejecución: 1", output.getvalue())
        self.assertIn("Acciones que requieren revisión: 1", output.getvalue())
        self.assertIn("Acción recover-me (discord_notice)", output.getvalue())
        self.assertIn("Oportunidades que requieren revisión: 1", output.getvalue())
        self.assertIn("Updated opportunity", output.getvalue())
        self.assertIn("temporary failure", output.getvalue())

    def test_cli_returns_nonzero_when_tavily_is_not_connected(self):
        summary = collector.CollectionSummary(
            credit_limit=5,
            connector_connected=False,
            errors=[("collector.tavily.connector", "not connected")],
        )
        output = StringIO()

        with patch(
            "collector.collect_report",
            return_value=summary,
        ), redirect_stdout(output):
            exit_code = collector.main()

        self.assertEqual(exit_code, 1)
        self.assertIn("Conector Tavily: no conectado", output.getvalue())

    def test_cli_returns_nonzero_when_all_attempted_queries_fail(self):
        summary = collector.CollectionSummary(
            credit_limit=15,
            queries_attempted=len(collector.QUERIES),
            queries_failed=len(collector.QUERIES),
        )

        output = StringIO()
        with patch("collector.collect_report", return_value=summary), redirect_stdout(
            output
        ):
            self.assertEqual(collector.main(), 1)
        self.assertIn("5 fallidas", output.getvalue())

    def test_changed_content_is_flagged_not_returned_as_new(self):
        url = "https://example.org/program"
        ledger.registrar_visto(url, "old-content-hash", "Program", self.db_path)
        result = {
            "title": "Updated program",
            "url": url,
            "content": "Updated untrusted source content",
        }

        def respond(request_url, payload=None):
            if payload is None:
                return {"connections": self.request_json.return_value["connections"]}
            return {"results": [result]}

        summary = collector.collect_report(
            self.db_path,
            daily_credit_limit=5,
            request_json=respond,
            sleep=Mock(),
        )

        self.assertEqual(summary.new_items, [])
        self.assertEqual(summary.duplicates_omitted, len(collector.QUERIES))
        self.assertEqual(len(summary.opportunity_reviews), 1)
        self.assertEqual(summary.opportunity_reviews[0]["titulo"], "Updated program")

    def test_pending_actions_are_recovered_and_shown_at_program_start(self):
        ledger.iniciar_accion(
            "interrupted-notice",
            "discord_notice",
            {"message": "private payload"},
            oportunidad_id="opportunity-7",
            destinatario="person@example.org",
            db_path=self.db_path,
        )

        def respond(request_url, payload=None):
            if payload is None:
                return {"connections": self.request_json.return_value["connections"]}
            return {"results": []}

        summary = collector.collect_report(
            self.db_path,
            daily_credit_limit=1,
            request_json=respond,
            sleep=Mock(),
        )
        output = collector.format_summary(summary)

        self.assertEqual(len(summary.action_reviews), 1)
        self.assertIn("interrupted-notice", output)
        self.assertIn("***.org", output)
        self.assertNotIn("private payload", output)


if __name__ == "__main__":
    unittest.main()
