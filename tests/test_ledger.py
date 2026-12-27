from contextlib import closing
from datetime import datetime, timedelta, timezone
import hashlib
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

import ledger


class LedgerTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "test.sqlite3"

    def tearDown(self):
        self.temp_dir.cleanup()

    def _store_approved_facts(self, url, read_at=None, deadline=None):
        source_text = "Official opportunity details"
        source_hash = hashlib.sha256(source_text.encode("utf-8")).hexdigest()
        read_at = read_at or datetime.now(timezone.utc)
        ledger.registrar_observacion(
            url, source_hash, "Program", self.db_path
        )
        proposal_ids = ledger.registrar_propuestas_hechos(
            url,
            {
                "fecha_limite": deadline
                or (datetime.now(timezone.utc).date() + timedelta(days=30)).isoformat(),
                "estado": "abierta",
                "requisitos": "Students aged 16-24",
            },
            None,
            source_hash,
            url,
            read_at.isoformat(),
            self.db_path,
        )
        for proposal_id in proposal_ids:
            ledger.decidir_propuesta_hecho(
                proposal_id,
                "aprobada",
                "human-reviewer",
                self.db_path,
            )
        return source_hash

    def test_seen_item_duplicate_is_rejected_after_url_normalization(self):
        self.assertTrue(
            ledger.registrar_visto(
                "https://Example.com/opportunity?utm_source=newsletter&id=7#details",
                "content-hash",
                "Opportunity",
                self.db_path,
            )
        )

        duplicate_url = "https://example.com/opportunity?id=7&utm_campaign=mail"
        self.assertTrue(ledger.ya_visto(duplicate_url, db_path=self.db_path))
        self.assertFalse(
            ledger.registrar_visto(
                duplicate_url,
                "different-content",
                "Duplicate",
                self.db_path,
            )
        )
        self.assertFalse(
            ledger.registrar_visto(
                "https://example.com/another-url",
                "content-hash",
                "Same content",
                self.db_path,
            )
        )

    def test_action_registration_is_idempotent_and_rejects_conflicts(self):
        action = ("discord-message-1", "discord_notice", "payload-hash", "pending")
        self.assertTrue(ledger.registrar_accion(*action, db_path=self.db_path))
        self.assertFalse(ledger.registrar_accion(*action, db_path=self.db_path))

        with self.assertRaisesRegex(ValueError, "datos distintos"):
            ledger.registrar_accion(
                action[0],
                action[1],
                "changed-payload",
                action[3],
                self.db_path,
            )

        with closing(sqlite3.connect(self.db_path)) as connection:
            count = connection.execute("SELECT COUNT(*) FROM actions").fetchone()[0]
        self.assertEqual(count, 1)

    def test_error_is_persisted(self):
        ledger.error("search", "provider unavailable", self.db_path)

        with closing(sqlite3.connect(self.db_path)) as connection:
            row = connection.execute(
                "SELECT componente, mensaje FROM errors"
            ).fetchone()
        self.assertEqual(row, ("search", "provider unavailable"))

    def test_crashed_action_is_recovered_without_reexecution_or_payload_storage(self):
        secret = "private-action-payload-7cf21"
        payload = {"message": secret, "recipient": "person@example.org"}
        called_with = []

        def simulate_crash(action_payload):
            called_with.append(action_payload)
            raise SystemExit("simulated process crash")

        with self.assertRaises(SystemExit):
            ledger.ejecutar_accion(
                "action-crash",
                "discord_notice",
                payload,
                simulate_crash,
                destinatario="person@example.org",
                db_path=self.db_path,
            )

        recovered = ledger.recuperar_acciones_pendientes(self.db_path)
        self.assertEqual(len(recovered), 1)
        self.assertEqual(recovered[0]["action_id"], "action-crash")
        self.assertEqual(recovered[0]["destinatario_enmascarado"], "***.org")
        self.assertFalse(
            ledger.ejecutar_accion(
                "action-crash",
                "discord_notice",
                payload,
                simulate_crash,
                destinatario="person@example.org",
                db_path=self.db_path,
            )
        )
        self.assertEqual(called_with, [payload])

        with closing(sqlite3.connect(self.db_path)) as connection:
            action_row = connection.execute(
                """
                SELECT estado, completed_at, payload_hash, recipient_masked
                FROM actions WHERE id = ?
                """,
                ("action-crash",),
            ).fetchone()
            schema_columns = {
                row[1] for row in connection.execute("PRAGMA table_info(actions)")
            }
            stored_values = []
            tables = connection.execute(
                """
                SELECT name FROM sqlite_master
                WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
                """
            ).fetchall()
            for (table_name,) in tables:
                columns = connection.execute(
                    f'PRAGMA table_info("{table_name}")'
                ).fetchall()
                column_names = ", ".join(
                    f'"{column[1]}"' for column in columns
                )
                stored_values.extend(
                    connection.execute(
                        f'SELECT {column_names} FROM "{table_name}"'
                    ).fetchall()
                )
        self.assertEqual(action_row[0], "requiere_revision")
        self.assertIsNone(action_row[1])
        expected_hash = hashlib.sha256(
            json.dumps(
                payload,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        self.assertEqual(action_row[2], expected_hash)
        self.assertEqual(action_row[3], "***.org")
        self.assertNotIn("payload", schema_columns)
        self.assertNotIn(secret, repr(stored_values))

    def test_successful_action_is_completed_and_duplicate_is_not_executed(self):
        calls = []

        def execute(payload):
            calls.append(payload)

        payload = {"body": "safe message"}

        self.assertTrue(
            ledger.ejecutar_accion(
                "action-success",
                "discord_notice",
                payload,
                execute,
                db_path=self.db_path,
            )
        )
        self.assertFalse(
            ledger.ejecutar_accion(
                "action-success",
                "discord_notice",
                payload,
                execute,
                db_path=self.db_path,
            )
        )
        self.assertEqual(calls, [payload])

        with closing(sqlite3.connect(self.db_path)) as connection:
            row = connection.execute(
                "SELECT estado, completed_at FROM actions WHERE id = ?",
                ("action-success",),
            ).fetchone()
        self.assertEqual(row[0], "completada")
        self.assertIsNotNone(row[1])

    def test_payload_is_not_logged_when_action_callback_raises_with_payload(self):
        secret = "sensitive-webhook-body"

        def fail(payload):
            raise RuntimeError(secret)

        with self.assertRaises(ledger.ActionExecutionError) as raised:
            ledger.ejecutar_accion(
                "action-error",
                "discord_notice",
                {"body": secret},
                fail,
                db_path=self.db_path,
            )

        self.assertNotIn(secret, str(raised.exception))
        with closing(sqlite3.connect(self.db_path)) as connection:
            error_message = connection.execute(
                "SELECT mensaje FROM errors WHERE componente = 'actions'"
            ).fetchone()[0]
        self.assertNotIn(secret, error_message)

    def test_changed_opportunity_content_is_appended_and_flagged_for_review(self):
        url = "https://example.org/program"
        self.assertEqual(
            ledger.registrar_observacion(url, "hash-old", "Program", self.db_path),
            "nueva",
        )
        self.assertEqual(
            ledger.registrar_observacion(url, "hash-new", "Updated program", self.db_path),
            "requiere_revision",
        )
        self.assertEqual(
            ledger.registrar_observacion(
                url, "hash-new", "Updated program", self.db_path
            ),
            "duplicada",
        )

        with closing(sqlite3.connect(self.db_path)) as connection:
            current = connection.execute(
                """
                SELECT hash_contenido, estado
                FROM opportunity_state WHERE url_normalizada = ?
                """,
                (url,),
            ).fetchone()
            history = connection.execute(
                """
                SELECT hash_contenido FROM item_observations
                WHERE url_normalizada = ? ORDER BY id
                """,
                (url,),
            ).fetchall()
        self.assertEqual(current, ("hash-new", "requiere_revision"))
        self.assertEqual(history, [("hash-old",), ("hash-new",)])
        self.assertEqual(
            ledger.oportunidades_requieren_revision(self.db_path)[0]["titulo"],
            "Updated program",
        )

    def test_fresh_approved_facts_are_current_and_open(self):
        url = "https://example.org/fresh"
        source_hash = self._store_approved_facts(url)

        verdict = ledger.verificar_vigencia(url, db_path=self.db_path)

        self.assertTrue(verdict["es_vigente"])
        self.assertTrue(verdict["es_abierta"])
        facts = ledger.hechos_oportunidad(url, self.db_path)
        self.assertEqual(facts["estado"]["valor"], "abierta")
        self.assertIsNotNone(facts["estado"]["leido_en"])
        self.assertEqual(facts["estado"]["fuente"], url)
        self.assertEqual(facts["estado"]["hash_fuente"], source_hash)

    def test_old_fact_is_rejected_with_exact_age_and_limit(self):
        url = "https://example.org/old-facts"
        read_at = datetime.now(timezone.utc) - timedelta(days=8)
        self._store_approved_facts(url, read_at=read_at)

        verdict = ledger.verificar_vigencia(
            url,
            now=read_at + timedelta(days=8, seconds=1),
            db_path=self.db_path,
        )

        self.assertFalse(verdict["es_abierta"])
        self.assertEqual(verdict["estado"], "desactualizada")
        self.assertIn("8d 00h 00m 01.000000s", verdict["motivo"])
        self.assertIn("límite 7 días", verdict["motivo"])

    def test_action_for_stale_opportunity_is_blocked_before_callback(self):
        url = "https://example.org/action-stale"
        read_at = datetime.now(timezone.utc) - timedelta(days=8)
        self._store_approved_facts(url, read_at=read_at)
        callback_calls = []

        with self.assertRaises(ledger.OpportunityNotCurrentError):
            ledger.ejecutar_accion(
                "stale-action",
                "discord_notice",
                {"message": "Should not be sent"},
                callback_calls.append,
                oportunidad_id=url,
                db_path=self.db_path,
            )

        self.assertEqual(callback_calls, [])

    def test_past_deadline_closes_opportunity(self):
        url = "https://example.org/past-deadline"
        source_hash = self._store_approved_facts(
            url,
            deadline=(datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat(),
        )

        verdict = ledger.verificar_vigencia(url, db_path=self.db_path)

        self.assertEqual(verdict["estado"], "cerrada")
        self.assertFalse(verdict["es_abierta"])
        self.assertIn("oportunidad cerrada", verdict["motivo"])

    def test_fact_change_and_decision_logs_are_append_only(self):
        url = "https://example.org/append-only"
        self._store_approved_facts(url)

        with closing(sqlite3.connect(self.db_path)) as connection:
            proposal_id = connection.execute(
                "SELECT id FROM fact_change_log ORDER BY id LIMIT 1"
            ).fetchone()[0]
            decision_id = connection.execute(
                "SELECT id FROM fact_change_decisions ORDER BY id LIMIT 1"
            ).fetchone()[0]
            with self.assertRaises(sqlite3.IntegrityError):
                connection.execute(
                    "UPDATE fact_change_log SET valor_propuesto = 'altered' WHERE id = ?",
                    (proposal_id,),
                )
            with self.assertRaises(sqlite3.IntegrityError):
                connection.execute(
                    "DELETE FROM fact_change_decisions WHERE id = ?",
                    (decision_id,),
                )

    def test_source_hash_change_log_is_append_only(self):
        url = "https://example.org/source-history"
        ledger.registrar_observacion(url, "hash-before", "Program", self.db_path)
        ledger.registrar_observacion(url, "hash-after", "Program", self.db_path)

        with closing(sqlite3.connect(self.db_path)) as connection:
            history = connection.execute(
                """
                SELECT hash_anterior, hash_nuevo
                FROM source_change_log WHERE url_normalizada = ?
                """,
                (url,),
            ).fetchall()
            with self.assertRaises(sqlite3.IntegrityError):
                connection.execute(
                    """
                    UPDATE source_change_log SET hash_nuevo = 'altered'
                    WHERE url_normalizada = ?
                    """,
                    (url,),
                )
            with self.assertRaises(sqlite3.IntegrityError):
                connection.execute(
                    "DELETE FROM source_change_log WHERE url_normalizada = ?",
                    (url,),
                )
        self.assertEqual(history, [("hash-before", "hash-after")])

    def test_schema_migration_preserves_existing_actions_approvals_and_errors(self):
        with closing(sqlite3.connect(self.db_path)) as connection:
            connection.executescript(
                """
                CREATE TABLE items_seen (
                    url_normalizada TEXT PRIMARY KEY,
                    hash_contenido TEXT UNIQUE,
                    titulo TEXT NOT NULL,
                    fecha_vista TEXT NOT NULL
                );
                CREATE TABLE actions (
                    id TEXT PRIMARY KEY,
                    tipo TEXT NOT NULL,
                    payload_hash TEXT NOT NULL,
                    estado TEXT NOT NULL,
                    fecha TEXT NOT NULL
                );
                CREATE TABLE approvals (
                    action_id TEXT PRIMARY KEY REFERENCES actions(id),
                    payload_hash TEXT NOT NULL,
                    estado TEXT NOT NULL,
                    expira_en TEXT NOT NULL
                );
                CREATE TABLE errors (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    fecha TEXT NOT NULL,
                    componente TEXT NOT NULL,
                    mensaje TEXT NOT NULL
                );
                INSERT INTO items_seen VALUES (
                    'https://example.org/old', 'old-hash', 'Old program', 'old-date'
                );
                INSERT INTO actions VALUES ('existing', 'notice', 'hash', 'pendiente', 'date');
                INSERT INTO approvals VALUES ('existing', 'hash', 'aprobada', 'later');
                INSERT INTO errors VALUES (1, 'date', 'old', 'kept');
                """
            )

        ledger.acciones_requieren_revision(self.db_path)
        with closing(sqlite3.connect(self.db_path)) as connection:
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM actions").fetchone()[0],
                1,
            )
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM approvals").fetchone()[0],
                1,
            )
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM errors").fetchone()[0],
                1,
            )
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM items_seen").fetchone()[0],
                1,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM opportunity_state"
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM item_observations"
                ).fetchone()[0],
                1,
            )


if __name__ == "__main__":
    unittest.main()
