from contextlib import closing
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
                oportunidad_id="opportunity-1",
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
                oportunidad_id="opportunity-1",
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
