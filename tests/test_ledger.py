from contextlib import closing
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


if __name__ == "__main__":
    unittest.main()
