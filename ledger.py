"""SQLite persistence for Ledger's seen items, actions, approvals, and errors."""

from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
import sqlite3
from typing import Iterator, Optional, Union
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit


DB_PATH = Path(__file__).with_name("ledger.sqlite3")
DatabasePath = Union[str, Path]

_SCHEMA = """
CREATE TABLE IF NOT EXISTS items_seen (
    url_normalizada TEXT PRIMARY KEY,
    hash_contenido TEXT UNIQUE,
    titulo TEXT NOT NULL,
    fecha_vista TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS actions (
    id TEXT PRIMARY KEY,
    tipo TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    estado TEXT NOT NULL,
    fecha TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS approvals (
    action_id TEXT PRIMARY KEY REFERENCES actions(id),
    payload_hash TEXT NOT NULL,
    estado TEXT NOT NULL,
    expira_en TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS errors (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    fecha TEXT NOT NULL,
    componente TEXT NOT NULL,
    mensaje TEXT NOT NULL
);
"""


@contextmanager
def _database(db_path: DatabasePath) -> Iterator[sqlite3.Connection]:
    connection = sqlite3.connect(db_path, timeout=5)
    try:
        connection.execute("PRAGMA foreign_keys = ON")
        connection.executescript(_SCHEMA)
        yield connection
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def normalizar_url(url: str) -> str:
    """Remove tracking parameters and fragments while retaining other URL data."""
    if not isinstance(url, str) or not url.strip():
        raise ValueError("url debe ser una cadena no vacía")

    parts = urlsplit(url.strip())
    query = [
        (key, value)
        for key, value in parse_qsl(parts.query, keep_blank_values=True)
        if not key.casefold().startswith("utm_")
    ]
    return urlunsplit(
        (
            parts.scheme.lower(),
            parts.netloc.lower(),
            parts.path,
            urlencode(query, doseq=True),
            "",
        )
    )


def ya_visto(
    url: str,
    hash_contenido: Optional[str] = None,
    db_path: DatabasePath = DB_PATH,
) -> bool:
    if hash_contenido is not None and (
        not isinstance(hash_contenido, str) or not hash_contenido.strip()
    ):
        raise ValueError("hash_contenido debe ser una cadena no vacía")
    url_normalizada = normalizar_url(url)
    with _database(db_path) as connection:
        if hash_contenido is None:
            row = connection.execute(
                "SELECT 1 FROM items_seen WHERE url_normalizada = ?",
                (url_normalizada,),
            ).fetchone()
        else:
            row = connection.execute(
                """
                SELECT 1 FROM items_seen
                WHERE url_normalizada = ? OR hash_contenido = ?
                """,
                (url_normalizada, hash_contenido),
            ).fetchone()
    return row is not None


def registrar_visto(
    url: str,
    hash_contenido: Optional[str],
    titulo: str,
    db_path: DatabasePath = DB_PATH,
) -> bool:
    """Insert an item once; return False if its URL or content hash already exists."""
    url_normalizada = normalizar_url(url)
    if hash_contenido is not None and (
        not isinstance(hash_contenido, str) or not hash_contenido.strip()
    ):
        raise ValueError("hash_contenido debe ser una cadena no vacía")
    if not isinstance(titulo, str) or not titulo.strip():
        raise ValueError("titulo debe ser una cadena no vacía")

    with _database(db_path) as connection:
        connection.execute("BEGIN IMMEDIATE")
        if hash_contenido is None:
            duplicate = connection.execute(
                "SELECT 1 FROM items_seen WHERE url_normalizada = ?",
                (url_normalizada,),
            ).fetchone()
        else:
            duplicate = connection.execute(
                """
                SELECT 1 FROM items_seen
                WHERE url_normalizada = ? OR hash_contenido = ?
                """,
                (url_normalizada, hash_contenido),
            ).fetchone()
        if duplicate is not None:
            return False

        connection.execute(
            """
            INSERT INTO items_seen (url_normalizada, hash_contenido, titulo, fecha_vista)
            VALUES (?, ?, ?, ?)
            """,
            (url_normalizada, hash_contenido, titulo.strip(), _utc_now()),
        )
    return True


def registrar_accion(
    action_id: str,
    tipo: str,
    payload_hash: str,
    estado: str,
    db_path: DatabasePath = DB_PATH,
) -> bool:
    """Register an action once; reject reuse of an ID with different action data."""
    for name, value in (
        ("action_id", action_id),
        ("tipo", tipo),
        ("payload_hash", payload_hash),
        ("estado", estado),
    ):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{name} debe ser una cadena no vacía")

    with _database(db_path) as connection:
        connection.execute("BEGIN IMMEDIATE")
        existing = connection.execute(
            "SELECT tipo, payload_hash, estado FROM actions WHERE id = ?",
            (action_id,),
        ).fetchone()
        if existing is not None:
            if existing == (tipo, payload_hash, estado):
                return False
            raise ValueError(f"action_id {action_id!r} ya existe con datos distintos")

        connection.execute(
            """
            INSERT INTO actions (id, tipo, payload_hash, estado, fecha)
            VALUES (?, ?, ?, ?, ?)
            """,
            (action_id, tipo, payload_hash, estado, _utc_now()),
        )
    return True


def error(
    componente: str,
    mensaje: str,
    db_path: DatabasePath = DB_PATH,
) -> None:
    if not isinstance(componente, str) or not componente.strip():
        raise ValueError("componente debe ser una cadena no vacía")
    if not isinstance(mensaje, str) or not mensaje.strip():
        raise ValueError("mensaje debe ser una cadena no vacía")

    with _database(db_path) as connection:
        connection.execute(
            "INSERT INTO errors (fecha, componente, mensaje) VALUES (?, ?, ?)",
            (_utc_now(), componente.strip(), mensaje.strip()),
        )
