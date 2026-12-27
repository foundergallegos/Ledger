"""SQLite persistence for Ledger's seen items, actions, approvals, and errors."""

from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
from typing import Any, Callable, Iterator, Optional, Union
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
    fecha TEXT NOT NULL,
    completed_at TEXT,
    opportunity_id TEXT,
    recipient_masked TEXT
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

CREATE TABLE IF NOT EXISTS item_observations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    url_normalizada TEXT NOT NULL,
    hash_contenido TEXT,
    titulo TEXT NOT NULL,
    fecha_vista TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS opportunity_state (
    url_normalizada TEXT PRIMARY KEY,
    hash_contenido TEXT,
    titulo TEXT NOT NULL,
    estado TEXT NOT NULL CHECK (estado IN ('activa', 'requiere_revision')),
    fecha_actualizada TEXT NOT NULL
);
"""


@contextmanager
def _database(db_path: DatabasePath) -> Iterator[sqlite3.Connection]:
    connection = sqlite3.connect(db_path, timeout=5)
    try:
        connection.execute("PRAGMA foreign_keys = ON")
        connection.executescript(_SCHEMA)
        _migrate(connection)
        connection.commit()
        yield connection
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def _migrate(connection: sqlite3.Connection) -> None:
    action_columns = {
        row[1] for row in connection.execute("PRAGMA table_info(actions)")
    }
    for column, definition in (
        ("completed_at", "TEXT"),
        ("opportunity_id", "TEXT"),
        ("recipient_masked", "TEXT"),
    ):
        if column not in action_columns:
            connection.execute(
                f"ALTER TABLE actions ADD COLUMN {column} {definition}"
            )

    connection.execute(
        """
        INSERT OR IGNORE INTO opportunity_state (
        url_normalizada, hash_contenido, titulo, estado, fecha_actualizada
        )
        SELECT url_normalizada, hash_contenido, titulo, 'activa', fecha_vista
        FROM items_seen
        """
    )
    connection.execute(
        """
        INSERT INTO item_observations (
        url_normalizada, hash_contenido, titulo, fecha_vista
        )
        SELECT seen.url_normalizada, seen.hash_contenido, seen.titulo, seen.fecha_vista
        FROM items_seen AS seen
        WHERE NOT EXISTS (
        SELECT 1
        FROM item_observations AS observation
        WHERE observation.url_normalizada = seen.url_normalizada
          AND observation.hash_contenido IS seen.hash_contenido
          AND observation.titulo = seen.titulo
        )
        """
    )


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


def registrar_observacion(
    url: str,
    hash_contenido: Optional[str],
    titulo: str,
    db_path: DatabasePath = DB_PATH,
) -> str:
    """Record a source observation and update current state separately.

    Returns "nueva", "duplicada", or "requiere_revision".
    """
    url_normalizada = normalizar_url(url)
    if hash_contenido is not None and (
        not isinstance(hash_contenido, str) or not hash_contenido.strip()
    ):
        raise ValueError("hash_contenido debe ser una cadena no vacía")
    if not isinstance(titulo, str) or not titulo.strip():
        raise ValueError("titulo debe ser una cadena no vacía")
    titulo = titulo.strip()
    fecha = _utc_now()

    with _database(db_path) as connection:
        connection.execute("BEGIN IMMEDIATE")
        current = connection.execute(
            """
            SELECT hash_contenido, estado FROM opportunity_state
            WHERE url_normalizada = ?
            """,
            (url_normalizada,),
        ).fetchone()

        if current is not None:
            previous_hash, previous_state = current
            changed = (
                previous_hash is not None
                and hash_contenido is not None
                and previous_hash != hash_contenido
            )
            if hash_contenido is not None and previous_hash != hash_contenido:
                connection.execute(
                    """
                    INSERT INTO item_observations (
                        url_normalizada, hash_contenido, titulo, fecha_vista
                    ) VALUES (?, ?, ?, ?)
                    """,
                    (url_normalizada, hash_contenido, titulo, fecha),
                )
            connection.execute(
                """
                UPDATE opportunity_state
                SET hash_contenido = COALESCE(?, hash_contenido),
                    titulo = ?,
                    estado = ?,
                    fecha_actualizada = ?
                WHERE url_normalizada = ?
                """,
                (
                    hash_contenido,
                    titulo,
                    (
                        "requiere_revision"
                        if changed or previous_state == "requiere_revision"
                        else "activa"
                    ),
                    fecha,
                    url_normalizada,
                ),
            )
            if changed:
                return "requiere_revision"
            return "duplicada"

        if hash_contenido is not None:
            known_hash = connection.execute(
                "SELECT 1 FROM item_observations WHERE hash_contenido = ?",
                (hash_contenido,),
            ).fetchone()
            if known_hash is not None:
                return "duplicada"

        connection.execute(
            """
            INSERT INTO items_seen (url_normalizada, hash_contenido, titulo, fecha_vista)
            VALUES (?, ?, ?, ?)
            """,
            (url_normalizada, hash_contenido, titulo, fecha),
        )
        connection.execute(
            """
            INSERT INTO item_observations (
                url_normalizada, hash_contenido, titulo, fecha_vista
            ) VALUES (?, ?, ?, ?)
            """,
            (url_normalizada, hash_contenido, titulo, fecha),
        )
        connection.execute(
            """
            INSERT INTO opportunity_state (
                url_normalizada, hash_contenido, titulo, estado, fecha_actualizada
            ) VALUES (?, ?, ?, 'activa', ?)
            """,
            (url_normalizada, hash_contenido, titulo, fecha),
        )
    return "nueva"


def registrar_visto(
    url: str,
    hash_contenido: Optional[str],
    titulo: str,
    db_path: DatabasePath = DB_PATH,
) -> bool:
    """Insert an item once and flag known URLs whose content changed."""
    return (
        registrar_observacion(url, hash_contenido, titulo, db_path=db_path)
        == "nueva"
    )


def _payload_hash(payload: Any) -> str:
    serialized = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def _masked_recipient(recipient: Optional[str]) -> Optional[str]:
    if recipient is None:
        return None
    if not isinstance(recipient, str) or not recipient.strip():
        raise ValueError("destinatario debe ser una cadena no vacía")
    recipient = recipient.strip()
    return "***" + recipient[-4:] if len(recipient) > 4 else "***"


def iniciar_accion(
    action_id: str,
    tipo: str,
    payload: Any,
    oportunidad_id: Optional[str] = None,
    destinatario: Optional[str] = None,
    db_path: DatabasePath = DB_PATH,
) -> bool:
    """Persist action metadata and its SHA-256 before any side effect."""
    for name, value in (("action_id", action_id), ("tipo", tipo)):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{name} debe ser una cadena no vacía")
    if oportunidad_id is not None and (
        not isinstance(oportunidad_id, str) or not oportunidad_id.strip()
    ):
        raise ValueError("oportunidad_id debe ser una cadena no vacía")

    payload_hash = _payload_hash(payload)
    recipient_masked = _masked_recipient(destinatario)
    with _database(db_path) as connection:
        connection.execute("BEGIN IMMEDIATE")
        existing = connection.execute(
            """
            SELECT tipo, payload_hash, opportunity_id, recipient_masked
            FROM actions WHERE id = ?
            """,
            (action_id,),
        ).fetchone()
        metadata = (tipo, payload_hash, oportunidad_id, recipient_masked)
        if existing is not None:
            if existing != metadata:
                raise ValueError(
                    f"action_id {action_id!r} ya existe con datos distintos"
                )
            return False
        connection.execute(
            """
            INSERT INTO actions (
                id, tipo, payload_hash, estado, fecha, opportunity_id, recipient_masked
            ) VALUES (?, ?, ?, 'pendiente', ?, ?, ?)
            """,
            (
                action_id,
                tipo,
                payload_hash,
                _utc_now(),
                oportunidad_id,
                recipient_masked,
            ),
        )
    return True


def completar_accion(
    action_id: str,
    db_path: DatabasePath = DB_PATH,
) -> bool:
    with _database(db_path) as connection:
        connection.execute("BEGIN IMMEDIATE")
        row = connection.execute(
            "SELECT estado FROM actions WHERE id = ?",
            (action_id,),
        ).fetchone()
        if row is None:
            raise ValueError(f"action_id {action_id!r} no está registrada")
        if row[0] == "completada":
            return False
        if row[0] != "pendiente":
            raise ValueError(
                f"action_id {action_id!r} no está pendiente; estado: {row[0]}"
            )
        connection.execute(
            """
            UPDATE actions SET estado = 'completada', completed_at = ?
            WHERE id = ? AND estado = 'pendiente'
            """,
            (_utc_now(), action_id),
        )
    return True


class ActionExecutionError(RuntimeError):
    """Safe error message for a failed side effect without exposing its payload."""


def ejecutar_accion(
    action_id: str,
    tipo: str,
    payload: Any,
    ejecutar: Callable[[Any], Any],
    oportunidad_id: Optional[str] = None,
    destinatario: Optional[str] = None,
    db_path: DatabasePath = DB_PATH,
) -> bool:
    """Run a side effect only after recording it; duplicate IDs never re-run."""
    if not iniciar_accion(
        action_id,
        tipo,
        payload,
        oportunidad_id,
        destinatario,
        db_path,
    ):
        return False
    try:
        ejecutar(payload)
    except Exception as exc:
        error(
            "actions",
            f"Acción {action_id} falló ({type(exc).__name__}); queda pendiente",
            db_path,
        )
        raise ActionExecutionError(
            f"Acción {action_id} falló ({type(exc).__name__})"
        ) from None
    completar_accion(action_id, db_path)
    return True


def recuperar_acciones_pendientes(
    db_path: DatabasePath = DB_PATH,
) -> list[dict]:
    """Move crash-left pending actions to review without retrying them."""
    with _database(db_path) as connection:
        connection.execute("BEGIN IMMEDIATE")
        pending = connection.execute(
            """
            SELECT id, tipo, fecha, opportunity_id, recipient_masked
            FROM actions WHERE estado = 'pendiente'
            ORDER BY fecha, id
            """
        ).fetchall()
        connection.execute(
            """
            UPDATE actions SET estado = 'requiere_revision'
            WHERE estado = 'pendiente'
            """
        )
    return [
        {
            "action_id": row[0],
            "tipo": row[1],
            "fecha": row[2],
            "oportunidad_id": row[3],
            "destinatario_enmascarado": row[4],
        }
        for row in pending
    ]


def acciones_requieren_revision(
    db_path: DatabasePath = DB_PATH,
) -> list[dict]:
    with _database(db_path) as connection:
        rows = connection.execute(
            """
            SELECT id, tipo, fecha, opportunity_id, recipient_masked
            FROM actions WHERE estado = 'requiere_revision'
            ORDER BY fecha, id
            """
        ).fetchall()
    return [
        {
            "action_id": row[0],
            "tipo": row[1],
            "fecha": row[2],
            "oportunidad_id": row[3],
            "destinatario_enmascarado": row[4],
        }
        for row in rows
    ]


def oportunidades_requieren_revision(
    db_path: DatabasePath = DB_PATH,
) -> list[dict]:
    with _database(db_path) as connection:
        rows = connection.execute(
            """
            SELECT url_normalizada, hash_contenido, titulo, fecha_actualizada
            FROM opportunity_state WHERE estado = 'requiere_revision'
            ORDER BY fecha_actualizada, url_normalizada
            """
        ).fetchall()
    return [
        {
            "url": row[0],
            "hash_contenido": row[1],
            "titulo": row[2],
            "fecha_actualizada": row[3],
        }
        for row in rows
    ]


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
