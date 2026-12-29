"""SQLite persistence for Ledger's seen items, actions, approvals, and errors."""

from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
from typing import Any, Callable, Iterator, Mapping, Optional, Union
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

CREATE TABLE IF NOT EXISTS source_change_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    url_normalizada TEXT NOT NULL,
    hash_anterior TEXT NOT NULL,
    hash_nuevo TEXT NOT NULL,
    fuente TEXT NOT NULL,
    leido_en TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS opportunity_state (
    url_normalizada TEXT PRIMARY KEY,
    hash_contenido TEXT,
    titulo TEXT NOT NULL,
    estado TEXT NOT NULL CHECK (estado IN ('activa', 'requiere_revision')),
    fecha_actualizada TEXT NOT NULL,
    fecha_limite TEXT,
    fecha_limite_leido_en TEXT,
    fecha_limite_fuente TEXT,
    fecha_limite_hash_fuente TEXT,
    estado_publicado TEXT,
    estado_leido_en TEXT,
    estado_fuente TEXT,
    estado_hash_fuente TEXT,
    requisitos TEXT,
    requisitos_leido_en TEXT,
    requisitos_fuente TEXT,
    requisitos_hash_fuente TEXT,
    estado_vigencia TEXT,
    motivo_vigencia TEXT
);

CREATE TABLE IF NOT EXISTS fact_change_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    url_normalizada TEXT NOT NULL,
    tipo_hecho TEXT NOT NULL,
    valor_anterior TEXT,
    valor_propuesto TEXT,
    hash_anterior TEXT,
    hash_nuevo TEXT NOT NULL,
    fuente TEXT NOT NULL,
    leido_en TEXT NOT NULL,
    registrado_en TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_change_decisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    proposal_id INTEGER NOT NULL REFERENCES fact_change_log(id),
    decision TEXT NOT NULL CHECK (decision IN ('aprobada', 'rechazada')),
    decidido_por TEXT NOT NULL,
    decidido_en TEXT NOT NULL,
    motivo TEXT,
    UNIQUE (proposal_id)
);

CREATE TRIGGER IF NOT EXISTS fact_change_log_no_update
BEFORE UPDATE ON fact_change_log
BEGIN
    SELECT RAISE(ABORT, 'fact_change_log is append-only');
END;

CREATE TRIGGER IF NOT EXISTS fact_change_log_no_delete
BEFORE DELETE ON fact_change_log
BEGIN
    SELECT RAISE(ABORT, 'fact_change_log is append-only');
END;

CREATE TRIGGER IF NOT EXISTS fact_change_decisions_no_update
BEFORE UPDATE ON fact_change_decisions
BEGIN
    SELECT RAISE(ABORT, 'fact_change_decisions is append-only');
END;

CREATE TRIGGER IF NOT EXISTS fact_change_decisions_no_delete
BEFORE DELETE ON fact_change_decisions
BEGIN
    SELECT RAISE(ABORT, 'fact_change_decisions is append-only');
END;

CREATE TRIGGER IF NOT EXISTS source_change_log_no_update
BEFORE UPDATE ON source_change_log
BEGIN
    SELECT RAISE(ABORT, 'source_change_log is append-only');
END;

CREATE TRIGGER IF NOT EXISTS source_change_log_no_delete
BEFORE DELETE ON source_change_log
BEGIN
    SELECT RAISE(ABORT, 'source_change_log is append-only');
END;
"""

FACT_TYPES = ("fecha_limite", "estado", "requisitos")
DEFAULT_MAX_FACT_AGE_DAYS = {
    "estado": 7,
    "fecha_limite": 14,
    "requisitos": 30,
}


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

    decision_columns = {
        row[1]
        for row in connection.execute("PRAGMA table_info(fact_change_decisions)")
    }
    if "motivo" not in decision_columns:
        connection.execute(
            "ALTER TABLE fact_change_decisions ADD COLUMN motivo TEXT"
        )

    opportunity_columns = {
        row[1]
        for row in connection.execute("PRAGMA table_info(opportunity_state)")
    }
    for column in (
        "fecha_limite",
        "fecha_limite_leido_en",
        "fecha_limite_fuente",
        "fecha_limite_hash_fuente",
        "estado_publicado",
        "estado_leido_en",
        "estado_fuente",
        "estado_hash_fuente",
        "requisitos",
        "requisitos_leido_en",
        "requisitos_fuente",
        "requisitos_hash_fuente",
        "estado_vigencia",
        "motivo_vigencia",
    ):
        if column not in opportunity_columns:
            connection.execute(
                f"ALTER TABLE opportunity_state ADD COLUMN {column} TEXT"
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
            if changed:
                connection.execute(
                    """
                    INSERT INTO source_change_log (
                        url_normalizada, hash_anterior, hash_nuevo, fuente, leido_en
                    ) VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        url_normalizada,
                        previous_hash,
                        hash_contenido,
                        url_normalizada,
                        fecha,
                    ),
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
    if oportunidad_id is not None:
        exigir_oportunidad_vigente(oportunidad_id, db_path=db_path)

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


def oportunidades_guardadas(
    db_path: DatabasePath = DB_PATH,
) -> list[dict]:
    with _database(db_path) as connection:
        rows = connection.execute(
            """
            SELECT url_normalizada, hash_contenido, titulo
            FROM opportunity_state ORDER BY fecha_actualizada, url_normalizada
            """
        ).fetchall()
    return [
        {"url": row[0], "hash_contenido": row[1], "titulo": row[2]}
        for row in rows
    ]


def hechos_oportunidad(
    url: str,
    db_path: DatabasePath = DB_PATH,
) -> dict:
    url_normalizada = normalizar_url(url)
    columns = (
        "fecha_limite, fecha_limite_leido_en, fecha_limite_fuente, "
        "fecha_limite_hash_fuente, estado_publicado, estado_leido_en, "
        "estado_fuente, estado_hash_fuente, requisitos, requisitos_leido_en, "
        "requisitos_fuente, requisitos_hash_fuente"
    )
    with _database(db_path) as connection:
        row = connection.execute(
            f"SELECT {columns} FROM opportunity_state WHERE url_normalizada = ?",
            (url_normalizada,),
        ).fetchone()
    if row is None:
        raise ValueError("No existe la oportunidad")
    return {
        "fecha_limite": {
            "valor": row[0],
            "leido_en": row[1],
            "fuente": row[2],
            "hash_fuente": row[3],
        },
        "estado": {
            "valor": row[4],
            "leido_en": row[5],
            "fuente": row[6],
            "hash_fuente": row[7],
        },
        "requisitos": {
            "valor": row[8],
            "leido_en": row[9],
            "fuente": row[10],
            "hash_fuente": row[11],
        },
    }


def propuestas_hechos_pendientes(
    url: Optional[str] = None,
    db_path: DatabasePath = DB_PATH,
) -> list[dict]:
    query = """
        SELECT proposal.id, proposal.url_normalizada, proposal.tipo_hecho,
               proposal.valor_anterior, proposal.valor_propuesto,
               proposal.hash_anterior, proposal.hash_nuevo, proposal.fuente,
               proposal.leido_en
        FROM fact_change_log AS proposal
        WHERE NOT EXISTS (
            SELECT 1 FROM fact_change_decisions AS decision
            WHERE decision.proposal_id = proposal.id
        )
    """
    parameters = ()
    if url is not None:
        query += " AND proposal.url_normalizada = ?"
        parameters = (normalizar_url(url),)
    query += " ORDER BY proposal.id"
    with _database(db_path) as connection:
        rows = connection.execute(query, parameters).fetchall()
    return [
        {
            "proposal_id": row[0],
            "url": row[1],
            "tipo_hecho": row[2],
            "valor_anterior": row[3],
            "valor_propuesto": row[4],
            "hash_anterior": row[5],
            "hash_nuevo": row[6],
            "fuente": row[7],
            "leido_en": row[8],
        }
        for row in rows
    ]


def registrar_propuestas_hechos(
    url: str,
    propuestas: dict,
    hash_anterior: Union[Optional[str], dict],
    hash_nuevo: str,
    fuente: str,
    leido_en: str,
    db_path: DatabasePath = DB_PATH,
) -> list[int]:
    url_normalizada = normalizar_url(url)
    if not isinstance(propuestas, dict) or set(propuestas) != set(FACT_TYPES):
        raise ValueError("Las propuestas deben contener exactamente los tres hechos")
    if not isinstance(hash_nuevo, str) or len(hash_nuevo) != 64:
        raise ValueError("hash_nuevo debe ser SHA-256 hexadecimal")
    try:
        int(hash_nuevo, 16)
    except ValueError as exc:
        raise ValueError("hash_nuevo debe ser SHA-256 hexadecimal") from exc
    if isinstance(hash_anterior, dict):
        for old_hash in hash_anterior.values():
            if old_hash is not None and not isinstance(old_hash, str):
                raise ValueError("hash_anterior debe contener texto o nulos")
    elif hash_anterior is not None and (
        not isinstance(hash_anterior, str)
    ):
        raise ValueError("hash_anterior debe ser texto o nulo")
    if not isinstance(fuente, str) or not fuente.strip():
        raise ValueError("fuente debe ser una cadena no vacía")
    source_parts = urlsplit(fuente.strip())
    if source_parts.scheme not in ("http", "https") or not source_parts.netloc:
        raise ValueError("fuente debe ser una URL HTTP(S)")
    try:
        read_at = datetime.fromisoformat(leido_en)
    except (TypeError, ValueError) as exc:
        raise ValueError("leido_en debe ser una fecha ISO válida") from exc
    if read_at.tzinfo is None or read_at.utcoffset() is None:
        raise ValueError("leido_en debe incluir zona horaria")

    for fact_type, value in propuestas.items():
        if value is None:
            continue
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{fact_type} debe ser texto no vacío o nulo")
        if fact_type == "fecha_limite":
            try:
                parsed_date = date.fromisoformat(value)
            except ValueError as exc:
                raise ValueError("fecha_limite debe estar en formato ISO YYYY-MM-DD") from exc
            if parsed_date.isoformat() != value:
                raise ValueError("fecha_limite debe estar en formato ISO YYYY-MM-DD")
        if fact_type == "estado" and value not in ("abierta", "cerrada"):
            raise ValueError("estado debe ser 'abierta', 'cerrada' o nulo")

    with _database(db_path) as connection:
        connection.execute("BEGIN IMMEDIATE")
        current = connection.execute(
            """
            SELECT fecha_limite, estado_publicado, requisitos
            FROM opportunity_state WHERE url_normalizada = ?
            """,
            (url_normalizada,),
        ).fetchone()
        if current is None:
            raise ValueError("No existe la oportunidad para registrar propuestas")

        proposal_ids = []
        current_values = dict(zip(FACT_TYPES, current))
        for fact_type in FACT_TYPES:
            proposed = propuestas[fact_type]
            cursor = connection.execute(
                """
                INSERT INTO fact_change_log (
                    url_normalizada, tipo_hecho, valor_anterior, valor_propuesto,
                    hash_anterior, hash_nuevo, fuente, leido_en, registrado_en
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    url_normalizada,
                    fact_type,
                    current_values[fact_type],
                    proposed,
                    (
                        hash_anterior.get(fact_type)
                        if isinstance(hash_anterior, dict)
                        else hash_anterior
                    ),
                    hash_nuevo,
                    fuente,
                    read_at.isoformat(),
                    _utc_now(),
                ),
            )
            proposal_ids.append(cursor.lastrowid)

        previous_hashes = (
            hash_anterior.values()
            if isinstance(hash_anterior, Mapping)
            else (hash_anterior,)
        )
        source_changed = any(
            old_hash is not None and old_hash != hash_nuevo
            for old_hash in previous_hashes
        )
        reason = (
            "La fuente cambió; las propuestas requieren aprobación humana."
            if source_changed
            else "Hechos iniciales propuestos; requieren aprobación humana."
        )
        connection.execute(
            """
            UPDATE opportunity_state
            SET estado = 'requiere_revision',
                estado_vigencia = 'requiere_revision',
                motivo_vigencia = ?,
                fecha_actualizada = ?
            WHERE url_normalizada = ?
            """,
            (reason, _utc_now(), url_normalizada),
        )
    return proposal_ids


def decidir_propuesta_hecho(
    proposal_id: int,
    decision: str,
    decidido_por: str,
    db_path: DatabasePath = DB_PATH,
    motivo: Optional[str] = None,
) -> bool:
    if decision not in ("aprobada", "rechazada"):
        raise ValueError("decision debe ser 'aprobada' o 'rechazada'")
    if not isinstance(decidido_por, str) or not decidido_por.strip():
        raise ValueError("decidido_por debe ser una cadena no vacía")
    if decision == "rechazada":
        if not isinstance(motivo, str) or not motivo.strip():
            raise ValueError("motivo es obligatorio al rechazar una propuesta")
        motivo = motivo.strip()
    elif motivo is not None:
        raise ValueError("motivo solo se acepta al rechazar una propuesta")

    fact_columns = {
        "fecha_limite": (
            "fecha_limite",
            "fecha_limite_leido_en",
            "fecha_limite_fuente",
            "fecha_limite_hash_fuente",
        ),
        "estado": (
            "estado_publicado",
            "estado_leido_en",
            "estado_fuente",
            "estado_hash_fuente",
        ),
        "requisitos": (
            "requisitos",
            "requisitos_leido_en",
            "requisitos_fuente",
            "requisitos_hash_fuente",
        ),
    }
    with _database(db_path) as connection:
        connection.execute("BEGIN IMMEDIATE")
        proposal = connection.execute(
            """
            SELECT url_normalizada, tipo_hecho, valor_propuesto,
                   hash_nuevo, fuente, leido_en
            FROM fact_change_log WHERE id = ?
            """,
            (proposal_id,),
        ).fetchone()
        if proposal is None:
            raise ValueError(f"No existe la propuesta {proposal_id}")
        prior_decision = connection.execute(
            "SELECT 1 FROM fact_change_decisions WHERE proposal_id = ?",
            (proposal_id,),
        ).fetchone()
        if prior_decision is not None:
            return False

        connection.execute(
            """
            INSERT INTO fact_change_decisions (
                proposal_id, decision, decidido_por, decidido_en, motivo
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (
                proposal_id,
                decision,
                decidido_por.strip(),
                _utc_now(),
                motivo,
            ),
        )
        url_normalizada, fact_type, value, source_hash, source, read_at = proposal
        if decision == "aprobada":
            value_column, read_column, source_column, hash_column = fact_columns[
                fact_type
            ]
            fact_metadata = (
                (value, read_at, source, source_hash)
                if value is not None
                else (None, None, None, None)
            )
            connection.execute(
                f"""
                UPDATE opportunity_state
                SET {value_column} = ?, {read_column} = ?, {source_column} = ?,
                    {hash_column} = ?, fecha_actualizada = ?
                WHERE url_normalizada = ?
                """,
                (
                    *fact_metadata,
                    _utc_now(),
                    url_normalizada,
                ),
            )

        pending = connection.execute(
            """
            SELECT 1 FROM fact_change_log AS proposal
            WHERE proposal.url_normalizada = ?
              AND NOT EXISTS (
                  SELECT 1 FROM fact_change_decisions AS decision
                  WHERE decision.proposal_id = proposal.id
              )
            LIMIT 1
            """,
            (url_normalizada,),
        ).fetchone()
        if pending is None:
            connection.execute(
                """
                UPDATE opportunity_state
                SET estado = 'activa', estado_vigencia = NULL,
                    motivo_vigencia = NULL
                WHERE url_normalizada = ?
                """,
                (url_normalizada,),
            )
    return True


def _age_text(delta: timedelta) -> str:
    total_microseconds = (
        delta.days * 86_400_000_000
        + delta.seconds * 1_000_000
        + delta.microseconds
    )
    sign = "-" if total_microseconds < 0 else ""
    total_microseconds = abs(total_microseconds)
    days, remainder = divmod(total_microseconds, 86_400_000_000)
    hours, remainder = divmod(remainder, 3_600_000_000)
    minutes, remainder = divmod(remainder, 60_000_000)
    seconds, microseconds = divmod(remainder, 1_000_000)
    return (
        f"{sign}{days}d {hours:02d}h {minutes:02d}m "
        f"{seconds:02d}.{microseconds:06d}s"
    )


def verificar_vigencia(
    url: str,
    max_age_days: Optional[dict] = None,
    now: Optional[datetime] = None,
    db_path: DatabasePath = DB_PATH,
) -> dict:
    limits = dict(DEFAULT_MAX_FACT_AGE_DAYS)
    if max_age_days is not None:
        unknown = set(max_age_days) - set(FACT_TYPES)
        if unknown:
            raise ValueError(f"Tipos de hecho sin configuración: {sorted(unknown)}")
        limits.update(max_age_days)
    for fact_type, age_limit in limits.items():
        if isinstance(age_limit, bool) or not isinstance(age_limit, int) or age_limit < 1:
            raise ValueError(f"El límite de {fact_type} debe ser entero positivo")

    current_time = now or datetime.now(timezone.utc)
    if current_time.tzinfo is None or current_time.utcoffset() is None:
        raise ValueError("now debe incluir zona horaria")
    url_normalizada = normalizar_url(url)

    columns = (
        "url_normalizada, titulo, hash_contenido, estado, fecha_limite, "
        "fecha_limite_leido_en, fecha_limite_fuente, fecha_limite_hash_fuente, "
        "estado_publicado, estado_leido_en, estado_fuente, estado_hash_fuente, "
        "requisitos, requisitos_leido_en, requisitos_fuente, "
        "requisitos_hash_fuente"
    )
    with _database(db_path) as connection:
        row = connection.execute(
            f"SELECT {columns} FROM opportunity_state WHERE url_normalizada = ?",
            (url_normalizada,),
        ).fetchone()
        if row is None:
            raise ValueError("No existe la oportunidad")
        pending = connection.execute(
            """
            SELECT 1 FROM fact_change_log AS proposal
            WHERE proposal.url_normalizada = ?
              AND NOT EXISTS (
                  SELECT 1 FROM fact_change_decisions AS decision
                  WHERE decision.proposal_id = proposal.id
              )
            LIMIT 1
            """,
            (url_normalizada,),
        ).fetchone()

    (
        _,
        _,
        current_source_hash,
        internal_state,
        deadline,
        deadline_read,
        deadline_source,
        deadline_source_hash,
        published_state,
        state_read,
        state_source,
        state_source_hash,
        requirements,
        requirements_read,
        requirements_source,
        requirements_source_hash,
    ) = row

    fact_data = {
        "fecha_limite": (
            deadline,
            deadline_read,
            deadline_source,
            deadline_source_hash,
        ),
        "estado": (
            published_state,
            state_read,
            state_source,
            state_source_hash,
        ),
        "requisitos": (
            requirements,
            requirements_read,
            requirements_source,
            requirements_source_hash,
        ),
    }
    reasons = []
    for fact_type, (value, read_at, source, source_hash) in fact_data.items():
        if value is None:
            if fact_type == "estado":
                reasons.append(
                    f"estado: no hay hecho verificado; límite {limits[fact_type]} días"
                )
            continue
        if read_at is None:
            reasons.append(
                f"{fact_type}: sin leido_en; antigüedad desconocida; "
                f"límite {limits[fact_type]} días"
            )
            continue
        try:
            read_time = datetime.fromisoformat(read_at)
        except ValueError:
            reasons.append(
                f"{fact_type}: leido_en inválido; antigüedad desconocida; "
                f"límite {limits[fact_type]} días"
            )
            continue
        if read_time.tzinfo is None or read_time.utcoffset() is None:
            reasons.append(
                f"{fact_type}: leido_en sin zona horaria; antigüedad desconocida; "
                f"límite {limits[fact_type]} días"
            )
            continue
        age = current_time - read_time
        if age.total_seconds() < 0:
            reasons.append(
                f"{fact_type}: leido_en está en el futuro "
                f"({_age_text(age)}); límite {limits[fact_type]} días"
            )
        elif age > timedelta(days=limits[fact_type]):
            reasons.append(
                f"{fact_type}: antigüedad {_age_text(age)}; "
                f"límite {limits[fact_type]} días"
            )
        if source is None:
            reasons.append(
                f"{fact_type}: falta fuente; límite {limits[fact_type]} días"
            )
        if source_hash is None or current_source_hash is None:
            reasons.append(
                f"{fact_type}: falta hash de fuente vigente; "
                f"límite {limits[fact_type]} días"
            )
        elif source_hash != current_source_hash:
            reasons.append(
                f"{fact_type}: cambió el hash de la fuente; "
                f"antigüedad {_age_text(age)}; límite {limits[fact_type]} días"
            )

    deadline_passed = False
    if deadline is not None:
        try:
            deadline_passed = date.fromisoformat(deadline) < current_time.date()
        except ValueError:
            reasons.append("fecha_limite: fecha ISO inválida; oportunidad no vigente")
    if deadline_passed:
        state = "cerrada"
        reasons.append(f"fecha_limite {deadline} ya pasó; oportunidad cerrada")
    elif pending is not None or internal_state == "requiere_revision":
        state = "requiere_revision"
        if pending is not None:
            reasons.append("hay propuestas de hechos pendientes de aprobación humana")
        else:
            reasons.append("la oportunidad requiere revisión")
    elif reasons:
        state = "desactualizada"
    elif published_state == "abierta":
        state = "vigente"
    else:
        state = "cerrada"

    reason_text = "; ".join(dict.fromkeys(reasons)) if reasons else None
    with _database(db_path) as connection:
        connection.execute(
            """
            UPDATE opportunity_state
            SET estado_vigencia = ?, motivo_vigencia = ?
            WHERE url_normalizada = ?
            """,
            (state, reason_text, url_normalizada),
        )

    return {
        "url": url_normalizada,
        "estado": state,
        "es_vigente": state == "vigente",
        "es_abierta": state == "vigente" and published_state == "abierta",
        "motivo": reason_text,
    }


class OpportunityNotCurrentError(ValueError):
    """Raised when an opportunity is stale, closed, or awaiting fact approval."""


def exigir_oportunidad_vigente(
    url: str,
    max_age_days: Optional[dict] = None,
    db_path: DatabasePath = DB_PATH,
) -> dict:
    verdict = verificar_vigencia(url, max_age_days=max_age_days, db_path=db_path)
    if not verdict["es_abierta"]:
        raise OpportunityNotCurrentError(
            f"Oportunidad {url} no disponible para acciones: "
            f"{verdict['estado']}: {verdict['motivo'] or 'estado publicado cerrado'}"
        )
    return verdict


def registrar_hechos_leidos_sin_cambio(
    url: str,
    hash_contenido: str,
    fuente: str,
    leido_en: str,
    db_path: DatabasePath = DB_PATH,
) -> None:
    url_normalizada = normalizar_url(url)
    if not isinstance(fuente, str) or not fuente.strip():
        raise ValueError("fuente debe ser una cadena no vacía")
    with _database(db_path) as connection:
        connection.execute("BEGIN IMMEDIATE")
        connection.execute(
            """
            UPDATE opportunity_state
            SET fecha_limite_leido_en =
                    CASE WHEN fecha_limite IS NULL THEN NULL ELSE ? END,
                fecha_limite_fuente =
                    CASE WHEN fecha_limite IS NULL THEN NULL ELSE ? END,
                fecha_limite_hash_fuente =
                    CASE WHEN fecha_limite IS NULL THEN NULL ELSE ? END,
                estado_leido_en =
                    CASE WHEN estado_publicado IS NULL THEN NULL ELSE ? END,
                estado_fuente =
                    CASE WHEN estado_publicado IS NULL THEN NULL ELSE ? END,
                estado_hash_fuente =
                    CASE WHEN estado_publicado IS NULL THEN NULL ELSE ? END,
                requisitos_leido_en =
                    CASE WHEN requisitos IS NULL THEN NULL ELSE ? END,
                requisitos_fuente =
                    CASE WHEN requisitos IS NULL THEN NULL ELSE ? END,
                requisitos_hash_fuente =
                    CASE WHEN requisitos IS NULL THEN NULL ELSE ? END,
                estado = 'activa',
                estado_vigencia = NULL,
                motivo_vigencia = NULL,
                fecha_actualizada = ?
            WHERE url_normalizada = ?
            """,
            (
                leido_en,
                fuente,
                hash_contenido,
                leido_en,
                fuente,
                hash_contenido,
                leido_en,
                fuente,
                hash_contenido,
                _utc_now(),
                url_normalizada,
            ),
        )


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
