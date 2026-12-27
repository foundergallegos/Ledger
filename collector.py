"""Collect new opportunities through the Sprite's Tavily connector."""

from datetime import datetime, timezone
from dataclasses import dataclass, field
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys
import time
from typing import Callable, Optional, Union
from urllib.request import Request, urlopen

import ledger


GATEWAY_LIST_URL = "http://sprite.internal/v1/gateway/list"
DEFAULT_DAILY_CREDIT_LIMIT = 5
DAILY_CREDIT_LIMIT_ENV = "TAVILY_DAILY_CREDIT_LIMIT"
MAX_RETRIES = 3
RETRY_DELAYS = (1, 2, 4)
SEARCH_DEPTH = "basic"

QUERIES = (
    "2026 international online hackathons for high school and university students",
    "2026 scholarships and grants for young programmers and computer science students",
    "2026 coding fellowships and developer training programs for youth",
    "2026 upcoming hackathons for teenagers and student programmers",
    "2026 programming mentorship and summer programs for young developers",
)

DatabasePath = Union[str, Path]


@dataclass
class CollectionSummary:
    credit_limit: int
    new_items: list[dict] = field(default_factory=list)
    duplicates_omitted: int = 0
    queries_attempted: int = 0
    queries_succeeded: int = 0
    queries_failed: int = 0
    credits_used_today: int = 0
    connector_connected: bool = True
    errors: list[tuple[str, str]] = field(default_factory=list)
    action_reviews: list[dict] = field(default_factory=list)
    opportunity_reviews: list[dict] = field(default_factory=list)


class _DailyCreditLimitReached(Exception):
    def __init__(self, last_error: Optional[Exception] = None):
        super().__init__("Tavily daily credit limit reached")
        self.last_error = last_error


def _request_json(url: str, payload: Optional[dict] = None) -> dict:
    data = None
    headers = {"Accept": "application/json"}
    method = "GET"
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
        method = "POST"

    request = Request(url, data=data, headers=headers, method=method)
    with urlopen(request, timeout=30) as response:
        body = response.read().decode("utf-8")
    result = json.loads(body)
    if not isinstance(result, dict):
        raise ValueError("La respuesta de Tavily/Sprites no es un objeto JSON")
    return result


def _discover_search_url(
    request_json: Callable[..., dict] = _request_json,
) -> str:
    gateway_list = request_json(GATEWAY_LIST_URL)
    connections = gateway_list.get("connections")
    if not isinstance(connections, list):
        raise ValueError("La lista del gateway no contiene 'connections'")

    matches = [
        connection
        for connection in connections
        if isinstance(connection, dict)
        and str(connection.get("provider", "")).casefold() == "tavily"
    ]
    if not matches:
        raise RuntimeError("Tavily no está conectado y autorizado para este Sprite")
    if len(matches) != 1:
        raise RuntimeError("Hay varios conectores Tavily; no se puede elegir uno automáticamente")

    connector = matches[0]
    gateway_base_url = connector.get("gateway_base_url")
    usage_snippet = connector.get("usage_snippet")
    if not isinstance(gateway_base_url, str) or not gateway_base_url.strip():
        raise ValueError("El conector Tavily no publicó gateway_base_url")
    if not isinstance(usage_snippet, str) or "/search" not in usage_snippet:
        raise ValueError("El usage_snippet de Tavily no confirma la ruta /search")

    base_url = gateway_base_url.rstrip("/")
    if base_url.endswith("/search"):
        return base_url
    return f"{base_url}/search"


def _daily_credit_limit(value: Optional[int]) -> int:
    if value is None:
        configured = os.environ.get(DAILY_CREDIT_LIMIT_ENV)
        value = DEFAULT_DAILY_CREDIT_LIMIT if configured is None else int(configured)
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError("El tope diario de créditos debe ser un entero positivo")
    return value


def _reserve_credit(db_path: DatabasePath, daily_limit: int) -> bool:
    today = datetime.now(timezone.utc).date().isoformat()
    connection = sqlite3.connect(db_path, timeout=5)
    try:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS tavily_daily_credits (
                fecha_utc TEXT PRIMARY KEY,
                creditos_usados INTEGER NOT NULL CHECK (creditos_usados >= 0)
            )
            """
        )
        connection.execute("BEGIN IMMEDIATE")
        row = connection.execute(
            "SELECT creditos_usados FROM tavily_daily_credits WHERE fecha_utc = ?",
            (today,),
        ).fetchone()
        used = 0 if row is None else row[0]
        if used >= daily_limit:
            connection.rollback()
            return False
        connection.execute(
            """
            INSERT INTO tavily_daily_credits (fecha_utc, creditos_usados)
            VALUES (?, 1)
            ON CONFLICT(fecha_utc)
            DO UPDATE SET creditos_usados = excluded.creditos_usados
                + tavily_daily_credits.creditos_usados
            """,
            (today,),
        )
        connection.commit()
        return True
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def _credits_used_today(db_path: DatabasePath) -> int:
    today = datetime.now(timezone.utc).date().isoformat()
    connection = sqlite3.connect(db_path, timeout=5)
    try:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS tavily_daily_credits (
                fecha_utc TEXT PRIMARY KEY,
                creditos_usados INTEGER NOT NULL CHECK (creditos_usados >= 0)
            )
            """
        )
        row = connection.execute(
            "SELECT creditos_usados FROM tavily_daily_credits WHERE fecha_utc = ?",
            (today,),
        ).fetchone()
        connection.commit()
        return 0 if row is None else row[0]
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def _search(
    search_url: str,
    query: str,
    db_path: DatabasePath,
    daily_limit: int,
    request_json: Callable[..., dict],
    sleep: Callable[[float], None],
) -> dict:
    last_error = None
    for attempt in range(MAX_RETRIES + 1):
        if not _reserve_credit(db_path, daily_limit):
            raise _DailyCreditLimitReached(last_error)
        try:
            response = request_json(
                search_url,
                {
                    "query": query,
                    "search_depth": SEARCH_DEPTH,
                    "max_results": 10,
                },
            )
            results = response.get("results")
            if not isinstance(results, list):
                raise ValueError("La respuesta de Tavily no contiene una lista 'results'")
            return response
        except Exception as exc:
            last_error = exc
            if attempt == MAX_RETRIES:
                raise
            sleep(RETRY_DELAYS[attempt])

    raise AssertionError("unreachable")


def _record_error(
    summary: CollectionSummary,
    component: str,
    message: str,
    db_path: DatabasePath,
) -> None:
    ledger.error(component, message, db_path)
    summary.errors.append((component, message))


def collect_report(
    db_path: DatabasePath = ledger.DB_PATH,
    daily_credit_limit: Optional[int] = None,
    request_json: Callable[..., dict] = _request_json,
    sleep: Callable[[float], None] = time.sleep,
) -> CollectionSummary:
    """Collect new opportunities and return run statistics for the CLI."""
    daily_limit = _daily_credit_limit(daily_credit_limit)
    summary = CollectionSummary(credit_limit=daily_limit)
    summary.action_reviews = ledger.recuperar_acciones_pendientes(db_path)
    summary.opportunity_reviews = ledger.oportunidades_requieren_revision(db_path)
    try:
        search_url = _discover_search_url(request_json)
    except Exception as exc:
        summary.connector_connected = False
        _record_error(
            summary,
            "collector.tavily.connector",
            str(exc),
            db_path,
        )
        summary.credits_used_today = _credits_used_today(db_path)
        summary.opportunity_reviews = ledger.oportunidades_requieren_revision(db_path)
        return summary

    for query_number, query in enumerate(QUERIES, start=1):
        component = f"collector.tavily.query_{query_number}"
        summary.queries_attempted += 1
        try:
            response = _search(
                search_url,
                query,
                db_path,
                daily_limit,
                request_json,
                sleep,
            )
            for item in response["results"]:
                if not isinstance(item, dict):
                    raise ValueError(
                        f"Resultado inválido en la consulta {query_number}"
                    )
                url = item.get("url")
                title = item.get("title")
                if not isinstance(url, str) or not isinstance(title, str):
                    raise ValueError(
                        f"Resultado sin URL o título en la consulta {query_number}"
                    )
                content = item.get("content")
                if content is not None and not isinstance(content, str):
                    raise ValueError(
                        f"Contenido inválido en la consulta {query_number}"
                    )
                content_hash = (
                    hashlib.sha256(content.encode("utf-8")).hexdigest()
                    if content is not None
                    else None
                )
                observation = ledger.registrar_observacion(
                    url,
                    content_hash,
                    title,
                    db_path,
                )
                if observation == "duplicada":
                    summary.duplicates_omitted += 1
                elif observation == "requiere_revision":
                    summary.duplicates_omitted += 1
                elif observation == "nueva":
                    summary.new_items.append(item)
                else:
                    raise ValueError("Estado de observación desconocido")
            summary.queries_succeeded += 1
        except _DailyCreditLimitReached as exc:
            if exc.last_error is not None:
                summary.queries_failed += 1
                _record_error(summary, component, str(exc.last_error), db_path)
            else:
                summary.queries_attempted -= 1
            break
        except Exception as exc:
            summary.queries_failed += 1
            _record_error(summary, component, str(exc), db_path)
            continue

    summary.credits_used_today = _credits_used_today(db_path)
    summary.opportunity_reviews = ledger.oportunidades_requieren_revision(db_path)
    return summary


def collect(
    db_path: DatabasePath = ledger.DB_PATH,
    daily_credit_limit: Optional[int] = None,
    request_json: Callable[..., dict] = _request_json,
    sleep: Callable[[float], None] = time.sleep,
) -> list[dict]:
    """Return and persist only new search results, continuing after query failures."""
    summary = collect_report(db_path, daily_credit_limit, request_json, sleep)
    if not summary.connector_connected:
        raise RuntimeError(summary.errors[-1][1])
    return summary.new_items


def format_summary(summary: CollectionSummary) -> str:
    connector_status = "connected" if summary.connector_connected else "no conectado"
    lines = [
        "Resumen del colector Ledger",
        f"Conector Tavily: {connector_status}",
        f"Resultados nuevos ({len(summary.new_items)}):",
    ]
    if summary.new_items:
        lines.extend(
            f"- {item['title']}\n  {item['url']}" for item in summary.new_items
        )
    else:
        lines.append("- Ninguno")
    lines.extend(
        [
            f"Duplicados omitidos: {summary.duplicates_omitted}",
            (
                "Créditos usados hoy: "
                f"{summary.credits_used_today}/{summary.credit_limit}"
            ),
            f"Errores registrados en esta ejecución: {len(summary.errors)}",
            f"Acciones que requieren revisión: {len(summary.action_reviews)}",
            f"Oportunidades que requieren revisión: {len(summary.opportunity_reviews)}",
            (
                f"Consultas: {summary.queries_succeeded} exitosas, "
                f"{summary.queries_failed} fallidas "
                f"({summary.queries_attempted}/{len(QUERIES)} intentadas)"
            ),
        ]
    )
    if summary.errors:
        lines.extend(
            f"- {component}: {message}" for component, message in summary.errors
        )
    for action in summary.action_reviews:
        lines.append(
            f"- Acción {action['action_id']} ({action['tipo']})"
            f" oportunidad={action['oportunidad_id'] or '-'}"
            f" destinatario={action['destinatario_enmascarado'] or '-'}"
        )
    for opportunity in summary.opportunity_reviews:
        lines.append(f"- {opportunity['titulo']}: {opportunity['url']}")
    return "\n".join(lines)


def main() -> int:
    try:
        summary = collect_report()
    except Exception as exc:
        ledger.error("collector.cli", str(exc))
        print(f"Error al ejecutar el colector: {exc}", file=sys.stderr)
        return 1

    print(format_summary(summary))
    if not summary.connector_connected:
        return 1
    if (
        summary.queries_attempted > 0
        and summary.queries_failed == summary.queries_attempted
    ):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
