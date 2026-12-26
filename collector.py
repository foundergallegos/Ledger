"""Collect new opportunities through the Sprite's Tavily connector."""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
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


def collect(
    db_path: DatabasePath = ledger.DB_PATH,
    daily_credit_limit: Optional[int] = None,
    request_json: Callable[..., dict] = _request_json,
    sleep: Callable[[float], None] = time.sleep,
) -> list[dict]:
    """Return and persist only new search results, continuing after query failures."""
    daily_limit = _daily_credit_limit(daily_credit_limit)
    try:
        search_url = _discover_search_url(request_json)
    except Exception as exc:
        ledger.error("collector.tavily.connector", str(exc), db_path)
        raise

    new_items = []
    for query_number, query in enumerate(QUERIES, start=1):
        component = f"collector.tavily.query_{query_number}"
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
                if ledger.ya_visto(url, db_path=db_path):
                    continue
                if ledger.registrar_visto(url, None, title, db_path):
                    new_items.append(item)
        except _DailyCreditLimitReached as exc:
            if exc.last_error is not None:
                ledger.error(component, str(exc.last_error), db_path)
            break
        except Exception as exc:
            ledger.error(component, str(exc), db_path)
            continue

    return new_items
