"""Send a single connectivity check through the Sprite Gemini gateway."""

import argparse
import json
import sys
from typing import Callable, Optional
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import collector


def probe(
    model: str,
    request_json: Callable[..., dict] = collector._request_json,
    open_url: Callable[..., object] = urlopen,
) -> tuple[int, str]:
    try:
        endpoint = collector.discover_gemini_endpoint(request_json, model)
    except Exception as exc:
        return 0, f"{type(exc).__name__}: {exc}"

    payload = {
        "contents": [
            {"role": "user", "parts": [{"text": "Responde solo: ok"}]}
        ]
    }
    request = Request(
        endpoint,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Accept": "application/json",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with open_url(request, timeout=30) as response:
            status = response.getcode()
            body = response.read().decode("utf-8", errors="replace")
    except HTTPError as exc:
        status = exc.code
        body = exc.read().decode("utf-8", errors="replace")
        exc.close()
    except Exception as exc:
        return 0, f"{type(exc).__name__}: {exc}"

    if status < 200 or status >= 300:
        return status, body
    try:
        result = json.loads(body)
        return status, collector._gemini_response_text(result)
    except (json.JSONDecodeError, ValueError, TypeError, KeyError):
        return status, body


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Envía una única solicitud de prueba al conector Gemini."
    )
    parser.add_argument("model", help="Modelo, por ejemplo models/gemini-2.5-flash-lite")
    args = parser.parse_args(argv)
    status, text = probe(args.model)
    print(f"HTTP {status}: {text[:200]}")
    return 0 if 200 <= status < 300 else 1


if __name__ == "__main__":
    raise SystemExit(main())
