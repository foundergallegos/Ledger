# Ledger

Ledger is a careful agent that watches the web for opportunities for young developers (hackathons, scholarships, fellowships, programs) and reports **only what is new**, with an auditable record of everything it did.

Built for Fly.io's Hack-mas by a 15yo dev from El Salvador.

## Why

Agents that run on their own fail in boring ways: they repeat themselves, act on stale information, crash halfway through an action, or spend money they shouldn't. Ledger is designed around those failures.

## What it does

- **Never repeats itself.** Every result is stored with a normalized URL and content hash. A second run reports zero new items.
- **Survives crashes.** Actions are written as `pendiente` before they run and `completada` after. On restart, anything left pending becomes `requiere_revision` and is never re-executed automatically.
- **Doubts its own memory.** Every fact (deadline, requirements, status) carries a source and the time it was read. Facts older than their limit (status 7 days, deadline 14, requirements 30) are shown as `desactualizada` with the exact age, never as open.
- **Keeps the history.** When a source changes, the old value stays in an append-only log. Nothing is silently overwritten.
- **Humans decide.** Gemini can only *propose* new fact values. A person approves or rejects each proposal from the CLI.
- **Spends carefully.** Daily caps for Tavily credits and Gemini calls. A circuit breaker stops Gemini calls after repeated failures and avoids spending Tavily credits when extraction can't be used.

## Architecture

- `ledger.py`: SQLite persistence (standard library only): seen items, observations, current facts, idempotent actions, approvals, errors, change logs.
- `collector.py`: runs five Tavily searches through the Fly Sprites gateway, filters junk URLs, checks freshness, and proposes fact updates with Gemini.
- `probar_gemini.py`: makes one Gemini call to check the connector and model.
- `tests/`: unit tests with simulated gateways. No real network calls.

Credentials never touch this repo. Tavily and Gemini are Fly Sprites connectors: the gateway attaches the key, so the code sends no `Authorization` header.

## Run it

Inside a Sprite with the Tavily and Gemini connectors enabled:
python3 -m unittest discover -s tests
TAVILY_DAILY_CREDIT_LIMIT=15 python3 collector.py
TAVILY_DAILY_CREDIT_LIMIT=15 python3 collector.py --revalidar
python3 collector.py --propuestas
python3 collector.py --aprobar ID
python3 collector.py --rechazar ID --motivo "reason"


Add `--verbose` to list every stale opportunity. Set `GEMINI_MODEL` to choose the model. To check the connector, run `python3 probar_gemini.py models/MODEL`.

`--revalidar` is off by default because it spends credits.

## Security model

- Least privilege: credentials live in the connector gateway, not in code or `.env` files.
- Web content is untrusted. It is sent to Gemini only as data, size-limited, and the output must match a strict schema.
- Gemini output never changes a current fact without human approval.
- Action payloads are never stored, only a SHA-256 hash and non-sensitive metadata.
- Every decision, error and source change is logged with a timestamp.

## Tested

`python -m unittest discover -s tests` runs 37 tests covering deduplication, crash recovery, freshness rules, approvals, credit limits, the circuit breaker, URL filtering and the CLI. A second live run against Tavily returned 0 new results and 50 duplicates skipped.

## Honest limits

- Opportunities found in search results need review: pages can be generic lists, not specific programs.
- Facts only get structured values after Gemini proposes them and a person approves.
- Built in one week for a hackathon.

## Built with
Python, SQLite, Fly.io Sprites, Tavily, Google Gemini. Made by [@foundergallegos](https://github.com/foundergallegos).