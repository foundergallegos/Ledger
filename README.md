# Ledger

`ledger.py` provides SQLite persistence for seen opportunities, idempotent actions,
approvals, and errors using only the Python standard library. By default, the
database is `ledger.sqlite3` beside the module. Each public function accepts an
optional `db_path` argument for selecting another SQLite file.

`registrar_visto()` returns `False` when the normalized URL or content hash was
already stored. `registrar_accion()` returns `False` for a repeated action with
identical data and raises `ValueError` if an existing action ID is reused with
different data. URL normalization removes `utm_*` query parameters and fragments.

Actions can be run through `ledger.ejecutar_accion()`: it stores a SHA-256 hash
and non-sensitive metadata in `actions` with status `pendiente` before invoking
the callback, then marks successful actions `completada` with `completed_at`.
The raw payload is never persisted or included in action error messages.
`ledger.recuperar_acciones_pendientes()` changes crash-left pending actions to
`requiere_revision`; it never replays them. The collector runs recovery at
startup and displays recovered actions in its summary.

`items_seen` remains the initial seen-item index. `item_observations` stores
subsequent content-hash observations, while `opportunity_state` stores the
current hash and status separately. When a known URL's non-empty content hash
changes, its state becomes `requiere_revision` and the observation is recorded;
it is not returned as a new opportunity.

Run the tests with `python -m unittest discover -s tests`.

`collector.py` discovers an authorized Tavily connector through the Sprites 2
gateway and runs five basic searches. It records new URLs in `items_seen`, so
later runs return only unseen results. Tavily requests are counted by UTC day in
`tavily_daily_credits`; set `TAVILY_DAILY_CREDIT_LIMIT` to change the default
limit of 5 credits. Each basic search attempt, including retries, reserves one
credit before sending the request. Failed queries are retried up to three times
with 1, 2, and 4 second delays, recorded in `errors`, and followed by the next
query.

Run it from inside the Sprite with:

```sh
TAVILY_DAILY_CREDIT_LIMIT=15 python3 collector.py
```

The command prints new results, omitted duplicates, today's credit use, and
errors recorded during that run. It exits non-zero if Tavily is not connected
or if every attempted search query fails.