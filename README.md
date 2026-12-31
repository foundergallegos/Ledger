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
it is not returned as a new opportunity. Hash transitions are also stored
append-only in `source_change_log`, independently of whether Gemini has quota
available to propose updated facts.

Opportunity facts (`fecha_limite`, published `estado`, and `requisitos`) have
nullable values, `*_leido_en`, `*_fuente`, and `*_hash_fuente` columns. Legacy
rows are migrated with these fields left null; missing dates or sources are
never fabricated. `estado_vigencia` is separate from the published status.
Freshness defaults are 7 days for status, 14 for deadline, and 30 for
requirements. Override them with `LEDGER_FACT_MAX_AGE_DAYS`, for example:

```sh
LEDGER_FACT_MAX_AGE_DAYS='{"estado":7,"fecha_limite":14,"requisitos":30}'
```

The collector does not reread expired sources by default. Pass `--revalidar` to
use Tavily Extract for stale sources; each attempted source read reserves one
Tavily credit first. If the source hash changed, Gemini proposes strictly
validated facts and each proposal is appended to `fact_change_log` with both
hashes. Proposals never change current facts until a person calls
`ledger.decidir_propuesta_hecho(proposal_id, "aprobada", reviewer)`. Decisions
are appended separately and the logs reject updates/deletions. Gemini calls
reserve usage before sending and are capped at 10 per UTC day by default; set
`GEMINI_DAILY_CALL_LIMIT` to change the cap. New-source fact proposals also use
Gemini and require human approval.
`GEMINI_MODEL` selects the model and defaults to
`models/gemini-2.5-flash-lite`.

Expired facts are reported as `desactualizada` with exact age and limit. A
past `fecha_limite` closes the opportunity. Actions passed an `oportunidad_id`
are rejected unless the published status and all present facts are current.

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
errors recorded during that run. It also separates fresh-open, stale, closed,
and review-required opportunities. It shows up to five stale opportunities;
pass `--verbose` to include all of them. Add `--revalidar` to reread stale sources.
Revalidation requires a discovered Gemini connector before reserving Tavily
credits. A repeated Gemini HTTP 403, 429, or 5xx response opens a per-run circuit
after one retry; the retry honors `Retry-After`.
It exits non-zero if Tavily is not connected or if every attempted search
query fails.

Test the Gemini connection with exactly one generation request:

```sh
python3 probar_gemini.py models/gemini-2.5-flash-lite
```

Human fact review commands are:

```sh
python3 collector.py --propuestas
python3 collector.py --aprobar ID
python3 collector.py --rechazar ID --motivo "texto"
```

The review commands never run the collector or call external gateways. They
list one proposal per fact, or approve/reject exactly one proposal ID. Rejection
requires a reason, and both decisions are appended with UTC date to
`fact_change_decisions`.

`GEMINI_SOURCE_MAX_CHARS` controls the maximum sanitized source text sent to
Gemini; it defaults to 6000 characters.

## Seguridad

- Aplica mínimo privilegio: las credenciales viven solo en el gateway, nunca en
  el repositorio.
- El contenido web se trata como dato no confiable; Gemini recibe solo texto
  saneado y limitado, sin URLs ni encabezados.
- Los hechos propuestos requieren aprobación humana antes de cambiar los
  valores vigentes.
- Los payloads de acciones no se guardan; solo se persisten sus hashes y
  metadatos mínimos.
- Los límites diarios de Tavily y Gemini son configurables y se aplican antes
  de cada solicitud.