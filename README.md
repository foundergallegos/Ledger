# Ledger

`ledger.py` provides SQLite persistence for seen opportunities, idempotent actions,
approvals, and errors using only the Python standard library. By default, the
database is `ledger.sqlite3` beside the module. Each public function accepts an
optional `db_path` argument for selecting another SQLite file.

`registrar_visto()` returns `False` when the normalized URL or content hash was
already stored. `registrar_accion()` returns `False` for a repeated action with
identical data and raises `ValueError` if an existing action ID is reused with
different data. URL normalization removes `utm_*` query parameters and fragments.

Run the tests with `python -m unittest discover -s tests`.