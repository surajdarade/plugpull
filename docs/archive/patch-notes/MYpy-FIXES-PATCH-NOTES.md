# Mypy fixes v1

This patch addresses the four mypy diagnostics reported after Crash Harness v1.

- `harness/scorer.py`: validates Oracle JSON container shapes with explicit branches,
  narrows the mapping/list types, and counts matching requests with an explicit loop.
- `storage/sqlite.py`: narrows the SQLite `fetchone()` result to `sqlite3.Row | None`
  at the query boundary using `typing.cast`, retaining the existing not-found check.

No runtime behavior or persisted schema is intentionally changed.
