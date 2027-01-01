# PlugPull Day 2 patch: SQLite Storage Conformance v1

## Apply

Extract this archive at the repository root, preserving the directory tree.
It intentionally contains only new or replaced source, test, and documentation
files. It does not replace `pyproject.toml`, `.gitignore`, the README, or your
existing local test edits.

## Included

- `core.clock`: injectable clock contract and system clock.
- `core.errors`: explicit storage/domain exceptions.
- `core.types`: adds `ReconcileKind.FAILED` for explicit operator resolution.
- `storage.sqlite`: complete v1 implementation of the declared Storage protocol.
- `tests.conformance.test_storage_contract`: backend-neutral protocol tests.
- `tests.conformance.test_sqlite_storage_conformance`: SQLite-specific transaction,
  event-journal, budget, approval, concurrency, and integrity probes.
- ADR 0001 and follow-up open questions.

## Deliberate constraints

- SQLite is file-backed and single-host; it uses WAL, `synchronous=FULL`, and
  `BEGIN IMMEDIATE`.
- Effect IDs use the fixed UUIDv5 namespace recorded in ADR 0001. Review this
  permanent identifier decision before creating external/provider-side effects.
- Generic `NOT_EXECUTED` reconciliation is blocked until the settle window has
  elapsed; `BLIND` effects cannot be automatically retried.
- UNKNOWN effects can be looked up immediately. The settle window gates trusting
  a negative lookup, not querying the provider.
- Budget reservations are atomic with intent. Terminal success consumes holds;
  definite failure or denial releases them.
- This patch does not claim power-loss durability, Postgres conformance, a runtime
  executor, or a completed sweeper.

## Local verification

Run the full local quality gates after extraction. The authoring environment
executed the SQLite unit plus conformance suites (51 tests passed) and Python
bytecode compilation. Hypothesis, Ruff, mypy, and import-linter were not installed
in that environment, so they still need to run in the repository's development
virtual environment.
