# Crash Harness v1 — Patch Notes

## Added

- `plugpull.runtime.EffectRuntime`: framework-independent API for durable run/
  intent preparation, fenced claims, lease expiry, and conservative provider
  lookup reconciliation.
- `plugpull.harness.controller`: starts and monitors child workers, performs a
  real OS process kill at the crash point, starts recovery workers, and stores a
  JSON run report.
- `plugpull.harness.worker`: naive and protected synthetic refund workloads.
- `plugpull.harness.scorer`: scores scenarios strictly from independent Oracle
  truth, not SUT output.
- CLI entry point: `python -m plugpull.harness`.
- Unit and integration tests for runtime reconciliation, fail-closed behavior,
  worker restart, duplicate-effect detection, and Oracle-truth scoring.
- `docs/CRASH_HARNESS.md` and finding `PP-CRASH-001`.

## Existing interfaces preserved

- No change to the SQLite schema or Storage protocol.
- Core/runtime dependency boundary remains framework-independent.
- Oracle remains a separate service and database.

## Verification in the build container

- `python -m compileall -q src/plugpull tests`: passed.
- `python -m pytest -q --ignore=tests/property`: **124 passed**.
- `python -m plugpull.harness --help`: passed.
- AST parse and 100-character line scan: passed.

The Hypothesis property-test module was not run in this container because
`hypothesis` is not installed here. Ruff, mypy, and import-linter executables
were also unavailable in this container, so those gates are not claimed as
passed. Run the full project checks after installing `.[dev,oracle]` locally.

## Important experiment boundary

The Oracle's post-commit `599` is currently a deterministic simulation marker,
not a real TCP reset. The controller performs a real OS-level worker process
kill immediately after the marker event, before completion is persisted. The
protected case depends on strong provider lookup and fails closed to
`NEEDS_HUMAN` when lookup evidence is absent, partial, malformed, mismatched,
or duplicated. This is not a general exactly-once guarantee.
