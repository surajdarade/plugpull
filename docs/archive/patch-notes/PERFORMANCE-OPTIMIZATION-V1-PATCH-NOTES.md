# PlugPull Performance Optimization v1 — Patch Notes

## Goal

Reduce the SQLite writer-lock and FULL-synchronous commit work in the hot
`EffectRuntime.prepare()` path, based on the Reliability Benchmark v2 result
where prepare p95 increased sharply as concurrency rose.

## Root cause

Before this patch, `EffectRuntime.prepare()` made four sequential Storage calls:

1. `begin_run()`
2. `record_intent()`
3. `record_policy_decision()`
4. `record_intent()` again to read the current durable state

Each call acquired its own `BEGIN IMMEDIATE` transaction and opened a new
connection. The first three calls performed durable writes; the final readback
still acquired SQLite's writer reservation despite making no changes.

## Changes

- Added `Storage.prepare_effect()` to the backend-neutral Storage protocol.
- Added `SQLiteStorage.prepare_effect()` to admit the run, idempotently create or
  retrieve the effect intent, and persist the first-wins policy decision in one
  transaction.
- Routed `EffectRuntime.prepare()` through that composite atomic operation.
- Extracted the intent and policy SQL logic into transaction-scoped private
  helpers. The standalone `begin_run()`, `record_intent()`, and
  `record_policy_decision()` APIs retain their existing semantics and their
  individual failpoint boundaries.
- Added atomic preparation failpoints:
  - `runtime.prepare.before_txn`
  - `runtime.prepare.mid_txn`
  - `runtime.prepare.after_commit`
- Removed a redundant `PRAGMA busy_timeout` on every connection. The
  `sqlite3.connect(timeout=...)` argument already configures the busy handler;
  a unit test verifies the effective pragma value remains correct.
- Added `prepare_path` provenance to the v2 scalability report, identifying the
  one-transaction strategy and previous four transaction boundaries.

## Durability and correctness semantics

- Run admission, intent creation, and first-wins policy persistence now commit
  together under the existing `synchronous=FULL` setting.
- A failure before commit rolls back all preparation records.
- A failure after commit leaves the run, effect, and policy decision durable.
- Event order remains `RUN_BEGAN`, `INTENT_RECORDED`, then the policy event.
- Argument conflicts still append and commit `ARGS_CONFLICT` before raising.
- Repeated preparation remains idempotent and preserves the first stored policy
  decision.
- Denial and approval-required decisions continue to set their respective
  states.
- The optimization does not change provider idempotency, reconciliation, or
  exactly-once guarantees.

## Transaction reduction

The hot path now uses one `BEGIN IMMEDIATE` boundary instead of four per call
(75% fewer writer-reservation acquisitions). The three durable preparation
writes are included in one FULL-synchronous commit, and the writer-locked
readback is removed.

## Validation performed in the build workspace

- `compileall` for source and tests: passed.
- Unit + conformance + Oracle suites: 147 passed.
- SQLite failpoint integration: 5 passed.
- Crash harness integration: 1 passed.
- Fault matrix integration: 1 passed.
- Reliability benchmark integration: 1 passed.
- Scalability benchmark integration: 1 passed.
- New tests verify one transaction per runtime preparation, event ordering,
  idempotency/first-wins policy, denial and approval-required states, committed
  argument-conflict events, rollback before commit, and durability after commit.
- Hypothesis, Ruff, and Mypy were unavailable in the build container. The
  property suite and those static checks require validation in the user's
  Windows virtual environment.

## Preliminary A/B observation

A one-run, same-container comparison of the old four-boundary orchestration and
new atomic preparation showed prepare p95 improvements at concurrency 1, 10,
and 100, but a regression at concurrency 50. Throughput changes were also
mixed. These results are exploratory and noisy, not a performance claim. The
Windows user benchmark must be rerun with the same configuration and compared
against the saved `reliability-benchmark-v2-windows-20261227.json` baseline.

## Overlay contents

- Modified `src/plugpull/core/storage.py`
- Modified `src/plugpull/runtime/engine.py`
- Modified `src/plugpull/storage/sqlite.py`
- Modified `src/plugpull/harness/scaling.py`
- Modified `tests/unit/test_sqlite_storage.py`
- Modified `tests/integration/test_sqlite_failpoint_hooks.py`
- Added `tests/unit/test_runtime_prepare_atomic.py`
- Modified `docs/RELIABILITY_BENCHMARK_V2.md`
- Added `docs/PERFORMANCE_OPTIMIZATION_V1.md`
- Modified `README.md`
- Modified `CHANGELOG.md`
