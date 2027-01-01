# Storage Differential Reliability V2

## Purpose

V2 extends Storage Differential Reliability V1 from four deterministic semantic
scenarios to a repeatable fault-injection and concurrency matrix. Each repetition
runs the same seed-derived workload against an isolated SQLite database and an
isolated PostgreSQL schema, then compares normalized semantic outcomes.

This is a database-contract benchmark, not a replacement for the process-crash,
provider-oracle, or real-agent harnesses. The failpoint `RAISE` actions exercise
transaction rollback and the exception-after-commit acknowledgement boundary;
they do not claim to simulate a power loss, a process kill, or a network partition.

## Matrix

Each seed executes 21 cases.

| Group | Cases | What is verified |
|---|---:|---|
| Intent | 2 | Mid-transaction rollback removes effect, event and budget reservation; after-commit acknowledgement loss leaves one idempotently discoverable intent and one budget hold. |
| Execution claim | 2 | Mid-transaction rollback leaves no claim, attempt or event; after-commit acknowledgement loss leaves the persisted claim recoverable by its fence. |
| Completion | 2 | Mid-transaction rollback restores EXECUTING state, open attempt and HELD budget; after-commit acknowledgement loss preserves COMMITTED state and exactly-once budget consumption. |
| Lease sweeper | 2 | Mid-transaction rollback preserves the live lease; after-commit acknowledgement loss preserves UNKNOWN state and the expiry event. |
| Reconciliation claim | 2 | Mid-transaction rollback leaves no reconciliation lease; after-commit acknowledgement loss leaves a discoverable reconciliation fence. |
| Reconciliation resolution | 2 | Mid-transaction rollback preserves UNKNOWN; after-commit acknowledgement loss preserves the NOT_EXECUTED transition. |
| Concurrent execution claims | 3 | Worker counts 2, 4 and 8 produce exactly one winner, with all competitors denied and one committed attempt. |
| Concurrent completion and budget finalization | 3 | Worker counts 2, 4 and 8 submit the same fenced completion concurrently; exactly one completion and one budget-consumption event are committed. |
| Concurrent budget reservations | 3 | Worker counts 2, 4 and 8 compete for a shared budget; the accepted reservation count is bounded by the configured limit and aggregate holds reconcile. |

**Total: 21 cases per seed.** The default three repetitions execute 63 cross-backend
comparisons. Repetition seeds are consecutive values beginning with `--seed`.

## Compared evidence

Fault cases compare normalized effect state/version/fence/attempt metadata,
attempt outcomes, event type/order/state transitions/payloads, budget totals and
hold states, and the storage integrity report. Worker identities are normalized
because the winning thread is nondeterministic; actor presence and fencing
outcomes remain compared.

Concurrency cases compare deterministic aggregate invariants rather than which
thread wins. Timings are reported separately as descriptive measurements and do
not affect parity status. The report includes per-repetition SQLite/PostgreSQL
timings, median, and nearest-rank p95.

## Run

Start the project's PostgreSQL service and set the DSN:

```powershell
docker compose -f docker/postgres-compose.yml up -d
$env:PLUGPULL_TEST_POSTGRES_DSN = "postgresql://plugpull:plugpull_dev_only@127.0.0.1:54329/plugpull"
```

Run the matrix:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness.storage_differential_v2 `
    --seed 20261229 `
    --repetitions 3 `
    --output artifacts/storage-differential-v2/report.json
```

A successful default run reports **63/63 passed, 0 mismatched**. Any failed case
causes a non-zero process exit code and includes field-level differences or
backend execution errors in the JSON report. The runner uses temporary SQLite files
and uniquely named PostgreSQL schemas; each PostgreSQL schema is dropped after its
repetition.

For a quick diagnostic run, use `--repetitions 1`. Such a run executes 21 cases
and is useful for debugging, but the default three-repetition run is the
acceptance run for the milestone.

## Safety and interpretation

- Use a development/test PostgreSQL database. The runner creates and drops
  uniquely named schemas in that database.
- Do not pass production credentials in command-line arguments; use the
  environment variable or a local secret manager.
- Keep the generated report under `artifacts/storage-differential-v2/` as
  reproducibility evidence. It contains normalized test data, not DSN values.
- A pass demonstrates parity for the enumerated transaction and concurrency
  schedules only. It does not prove correctness for arbitrary interleavings,
  arbitrary process/network failures, or production-scale load.
- The concurrency cases assert bounded aggregate outcomes. They intentionally
  do not assert a particular winning thread.
