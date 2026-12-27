# SQLite Concurrency Architecture Benchmark v1

## Purpose

Compare SQLite connection lifecycle and writer coordination under the same
protected-runtime workload. The benchmark does not change PlugPull's storage
semantics, preparation transaction, lease/fencing rules, provider idempotency,
or FULL durability setting.

## Strategies

The benchmark runs the Cartesian product of two choices:

### Connection lifecycle

- `ephemeral`: open/configure/close a SQLite connection for each storage context.
- `thread_local`: reuse one SQLite connection per calling worker thread. Connections
  use `check_same_thread=False` only so the controller can close them after all
  worker threads have stopped. Normal access remains thread-local. Call
  `SQLiteStorage.close()` after all workers finish.

### Writer coordination

- `sqlite_native`: rely on SQLite WAL locking and the configured busy timeout.
- `process_gate`: acquire a process-wide, per-canonical-database-path reentrant
  writer gate before `BEGIN IMMEDIATE`. This reduces simultaneous local writer
  lock attempts, but does not coordinate other processes or hosts; SQLite still
  protects the database across process boundaries.

The required baseline is `ephemeral+sqlite_native`. The default experiment
compares all four combinations:

1. `ephemeral+sqlite_native`
2. `ephemeral+process_gate`
3. `thread_local+sqlite_native`
4. `thread_local+process_gate`

## Instrumentation

`SQLiteStorage.diagnostics_snapshot()` records:

- connections opened, connection contexts, connection reuse, and maximum active
  connection contexts;
- transaction attempts, started transactions, commits, and rollbacks;
- SQLite busy/locked errors;
- connection-open latency;
- process-gate wait latency;
- SQLite `BEGIN IMMEDIATE` wait latency;
- commit latency;
- total transaction duration.

`pragma_snapshot()` records effective `journal_mode`, `synchronous`,
`busy_timeout`, page size, and WAL auto-checkpoint page threshold.
`checkpoint_passive()` records a non-blocking PASSIVE checkpoint result (busy,
log frames, checkpointed frames) and WAL file sizes before/after.

## Execution and scoring

Each architecture/concurrency pair gets a separate database. All workers within
that pair share one `SQLiteStorage` instance and one database. Warmup requests are
sent first; the independent Effect Oracle is reset before measured requests.

Each protected operation executes the same runtime path:

1. atomic durable intent and policy preparation;
2. fenced execution claim;
3. provider HTTP request with a stable idempotency key;
4. durable completion.

The independent Oracle scores the measured workload. A run passes only when all
expected operations complete, the Oracle observes exactly one request and one
provider effect per expected logical ID, there are no unexpected logical IDs,
there are no SQLite busy errors, and the post-workload passive checkpoint reports
no busy readers/writers.

## CLI

With the Effect Oracle running:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness `
    --sqlite-architecture-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs `
    --concurrency-levels 1,10,50,100 `
    --operations-per-worker 5 `
    --warmup-operations-per-worker 1 `
    --startup-samples 5 `
    --sqlite-busy-timeout-ms 30000 `
    --sqlite-connection-modes ephemeral,thread_local `
    --sqlite-writer-coordinations sqlite_native,process_gate `
    --seed 20261228
```

For a small smoke test, use `--concurrency-levels 1,3` and
`--operations-per-worker 1`.

## Interpretation

Compare throughput, total p50/p95/p99, prepare/claim/provider/completion p95,
connection-open p95, writer-gate wait p95, SQLite begin wait p95, commit p95,
transaction duration p95, connection count, busy errors, and WAL checkpoint
statistics.

A process gate can improve tail latency by avoiding a thundering herd of local
`BEGIN IMMEDIATE` attempts while leaving the serialized write throughput ceiling
unchanged. Thread-local reuse may reduce connection setup/PRAGMA cost, but keeps
connections open and requires explicit lifecycle management. Neither strategy is
assumed to win; the report labels the highest-throughput strategy at the maximum
tested concurrency as the fastest observed candidate, not as a general
recommendation. Results apply only to the tested host, filesystem, Python/SQLite
build, workload, and concurrency range.

The benchmark does not prove multi-process performance, network-filesystem
suitability, or multi-host coordination. Run a separate process-level benchmark
before making those claims.

## Durability constraints

All compared strategies retain:

- WAL journal mode;
- `synchronous=FULL`;
- `BEGIN IMMEDIATE` for write transactions;
- existing transaction boundaries and event writes;
- existing provider idempotency and reconciliation behavior.

The process gate is an optimization of in-process lock scheduling only. It does
not replace SQLite's database locks and is never treated as a correctness boundary.
