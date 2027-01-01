# PlugPull Performance Optimization v3 — Serialized SQLite Writer

## Summary

Adds an opt-in, bounded, single-owner SQLite writer queue. The default storage
strategy remains `sqlite_native`; no existing deployment changes behavior
unless it explicitly selects `dedicated_queue`.

## Implementation

- New `SQLiteWriterQueue` owns one SQLite connection on one dedicated,
  non-daemon writer thread.
- Write transactions are FIFO-admitted and retain exclusive queue ownership
  from `BEGIN IMMEDIATE` through `COMMIT`/`ROLLBACK`; statements from different
  transactions cannot interleave on the owned connection.
- Queue admission is bounded and times out rather than growing memory without
  limit. The active transaction can submit a reserved continuation command so
  it can always finish or roll back even when the waiting queue is full.
- Each transaction retains its own durable commit boundary. Independent
  transactions are not combined into one commit. `executemany` is a single
  queue command within the caller's transaction.
- Writer connection uses `foreign_keys=ON`, `synchronous=FULL`, and configured
  busy timeout. WAL remains configured by storage initialization.
- Diagnostics include queue depth, backpressure events, admission wait, queue
  wait, command service time, connection-open time, transaction counts,
  executemany counts, and writer connection identity.
- Queue shutdown stops admission, drains accepted work, and closes the
  connection on its owning thread. Callers must close storage instances.
- The queue is process-local. SQLite locking remains authoritative across
  processes; this is not a distributed lock.

## Integration

- `SQLiteStorage` accepts `writer_coordination="dedicated_queue"`,
  `writer_queue_capacity`, and `writer_queue_admission_timeout_seconds`.
- Existing modes (`sqlite_native`, `process_gate`) and default behavior are
  preserved.
- Architecture benchmark now compares six combinations: ephemeral/thread-local
  connections × sqlite_native/process_gate/dedicated_queue.
- Fault Matrix and Reliability Benchmark CLI paths can explicitly select
  `sqlite_native` or `dedicated_queue`.
- A dedicated writer integration test exercises representative crash
  boundaries, including during-completion process kill and after-completion
  recovery. The full nine-case matrix remains available through the CLI.

## Commands for Windows validation

Quality gates:

```powershell
.\.venv\Scripts\python.exe -m ruff format .
.\.venv\Scripts\python.exe -m ruff check .
.\.venv\Scripts\python.exe -m mypy src/plugpull
.\.venv\Scripts\lint-imports.exe
.\.venv\Scripts\python.exe -m pytest -q
```

Six-architecture benchmark:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness `
    --sqlite-architecture-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs `
    --concurrency-levels 1,10,50,100 `
    --operations-per-worker 5 `
    --warmup-operations-per-worker 1 `
    --startup-samples 5 `
    --sqlite-connection-modes ephemeral,thread_local `
    --sqlite-writer-coordinations sqlite_native,process_gate,dedicated_queue `
    --sqlite-writer-queue-capacity 128 `
    --sqlite-writer-queue-admission-timeout 30 `
    --seed 20261229
```

Full nine-case matrix with the dedicated writer:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness `
    --fault-matrix `
    --sqlite-writer-coordination dedicated_queue `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs
```

## Validation performed in the build workspace

- `python -m compileall -q src tests`: passed.
- Unit + Oracle + conformance: **184 passed**.
- SQLite failpoint integration: **5 passed**.
- SQLite architecture benchmark integration (six strategies): **1 passed**.
- Dedicated writer Fault Matrix integration (three representative cases):
  **1 passed**.
- Existing crash harness integration: **1 passed**.
- Scalability benchmark integration: **1 passed**.
- CLI help/option registration verified.

### Validation limitations

- Ruff, Mypy, Hypothesis and import-linter were unavailable in this build
  container. They must be run in the project's Windows virtual environment.
- The full nine-case Fault Matrix integration run using the dedicated writer
  intermittently stalled in the build container. Representative dedicated
  writer crash cases passed individually, including the mid-completion
  transaction kill. The full nine-case dedicated-writer matrix is therefore
  an explicit Windows acceptance gate, not a result claimed as already passed.
- Some existing process-based integration tests also intermittently stall when
  invoked in this container; the integration tests listed above passed when
  run individually.

## Decision policy

The dedicated writer remains opt-in. Do not change the default to
`dedicated_queue` until the Windows six-architecture benchmark and full nine-case
Fault Matrix pass, and repeated results show a stable advantage over the simpler
thread-local/native strategy. Preserve `synchronous=FULL` and SQLite's native
locking semantics.
