# Serialized SQLite writer architecture (Performance Optimization v3)

## Status

The dedicated writer is an **opt-in benchmark and runtime strategy**. The default
remains `sqlite_native`; this milestone does not silently change existing
storage deployments.

## Architecture

`SQLiteWriterQueue` owns one SQLite connection on one dedicated, non-daemon
writer thread. Callers submit synchronous commands and wait for detached
cursor snapshots. A write transaction receives a unique transaction ID. Once
its `BEGIN IMMEDIATE` command is accepted, the queue keeps that transaction as
the active owner until `COMMIT` or `ROLLBACK`; commands from other transactions
cannot interleave with it.

The queue is process-local. SQLite's WAL locking and busy timeout remain the
correctness authority across processes. A process gate or writer queue is not
a distributed lock and does not coordinate separate hosts.

## Bounded admission and backpressure

The queue has a configurable waiting capacity (default 128). New transaction
commands wait for capacity up to `writer_queue_admission_timeout_seconds`
(default 30 seconds), then fail with `TimeoutError` rather than growing memory
without bound. Backpressure count, admission wait, queue wait, service time, and
maximum observed depth are exposed in `SQLiteStorage.diagnostics_snapshot()`.

The active transaction is allowed one continuation command beyond the waiting
capacity. This reserved slot is required so a transaction that already owns the
writer can submit its next statement or its commit/rollback even when other
transactions fill the waiting queue. Because calls are synchronous, at most
one active-transaction continuation command is outstanding; maximum observed
pending depth is therefore bounded by `capacity + 1`.

## Transaction and durability semantics

- `BEGIN IMMEDIATE` starts each transaction on the writer-owned connection.
- Statements from different transactions never interleave.
- Each transaction retains its own commit boundary; independent transactions
  are **not** combined into one commit.
- `executemany()` packages its parameter set into one queue command, but does
  not merge independent transactions.
- The writer connection uses `foreign_keys=ON`, `synchronous=FULL`, and the
  configured busy timeout. `SQLiteStorage.initialize()` configures the
  database in WAL mode before the writer thread starts.
- Failpoints before, during, and after commit retain the existing semantics:
  pre-commit failure rolls back; after-commit failure leaves the durable write.
- A hard process exit terminates the writer thread with the process. SQLite WAL
  recovery determines whether an open transaction committed; it does not
  depend on Python cleanup handlers running.

## Lifecycle

The writer starts lazily on the first queued transaction. `SQLiteStorage.close()`
rejects new work, requires that no storage connection or transaction contexts
are active, drains the writer queue, stops the thread, and closes the SQLite
connection on its owning thread. Callers must close storage instances when
finished. A close timeout is surfaced as an error; it is not silently ignored.

## Diagnostics

`SQLiteStorage.diagnostics_snapshot()` includes a `writer_queue` object when
`writer_coordination="dedicated_queue"`, with:

- submitted/completed command counts;
- begun, committed, and rolled-back transaction counts;
- backpressure events and admission-wait distribution;
- queue-wait and command-service distributions;
- maximum queue depth and configured capacity;
- writer thread identity and writer connection count;
- `executemany` call and row counts.

The normal storage diagnostics also include the writer-owned connection-open
sample so architecture benchmarks can compare connection setup consistently.

## Selecting the strategy

Compare all current combinations with the architecture benchmark:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness --sqlite-architecture-benchmark `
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

The benchmark produces six combinations. It reports the queue's backpressure,
queue wait, and service distributions alongside SQLite begin/commit latency,
Oracle truth, and WAL checkpoint data.

## Crash matrix validation

To exercise all nine crash/reconciliation cases with the dedicated writer:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness --fault-matrix `
    --sqlite-writer-coordination dedicated_queue `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs
```

The expected policy remains unchanged: strong provider lookup may reconcile a
unique matching committed effect; eventual or unsupported lookup is
inconclusive and resolves to `NEEDS_HUMAN`. The writer queue must not cause an
extra provider request or provider-side effect.

## Limitations and decision policy

- This is a single-process SQLite writer. Multi-process workloads still rely on
  SQLite file locking; multi-host workloads need a different storage service.
- One writer thread can become a throughput ceiling when transaction service
  time dominates. Queue capacity changes backpressure and memory bounds; it
  does not increase writer parallelism.
- The process is intentionally conservative: queue admission timeout is an
  operation failure, not an automatic retry of an external effect.
- `executemany` batches statements within one transaction. This version does
  not batch independent transactions or acknowledge writes before durable
  commit.
- The default strategy remains SQLite-native coordination until repeated
  benchmarks and the complete crash matrix justify changing it.
