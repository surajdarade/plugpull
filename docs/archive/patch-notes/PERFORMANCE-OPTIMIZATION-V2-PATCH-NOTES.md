# PlugPull Performance Optimization v2 — Patch Notes

## Goal

Identify whether connection lifecycle and in-process writer coordination can
reduce the remaining SQLite preparation/transaction contention observed after
Performance Optimization v1.

## Architecture choices compared

- Connection lifecycle: `ephemeral` or `thread_local`.
- Writer coordination: `sqlite_native` or `process_gate`.
- Default benchmark executes all four combinations at the same concurrency levels
  with a separate database per combination/level and all workers sharing that
  database.

`process_gate` uses a process-wide reentrant lock keyed by the canonical database
path. It serializes write transactions from all `SQLiteStorage` instances in this
process for that database. SQLite's own locks still coordinate other processes.

`thread_local` reuses one SQLite connection per calling thread and requires
`SQLiteStorage.close()` after all worker threads have stopped. The connection uses
`check_same_thread=False` only to permit controller cleanup; normal access remains
thread-local.

## Instrumentation

- connections opened, connection contexts, reuse count, max active contexts;
- connection-open latency;
- transaction attempts, starts, commits, rollbacks;
- writer-gate wait latency;
- SQLite `BEGIN IMMEDIATE` wait latency;
- commit latency and total transaction duration;
- SQLite busy/locked error count;
- effective journal mode, synchronous level, busy timeout, page size and WAL
  auto-checkpoint configuration;
- PASSIVE WAL checkpoint busy/log/checkpointed frame counts and WAL sizes.

## Durability invariants

All strategies use the same runtime path and preserve WAL, `synchronous=FULL`,
`BEGIN IMMEDIATE`, atomic prepare semantics, event writes, fencing, idempotency,
and reconciliation. The writer gate is not a correctness primitive; it is only a
local scheduling optimization. The benchmark requires zero unexpected provider
effects, zero Oracle request amplification, zero SQLite busy errors and a
non-busy post-run passive checkpoint.

## CLI

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness --sqlite-architecture-benchmark `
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

## Validation performed in the build workspace

- Python compilation: passed.
- New SQLite storage and architecture config unit tests: 23 passed.
- New live-Oracle architecture integration: 1 passed; covers four strategies at
  concurrency 1 and 3 and verifies independent Oracle truth and transaction counts.
- Existing unit/conformance/Oracle suite: 164 passed (Hypothesis property tests
  could not be collected because Hypothesis is unavailable in this build host).
- Existing crash harness integration: 1 passed.
- Existing fault matrix integration: 1 passed.
- Existing scalability benchmark integration: 1 passed.
- Existing SQLite failpoint integration: 5 passed.
- Existing reliability benchmark integration stalled in the build host when run
  after earlier process-based integrations; treat it as an environment/test-runner
  limitation and verify it in the Windows environment.
- Ruff and Mypy executables are unavailable in the build host; Windows venv must
  run the full formatting, lint, type, import-linter and pytest gates.

## Important limitations

- Process gate coordinates only threads and storage instances inside one Python
  process for a canonical DB path; it does not coordinate another process or host.
- Thread-local connection reuse requires explicit `close()` after worker shutdown.
- PASSIVE checkpoint is a diagnostic snapshot and may make partial progress; it is
  not a durability relaxation or a forced checkpoint.
- Benchmark conclusions are host/filesystem/Python/SQLite/workload-specific.

## Overlay contents

- Modified `src/plugpull/storage/sqlite.py`
- Modified `src/plugpull/harness/__main__.py`
- Added `src/plugpull/harness/sqlite_architecture.py`
- Modified `tests/unit/test_sqlite_storage.py`
- Added `tests/unit/test_sqlite_architecture_config.py`
- Added `tests/integration/test_sqlite_architecture_benchmark.py`
- Modified `README.md` and `CHANGELOG.md`
- Added `docs/SQLITE_CONCURRENCY_ARCHITECTURE_V1.md`
