# Performance Optimization v4 — Adaptive SQLite execution architecture

## Summary

Adds an opt-in workload-aware policy that chooses an SQLite connection/writer
architecture once when a storage instance is constructed. It does not change
the default storage behavior and does not migrate live transactions.

## New API

```python
storage = SQLiteStorage.for_workload(
    "state/agent.sqlite3",
    expected_concurrency=32,
)
```

Default policy:

- all profiles use thread-local SQLite connections;
- expected concurrency below 10 uses SQLite-native writer locking;
- expected concurrency at/above 10 uses the bounded dedicated writer queue;
- queue capacity is `clamp(expected_concurrency * 2, 16, 256)`;
- admission timeout is 30 seconds.

The thresholds are empirical starting defaults from same-host architecture
experiments, not universal tuning constants. Callers can pass a custom
`AdaptiveSQLitePolicy`.

## Diagnostics

The storage instance exposes `adaptive_decision` and includes an
`adaptive_policy` object in `diagnostics_snapshot()`. The decision records the
policy version, concurrency hint, selected architecture, queue capacity,
threshold, and selection reason.

## Benchmark

New CLI mode `--adaptive-sqlite-benchmark` compares three roles at each worker
level: thread-local/native baseline, fixed thread-local/dedicated-queue, and the
adaptive policy. It uses the existing synchronized protected workload and
independent Oracle scoring.

## Validation performed in this build workspace

- Adaptive policy/storage/CLI unit tests and adaptive Oracle integration:
  25 passed.
- Full unit, conformance, and Oracle test groups: 208 passed.
- Other process-based integration groups passed individually, including the
  crash harness, dedicated-writer matrix, reliability benchmark, scalability
  benchmark, architecture benchmark, and SQLite failpoint hooks.
- The existing full nine-case native fault-matrix integration intermittently
  stalled in this build container. The adaptive feature does not change the
  default `SQLiteStorage` constructor or fault-matrix default; Windows must run
  the full suite and the matrix before this milestone is accepted.
- Ruff, Mypy, import-linter, and Hypothesis were unavailable in this build
  container. They remain required in the Windows development environment.

## Safety and limitations

- Selection is fixed for the storage instance lifetime.
- The policy does not live-switch or move active transactions.
- SQLite WAL and native file locking remain authoritative across processes.
- The dedicated queue remains process-local.
- WAL, `synchronous=FULL`, and existing transaction boundaries are retained.
- The default constructor remains unchanged.
- The benchmark is same-host evidence and must be repeated on target hardware.
