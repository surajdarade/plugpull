# Reliability Benchmark v2: concurrency and contention

## Purpose

v2 adds a concurrency sweep to the v1 reliability benchmark. It measures cold
SQLite schema initialization separately from steady-state operations and then
compares direct provider HTTP requests with protected PlugPull execution under
shared-database contention.

The default concurrency levels are 1, 10, 50, and 100. A user may include 500
or other levels up to 1000 through the CLI, subject to host capacity. Each
worker executes a fixed number of operations. Workers synchronize at a start
barrier, then execute their operations sequentially. This creates a controlled
number of concurrent clients while keeping the total operation count explicit.

## Run

Start the Effect Oracle in one terminal using a fresh database. In a second
terminal:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness --scale-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs `
    --concurrency-levels 1,10,50,100 `
    --operations-per-worker 5 `
    --warmup-operations-per-worker 1 `
    --startup-samples 5 `
    --seed 20261227
```

For a smoke test:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness --scale-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs `
    --concurrency-levels 1,3 `
    --operations-per-worker 2 `
    --warmup-operations-per-worker 1 `
    --startup-samples 2 `
    --seed 20261227
```

Include 500 concurrent workers only when the machine and Oracle server can
support the resulting thread and connection load:

```powershell
--concurrency-levels 1,10,50,100,500
```

## Measurement design

- **SQLite startup:** file creation and schema initialization are measured on
  separate fresh databases. This is reported separately and excluded from
  steady-state operation latency.
- **Direct baseline:** concurrent HTTP POSTs to the local Effect Oracle without
  local durable runtime state.
- **Protected path:** concurrent durable intent, execution claim, provider HTTP
  POST, and durable completion. All workers at one level share one SQLite WAL
  database, so transaction lock contention is exposed rather than hidden by
  per-operation databases.
- **Phase timings:** protected execution records prepare, claim, provider HTTP,
  completion, aggregate SQLite state-transition latency, and total operation
  latency. Direct execution records provider HTTP and total operation latency.
- **Scaling efficiency:** throughput speedup and parallel efficiency are
  calculated relative to the lowest configured concurrency level.
- **Lock contention signal:** SQLite `prepare`, `claim`, and `complete` latency
  distributions expose time spent in the serialized durable-state path. Busy
  or locked `OperationalError` outcomes are counted explicitly.
- **Throughput:** successful operations divided by wall-clock time for the
  synchronized workload interval.
- **Oracle scoring:** after each measured mode, the independent Oracle must
  record exactly one request and one committed effect per unique logical ID.
  Duplicate logical effects, missing effects, extra effects, request-count
  mismatch, and worker errors fail the workload.

## Interpretation

The protected and direct modes have different guarantees. The direct baseline
is a throughput/latency reference, not a feature-equivalent implementation.
The protected path includes durable state transitions. Results include local
Oracle scheduling and local SQLite behavior and are specific to the host,
filesystem, Python version, SQLite build, and background load.

The reported p95/p99 values are descriptive quantiles, not confidence bounds.
Small sample counts are not statistically sufficient for stable tail-latency
claims. Increase operations per worker and repeat the run for publishable
measurements. The default 1/10/50/100 sweep is a development profile; 500 is an
optional stress level, not a mandatory local acceptance target.

A passing run requires all direct and protected workloads at every configured
concurrency level to complete every operation and for Oracle truth to show one
request and one effect instance per logical ID.

## Report

The runner writes `scalability-report.json` under a unique
`scale-benchmark-<id>` directory. It contains environment metadata, configuration,
SQLite startup statistics, per-level direct/protected summaries, per-phase
latency distributions, throughput, error counts, Oracle truth summaries, and
pass/fail decisions.


## Performance Optimization v1: atomic preparation

The runtime hot path uses `Storage.prepare_effect` to atomically admit the run,
record the effect intent, and persist the first-wins policy decision. This
replaces four sequential `BEGIN IMMEDIATE` transaction boundaries in the
previous runtime orchestration (`begin_run`, `record_intent`,
`record_policy_decision`, and the final `record_intent` readback) with one. The
three durable writes now share one FULL-synchronous commit; the previous final
readback also acquired the SQLite writer reservation despite making no changes.

The individual storage methods remain available with their original transaction
boundaries for callers that explicitly need separate operations. New atomic
preparation failpoints are `runtime.prepare.before_txn`,
`runtime.prepare.mid_txn`, and `runtime.prepare.after_commit`. A pre-commit failure
rolls back run admission, intent, and policy together; an after-commit failure
leaves the complete prepared state durable.

The storage connection's `timeout` argument already configures SQLite's
`busy_timeout`; the redundant per-connection `PRAGMA busy_timeout` statement
was removed. `foreign_keys=ON` and `synchronous=FULL` remain explicitly set on
every connection.
