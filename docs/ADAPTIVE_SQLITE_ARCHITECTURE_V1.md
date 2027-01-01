# Adaptive SQLite execution architecture v1

## Status

The adaptive policy is an **opt-in, construction-time policy**. The default
`SQLiteStorage(...)` configuration is unchanged: ephemeral connections with
SQLite-native writer coordination. The policy does not silently modify existing
deployments and does not change strategy while a transaction is active.

## Decision model

`AdaptiveSQLitePolicy` accepts a declared `expected_concurrency` hint and makes
one deterministic decision when `SQLiteStorage.for_workload(...)` constructs a
storage instance:

| Expected concurrency | Connection lifecycle | Writer coordination |
|---:|---|---|
| 1–9 (default threshold) | Thread-local | SQLite native |
| 10+ (default threshold) | Thread-local | Dedicated bounded writer queue |

The threshold is a starting policy calibrated from the project's same-host
Windows architecture experiments. It is configurable and must be recalibrated
for another machine, workload, SQLite build, storage medium, or transaction mix.
It is not a universal SQLite tuning constant.

Thread-local reuse is selected for both profiles because the architecture
experiments showed materially fewer connection opens than ephemeral mode. The
queue is selected only at/above the configured high-contention threshold to
avoid serialization overhead for small workloads.

## Queue capacity

The decision derives a bounded queue capacity as:

```text
capacity = clamp(
    expected_concurrency * queue_capacity_per_worker,
    minimum_queue_capacity,
    maximum_queue_capacity,
)
```

Defaults are 2 slots per expected worker, minimum 16, maximum 256, and a
30-second admission timeout. The queue's active-transaction continuation slot
remains additional to its configured waiting capacity, as documented in the
serialized writer design.

## API

```python
from plugpull.storage.sqlite import SQLiteStorage

storage = SQLiteStorage.for_workload(
    "state/agent.sqlite3",
    expected_concurrency=32,
)
try:
    storage.initialize()
    # Construct EffectRuntime with this storage and execute work.
finally:
    storage.close()
```

Custom policy:

```python
from plugpull.storage.adaptive import AdaptiveSQLitePolicy
from plugpull.storage.sqlite import SQLiteStorage

policy = AdaptiveSQLitePolicy(
    dedicated_queue_min_concurrency=12,
    queue_capacity_per_worker=2,
    minimum_queue_capacity=16,
    maximum_queue_capacity=256,
    queue_admission_timeout_seconds=30.0,
)
storage = SQLiteStorage.for_workload(
    "state/agent.sqlite3",
    expected_concurrency=48,
    policy=policy,
)
```

The decision is available through `storage.adaptive_decision` and is included
in `storage.diagnostics_snapshot()["adaptive_policy"]`. It records the policy
version, expected concurrency, selected connection/writer strategy, queue
capacity, threshold, and reason.

## Lifecycle and safety

- The decision is fixed for the lifetime of one `SQLiteStorage` instance.
- Do not change the expected concurrency of a live instance. Drain and close it
  before constructing a new instance for another workload profile.
- No active transaction is migrated between strategies.
- The dedicated queue is process-local. SQLite's WAL locking remains the
  correctness authority across processes and hosts; the queue is not a
  distributed lock.
- All strategies retain WAL, `synchronous=FULL`, `BEGIN IMMEDIATE`, and the
  existing atomic storage operations.
- The adaptive policy does not automatically retry provider operations and
  does not change reconciliation decisions.
- The default constructor remains unchanged. Adoption is explicit through
  `SQLiteStorage.for_workload(...)`.

## Benchmark

Run the adaptive benchmark against a local Effect Oracle:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness --adaptive-sqlite-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs `
    --concurrency-levels 1,10,50,100 `
    --operations-per-worker 5 `
    --warmup-operations-per-worker 1 `
    --startup-samples 5 `
    --adaptive-queue-threshold 10 `
    --adaptive-queue-capacity-per-worker 2 `
    --adaptive-min-queue-capacity 16 `
    --adaptive-max-queue-capacity 256 `
    --seed 20261228
```

At each concurrency level, the benchmark compares:

1. `thread_local+sqlite_native` baseline;
2. fixed `thread_local+dedicated_queue` candidate;
3. the adaptive policy decision.

The report includes the decision per concurrency level, actual selected
architecture, Oracle request/effect truth, SQLite diagnostics, PRAGMA settings,
WAL checkpoint outcome, throughput, and p50/p95/p99 latency.

## Limitations

This is not a live auto-tuner. The policy uses an explicit expected-concurrency
hint rather than switching in response to current queue depth. Dynamic strategy
switching would need a safe drain/barrier protocol and separate proofs for
cross-process behavior; it is deliberately out of scope for v1. Benchmarks are
same-host evidence and should be repeated on the target deployment environment.
