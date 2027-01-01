# Storage Differential Soak V4

## Goal

V4 complements the V2 fault/concurrency matrix and V3 bounded load benchmark with a time-bounded sustained-operation test. It checks whether each relational backend continues to commit effects, recover from injected transaction failures, reconcile shared budget holds, and pass integrity verification over repeated worker epochs.

This is a bounded soak experiment. It is not an unlimited production soak or a claim of production readiness.

## Workload

- A run uses a fixed worker count and duration.
- Each epoch creates a fresh `ThreadPoolExecutor`; the pool is shut down after the workers complete their epoch operations. This deliberately exercises worker/thread lifecycle churn.
- Workers execute idempotent effect lifecycles: record intent, allow policy, claim execution, and commit.
- Half of the ordinary effects (by a deterministic worker/epoch/operation parity rule) reserve against one high-capacity shared budget key. The remaining effects are unbudgeted.
- A warm-up phase is excluded from measured throughput and latency samples.

## Fault injection

Between worker epochs, V4 runs a bounded fault-probe batch. Each batch exercises:

1. Intent transaction rollback (`intent.mid_txn`).
2. Intent commit with lost acknowledgement (`intent.after_commit`).
3. Claim transaction rollback (`claim.mid_txn`).
4. Claim commit with lost acknowledgement (`claim.after_commit`).
5. Completion transaction rollback (`complete.mid_txn`).
6. Completion commit with lost acknowledgement (`complete.after_commit`).

The worker pool is quiescent while the process-global failpoint controller is armed. Each probe must recover to one committed effect. Failpoints are disabled in `finally` blocks and again during backend teardown.

## Integrity and resource checks

At periodic checkpoints and at the end of each backend trial, the harness runs `Storage.verify_integrity()`. It reconciles effect, attempt, event, budget and budget-hold row counts. All effects must be committed, every execution attempt must correspond to a completed effect, budget held balance must be zero, and consumed budget must equal the number of budgeted effects.

Measurements include:

- Worker effects/second and all committed effects/second.
- p50, p95 and p99 for intent, policy, claim, completion and end-to-end latency.
- Client process CPU time/utilization and RSS snapshots.
- SQLite database/WAL/SHM footprint or PostgreSQL schema relation size.
- Epoch count, worker-epoch count, worker-pool restarts and integrity checkpoints.

PostgreSQL server CPU and memory are not measured by this harness. Client-process resource metrics must not be presented as database-server utilization.

## Comparison semantics

SQLite and PostgreSQL runs are independently validated under identical seed, worker, duration, epoch and fault settings. Since each backend is time-bounded, operation counts and fault-batch counts can differ due to throughput; exact count equality is not a parity requirement. The acceptance gate is that both backends complete every run with all injected probes recovered and all integrity/budget invariants clean. Performance is descriptive and not a correctness gate.

Backend execution order alternates between repetitions to reduce systematic order bias. Every backend trial uses a fresh SQLite database or isolated PostgreSQL schema.

## Commands

Smoke run:

```powershell
$env:PLUGPULL_TEST_POSTGRES_DSN = "postgresql://plugpull:plugpull_dev_only@127.0.0.1:54329/plugpull"

.\.venv\Scripts\python.exe -m plugpull.harness.storage_soak_v4 `
    --seed 20261229 `
    --repetitions 1 `
    --workers 2 `
    --duration-seconds 2 `
    --operations-per-epoch 2 `
    --warmup-operations-per-worker 1 `
    --fault-every-epochs 1 `
    --max-fault-batches 1 `
    --output artifacts/storage-soak-v4/smoke-report.json
```

Acceptance run:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness.storage_soak_v4 `
    --seed 20261229 `
    --repetitions 2 `
    --workers 8 `
    --duration-seconds 30 `
    --operations-per-epoch 5 `
    --warmup-operations-per-worker 1 `
    --fault-every-epochs 3 `
    --max-fault-batches 5 `
    --output artifacts/storage-soak-v4/report.json
```

## Acceptance criteria

- Every SQLite and PostgreSQL trial passes.
- Every injected fault probe is observed and recovers to `COMMITTED`.
- No effect remains non-terminal or partially committed.
- Effect, attempt and committed counts reconcile exactly.
- Shared budget held balance returns to zero and consumed balance matches committed budgeted effects.
- All periodic and final integrity checks pass with no violations.
- Resource, latency and throughput data are present in the JSON report.

The harness must be run on a host with the PostgreSQL service configured. A SQLite-only unit test is not evidence of cross-backend soak parity.
