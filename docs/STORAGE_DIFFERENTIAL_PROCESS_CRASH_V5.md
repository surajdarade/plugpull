# Storage Differential Process-Crash V5

## Goal

V5 extends V4's exception-based transaction fault probes to actual operating-system process termination. A separate Python worker is killed with `os._exit(137)` at intent, execution-claim, and completion transaction boundaries. Meanwhile, independent survivor workers continue normal effect lifecycles against the same SQLite database or PostgreSQL schema.

The parent process verifies which state was durable at the instant of process loss, retries or completes the interrupted effect as appropriate, and confirms that survivor traffic also committed without corrupting shared budget accounting.

This is a storage-client process-crash benchmark. It is not a database-server crash, machine power-loss, storage-device failure, or network-partition experiment.

## Crash matrix

Each backend trial executes six hard-kill probes:

| Probe | Expected durable state after worker death | Parent recovery |
|---|---|---|
| `intent.mid_txn` | No intent row or budget hold | Retry creates the intent, then allow/claim/complete |
| `intent.after_commit` | One `INTENDED` row and one budget hold | Retry returns the existing intent; allow/claim/complete |
| `claim.mid_txn` | `INTENDED`, attempt count 0 | Parent acquires the claim and completes |
| `claim.after_commit` | `EXECUTING`, attempt count 1, persisted fence | Parent completes using the persisted fence |
| `complete.mid_txn` | `EXECUTING`, attempt count 1 | Parent retries completion with the current fence |
| `complete.after_commit` | `COMMITTED` | Parent verifies the committed result without replaying completion |

The child and survivor worker pools use a ready/go handshake. The parent starts the child, waits until it has constructed its backend client, then releases the survivor threads and the child operation together. This makes the intended overlap explicit rather than relying on process-start timing.

## Survivor workload

For each crash probe, configurable survivor workers execute independent idempotent effect lifecycles while the child process reaches its crash point. These operations share one high-capacity budget key, so the test exercises normal transaction activity and budget contention during the crash/recovery window.

Every survivor operation must reach `COMMITTED`. The parent counts all effects, attempts, events and budget holds after the final probe. A backend trial fails on any count mismatch, unexpected child exit code, non-committed effect, remaining budget hold, budget-balance mismatch, or integrity violation.

## Metrics

The JSON report includes:

- Child process exit code and process-boundary elapsed time for every probe.
- Durable state observed immediately after the child exits.
- Recovery latency for each probe, summarized as p50/p95/p99 per backend trial.
- Survivor effect counts and stage-level p50/p95/p99 latency.
- Orchestrator/client CPU time and RSS snapshots.
- Database footprint before/after each backend trial.
- Final effect, attempt, event, budget-hold and integrity reconciliation.

The resource metrics do not represent PostgreSQL server CPU or memory. Performance is descriptive and is not a semantic parity gate.

## Isolation and comparison

Each repetition uses a fresh SQLite database and an isolated PostgreSQL schema. Backend execution order alternates by repetition. The two backends must recover the same six crash boundaries and commit the same configured number of survivor effects. Wall-clock latency and database file/schema sizes are reported but not required to match.

## Commands

Start PostgreSQL and configure the DSN:

```powershell
 docker compose -f docker/postgres-compose.yml up -d
 $env:PLUGPULL_TEST_POSTGRES_DSN = "postgresql://plugpull:plugpull_dev_only@127.0.0.1:54329/plugpull"
```

Smoke run:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness.storage_process_crash_v5 `
    --seed 20261229 `
    --repetitions 1 `
    --background-workers 2 `
    --background-operations-per-fault 1 `
    --output artifacts/storage-process-crash-v5/smoke-report.json
```

Acceptance run:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness.storage_process_crash_v5 `
    --seed 20261229 `
    --repetitions 2 `
    --background-workers 4 `
    --background-operations-per-fault 2 `
    --output artifacts/storage-process-crash-v5/report.json
```

The default acceptance profile produces 12 hard process kills per backend and 96 survivor effects per backend across two repetitions (4 workers × 2 operations × 6 probes × 2 repetitions).

## Acceptance criteria

- Every child exits with the configured hard-kill code 137 at its intended failpoint.
- Each of the six probes per trial observes the expected durable pre-recovery state.
- Each interrupted effect reaches `COMMITTED` exactly once after parent recovery.
- Survivor workers all commit their configured effects while crashes are being injected.
- Total effects, attempts, committed states and budget holds reconcile exactly.
- Held budget returns to zero; consumed budget equals budgeted effects.
- Final integrity verification is clean for both backends.
- All paired backend trials pass; performance differences remain descriptive.
