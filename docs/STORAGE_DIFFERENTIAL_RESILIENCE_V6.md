# Storage Differential Resilience V6

## Goal

V6 combines the sustained independent survivor processes from the soak work with
V5's hard process termination at storage transaction boundaries. Each backend
trial runs three crash waves. Each wave kills two independent crash workers at
the same time, then starts two fresh replacement processes that recover the
interrupted effects concurrently. Long-lived survivor processes continue
committing budgeted effect lifecycles throughout all waves.

V6 validates application-worker process failure and storage recovery. It does
not claim to test a PostgreSQL server crash, host power loss, storage-device
failure, multi-host network partition, or external provider-side effects.

## Fault schedule

The three waves use the complete V5 probe set in a fixed seeded order:

| Wave | Concurrent crash boundaries | Expected durable state | Replacement action |
|---|---|---|---|
| 0 | `intent.mid_txn`, `intent.after_commit` | First intent absent; second intent and budget hold present | Retry intent idempotently, then allow, claim and commit |
| 1 | `claim.mid_txn`, `claim.after_commit` | First remains `INTENDED`; second remains `EXECUTING` with persisted fence | Acquire or reuse the current fence, then commit |
| 2 | `complete.mid_txn`, `complete.after_commit` | First remains `EXECUTING`; second is already `COMMITTED` | Retry completion or verify the existing commit |

Each crash worker is a separate Python process. The configured `KILL` failpoint
terminates it with exit code 137. Two crash workers are released together in
each wave after both have connected and signalled readiness.

## Survivor and replacement concurrency

Each backend trial creates a fresh SQLite database or isolated PostgreSQL schema.
The parent admits one run and starts independent survivor processes. Each
survivor opens its own storage connection and continuously executes idempotent,
budgeted effect lifecycles against one shared high-capacity budget key.

Before each crash wave, every survivor must advance by at least the configured
number of committed effects. After both replacement processes complete their
recovery, they remain alive at a parent-controlled release barrier. Every
survivor must commit additional effects before the parent releases both
replacement processes. This provides observable survivor progress while the
replacement processes remain alive after their concurrent recovery operations.

The replacement barrier does not claim that survivor writes overlap the exact
instructions of the recovery transaction; it proves continued independent
storage progress while both recovery processes are still active. Survivor
counts are descriptive because backend speed and process scheduling differ.

Survivor progress snapshots are published through atomic JSON replacement. On
Windows, the publisher retries transient `PermissionError` failures because the
parent may briefly have a progress snapshot open while polling it. If the bounded
retry window is exhausted, the worker error record includes the failed operation
phase and traceback for diagnosis.

## Recovery and integrity assertions

The parent inspects the durable state immediately after each hard kill, then
starts two independent replacement workers. Each replacement worker reopens
the same database/schema and resolves one interrupted effect. The final checks
require:

- all six named crash boundaries observed in the expected order;
- all twelve crash workers per two-repetition acceptance run exit with code 137;
- each replacement process exits normally after reporting a `COMMITTED` effect;
- survivor workers continue to make the configured progress at every gate;
- effect, committed-effect, attempt and budget-hold counts reconcile exactly;
- all budget holds are `CONSUMED`, total held budget is zero, and consumed
  budget equals the number of budgeted effects;
- SQLite and PostgreSQL observe the same pre-recovery state sequence;
- final storage integrity checks are clean for both backends.

Timing and survivor counts are descriptive, not parity gates. The report records concurrent replacement-wave recovery latency, survivor
throughput, orchestrator CPU/RSS snapshots, database footprint growth, per-wave
crash duration, and detailed probe observations. Recovery latency is sampled
once per wave (the two concurrent replacement processes are not counted as two
independent timing samples). Child-process and PostgreSQL server CPU/RSS are not
aggregated.

## Preregistered acceptance profile

- Seed: `20261229`
- Repetitions: `2` (seeds `20261229` and `20261230`)
- Survivor processes per backend trial: `4`
- Minimum survivor commits per worker at each phase gate: `2`
- Concurrent crash workers per wave: `2`
- Crash waves per backend trial: `3`
- Hard kills per backend trial: `6`
- Hard kills per backend across two repetitions: `12`
- Replacement recovery processes per backend across two repetitions: `12`
- Recovery hold before replacement work: `50 ms`
- Backend order alternates between repetitions.

## Commands

Start PostgreSQL and set the test DSN:

```powershell
 docker compose -f docker/postgres-compose.yml up -d
 $env:PLUGPULL_TEST_POSTGRES_DSN = "postgresql://plugpull:plugpull_dev_only@127.0.0.1:54329/plugpull"
```

Smoke run:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness.storage_resilience_v6 `
    --seed 20261229 `
    --repetitions 1 `
    --survivor-workers 2 `
    --minimum-survivor-ops-per-phase 1 `
    --recovery-hold-ms 20 `
    --output artifacts/storage-resilience-v6/smoke-report.json
```

Acceptance run:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness.storage_resilience_v6 `
    --seed 20261229 `
    --repetitions 2 `
    --survivor-workers 4 `
    --minimum-survivor-ops-per-phase 2 `
    --recovery-hold-ms 50 `
    --output artifacts/storage-resilience-v6/report.json
```

## Acceptance criteria

Every paired SQLite/PostgreSQL repetition must pass all six process-crash
probes. Both concurrent replacement workers must recover their respective
effects, every survivor must satisfy the per-wave progress gates, all expected
effect/attempt/budget counts must reconcile, and both integrity reports must be
clean. No equality requirement is imposed on throughput, process timings,
resource usage, or survivor-effect totals.
