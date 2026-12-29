# Multi-crash Schedule Exploration v1

## Purpose

This experiment moves beyond one preselected crash per workflow. Each generated
schedule executes one refund/receipt workflow with **two sequential hard process
crashes on the same durable run**:

1. The first worker commits the refund at the independent Oracle, then exits
   before PlugPull records completion.
2. The controller reconciles the refund lease from Oracle truth.
3. A second worker resumes the workflow, observes the refund as already
   committed, and proceeds to the receipt.
4. The second worker commits the receipt at the Oracle, then exits before local
   completion is persisted.
5. The controller reconciles the receipt lease.
6. Remaining workers are released in a burst or staggered wave and must finish
   without dispatching either provider effect again.

Oracle idempotency is disabled. Oracle request/effect counts are therefore an
independent check that PlugPull's ledger, not provider-side deduplication,
prevented duplicate effects.

## Randomized schedule dimensions

Schedules are generated deterministically from the configured seed. The v1
schedule space varies:

- worker count (default levels: 3, 5, and 9; at least three are required so two
  designated crash workers and at least one survivor exist);
- provider-start delay independently for the refund and receipt crash stages;
- lease TTL relative to the selected provider delays; and
- competitor release as a burst or a staggered wave.

The two crash boundaries and their order are mandatory in v1. The scheduler
randomizes the timing and contention parameters around those boundaries; it is
not yet a general arbitrary OS-thread/process event scheduler. That broader
multi-crash schedule space is future work.

## Pre-registration

Commit `experiments/multi-crash-schedule-exploration-v1.toml` before running the
experiment. The default seed and schedule-space choices are recorded there.
Every materialized schedule is also written to JSON before its trial begins.

## Run a seeded exploration

Start the independent Effect Oracle in Terminal 1:

```powershell
cd "$HOME\Documents\plugpull"
$env:PLUGPULL_ORACLE_DB = "$PWD\oracle-ground-truth.sqlite3"
.\.venv\Scripts\python.exe -m plugpull.sim.oracle
```

Run the exploration in Terminal 2:

```powershell
cd "$HOME\Documents\plugpull"
$RunDir = ".\artifacts\benchmark-runs\multi-crash-schedule-exploration-v1-windows"
New-Item -ItemType Directory -Force $RunDir | Out-Null

.\.venv\Scripts\python.exe -m plugpull.harness `
    --multi-crash-exploration `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir $RunDir `
    --exploration-trials 6 `
    --exploration-worker-counts 3,5,9 `
    --agent-process-timeout 120 `
    --agent-http-timeout 10 `
    --agent-step-timeout 45 `
    --seed 20261240

$ExitCode = $LASTEXITCODE
"MULTI_CRASH_EXPLORATION_EXIT_CODE=$ExitCode"
```

The runner captures the original Oracle config, configures idempotency-ignore
and strong lookup, resets Oracle truth between trials, and restores the original
configuration at the end. Do not share this Oracle instance with another active
benchmark during the run.

## Failure shrinking

A failed schedule is replayed once to confirm the same failure signature before
shrinking begins. The v1 greedy reducer then attempts, in order, to:

1. reduce worker count to the minimum valid value (3);
2. change staggered competitor release to burst;
3. reduce each provider delay to 0.20 seconds; and
4. reduce lease TTL while preserving the minimum safe gap.

A reduction is retained only when the same failure signature reproduces. At
most five candidate trials are executed. This is schedule-parameter shrinking,
not yet general delta-debugging of arbitrary event sequences. Failed original,
confirmation, and shrink-attempt directories are retained.

## Deterministic replay

Each schedule is written under the report directory:

```text
multi-crash-exploration-<execution-id>/
  schedules/<schedule-id>.json
  schedules/<schedule-id>-minimized.json   # when a reproducible failure shrinks
  trial-000/...
  multi-crash-exploration-report.json
```

Replay an exact materialized schedule with:

```powershell
$Schedule = ".\artifacts\benchmark-runs\multi-crash-schedule-exploration-v1-windows\multi-crash-exploration-<execution-id>\schedules\<schedule-id>.json"

.\.venv\Scripts\python.exe -m plugpull.harness `
    --multi-crash-exploration `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir ".\artifacts\benchmark-runs\multi-crash-replay-v1-windows" `
    --replay-schedule $Schedule `
    --agent-process-timeout 120 `
    --agent-http-timeout 10 `
    --agent-step-timeout 45
```

Replay uses the same schedule ID, worker count, lease, provider delays, and
release mode. The Oracle is reset before replay so the stable logical effect
identities start from clean independent ground truth. The resulting process IDs
and wall-clock timings naturally differ.

## Acceptance criteria

For each schedule:

- exactly two designated workers terminate with exit code 86 at the requested
  post-provider-commit boundaries;
- the refund is found and reconciled before receipt recovery proceeds;
- the second worker records that it observed the committed refund without
  executing it again;
- receipt is found and reconciled after the second crash;
- all remaining workers complete the two-step workflow;
- Oracle reports exactly one request and one provider effect instance for each
  logical effect;
- SQLite contains exactly two effects, both `COMMITTED`, with two execution
  attempts total; and
- the Oracle's original configuration is restored.

The aggregate JSON report records every schedule, crash marker, reconciliation,
worker result, invariant, failure signature, shrink attempt, and replay source.
Each exploration appends a summary row to `results/log.jsonl`.

## Scope and limitations

- The current workflow has two side-effecting steps and therefore exactly two
  planned crash boundaries per trial.
- The experiment uses single-host SQLite and local worker processes. It does not
  establish Postgres or multi-host correctness.
- Randomization is over a bounded, seeded schedule parameter space; it does not
  claim exhaustive coverage of every OS scheduler interleaving.
- Shrinking minimizes schedule parameters, not arbitrary traces. General event
  sequence delta-debugging, depth-3 crash schedules, and seeded swarm execution
  remain future milestones.
- Windows-native and Linux-container results must be reported separately.
