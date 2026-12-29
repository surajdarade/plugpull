# Unified Reliability Fault Matrix v1

## Purpose

The unified matrix composes four existing PlugPull experiments into one
reproducible run and one aggregate report. It intentionally reuses the existing
runners and their detailed scorers; it does not introduce a second execution
engine or a second definition of provider truth.

The aggregate matrix contains 18 cells:

| Suite | Cells | Coverage |
|---|---:|---|
| Crash-point/provider-reconciliation matrix v3 | 9 | Five crash points with strong, eventual, and absent lookup contracts where applicable |
| Concurrent effect dispatch v1 | 3 | Two-step refund/receipt workflow at 2, 4, and 8 workers |
| Concurrent refund crash recovery v1 | 3 | Winning refund worker dies after Oracle commit at 2, 4, and 8 workers |
| Multi-step receipt crash recovery v2 | 3 | Winning receipt worker dies after Oracle commit while preserving the refund at 2, 4, and 8 workers |
| **Total** | **18** | Four independently scored suites |

The suite order is fixed. Each sub-run receives a deterministic seed derived
from the configured base seed (`seed`, `seed + 1`, `seed + 2`, and `seed + 3`).
The crash-point matrix uses its seed to shuffle the nine case execution order.

## Preconditions

- Start the independent Effect Oracle at `http://127.0.0.1:8765` (or supply another
  local HTTP URL).
- The benchmark process needs Oracle admin access to read and configure the
  provider contract. Set `PLUGPULL_ORACLE_ADMIN_TOKEN` in both the Oracle and
  benchmark process environments when admin authentication is enabled.
- The Oracle must expose `/health`, `/admin/config`, `/admin/reset`, `/lookup`,
  `/admin/truth`, and the refund endpoint used by the existing scenarios.
- The configured worker levels must be integers between 2 and 64.

## Run

Pre-register and commit `experiments/unified-reliability-fault-matrix-v1.toml`
before executing the experiment. Start the Oracle in one terminal, then run
from the PlugPull repository root in another terminal:

```powershell
$RunDir = ".\artifacts\benchmark-runs\unified-reliability-matrix-v1-windows"
New-Item -ItemType Directory -Force $RunDir | Out-Null

.\.venv\Scripts\python.exe -m plugpull.harness `
    --unified-reliability-matrix `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir $RunDir `
    --agent-worker-counts 2,4,8 `
    --lease-ttl 0.5 `
    --process-timeout 30 `
    --http-timeout 10 `
    --provider-delay-seconds 0.2 `
    --concurrent-crash-lease-ttl 1.5 `
    --concurrent-crash-provider-start-delay 0.4 `
    --agent-process-timeout 120 `
    --agent-http-timeout 10 `
    --agent-step-timeout 45 `
    --seed 20261233

$ExitCode = $LASTEXITCODE
"UNIFIED_MATRIX_EXIT_CODE=$ExitCode"
```

## Output and evidence

The runner creates a unique directory:

```text
<work-dir>/unified-reliability-matrix-<execution-id>/
  01-crash-point-reconciliation/
    matrix-<id>/fault-matrix-report.json
  02-concurrent-effect-dispatch/
    concurrent-effect-dispatch-report.json
  03-refund-crash-recovery/
    concurrent-crash-recovery-report.json
  04-receipt-crash-recovery/
    multi-step-crash-recovery-report.json
  unified-reliability-matrix-report.json
```

The aggregate report includes one row per matrix cell, suite-level pass counts,
seed mapping, platform and Python version, aggregate provider request/effect
counts across independent scenarios, execution errors, and Oracle restoration
status. The detailed sub-reports remain authoritative for each scenario.

Every sub-run continues to append its own row to `results/log.jsonl`; the
unified runner appends an additional aggregate row. Failed or partial sub-runs
are retained. A failed suite is represented as a failed aggregate cell while the
remaining suites are still attempted. The Oracle configuration captured before
the unified run is restored in a final cleanup block, even if a suite raises.

## Acceptance criteria

- Exactly four suites are attempted.
- The normal completed run contains 18 scored cells (9 + 3 + 3 + 3).
- Every cell passes its underlying suite's existing correctness scorer.
- The Oracle's original configuration is restored after the aggregate run.
- The crash-point matrix continues to treat eventual/absent lookup as
  inconclusive and expects `NEEDS_HUMAN`; it must not blindly retry.
- Concurrent suites keep provider idempotency disabled so provider-side
  idempotency cannot conceal duplicate dispatch.
- Detailed sub-reports and all result-log rows are preserved.

An aggregate provider request/effect total is the sum across independent
scenario databases and Oracle resets. It is a workload count, not a single
provider transaction total or a throughput metric.

## Limitations

This is an orchestration and coverage aggregation milestone, not a replacement
for the exhaustive failpoint matrix, randomized multi-crash exploration,
shrinking/replay, mutation testing, or SQLite/PostgreSQL differential testing.
The current concurrency levels are 2, 4, and 8 by default; they do not establish
performance or correctness at every possible worker count. Windows-native and
Linux-container runs must remain separately labelled.
