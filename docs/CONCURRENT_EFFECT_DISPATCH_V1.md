# PlugPull — Concurrent Effect Dispatch V1

**Experiment:** `concurrent-effect-dispatch-v1`  
**Pre-registration:** `experiments/concurrent-effect-dispatch-v1.toml`  
**Status:** Implementation and validation pending target-machine run.

## Objective

Test whether multiple independent OS processes attempting the same logical
business workflow can create duplicate provider effects. This fills a specific
gap in the existing scalability benchmark: the latter measures contention
across distinct effects, while this experiment races workers on identical
business effect identities.

## Workload

Each worker executes the same ordered workflow:

1. Refund an order.
2. Send the refund receipt email.

Workers share one file-backed SQLite PlugPull ledger and use stable business
effect keys for each step. Worker processes are synchronized behind a release
gate so they begin together. The Oracle adds a controlled delay to widen the
race window.

## Independent verification

The Oracle is configured with `idempotency_mode=ignore`. Its idempotency-key
handling is therefore disabled during the workload. The harness measures each
logical effect from the Oracle's recorded request arrivals and committed effect
instances. PlugPull must enforce single dispatch before the provider call; a
provider-side idempotency feature cannot hide duplicate requests.

For each worker-count level, the pass criteria are:

- Every worker completes both workflow steps.
- Each logical effect has exactly one Oracle request and one committed Oracle
effect instance.
- Exactly two effects exist in PlugPull's ledger, both `COMMITTED`.
- Exactly one worker dispatches each step; competing attempts observe or wait
for the durable effect instead of invoking the provider again.
- The Oracle's original configuration is restored after the run.

## Run

Start the Effect Oracle separately, then run from the repository root:

```powershell
$RunDir = ".\plugpull-runs\concurrent-effect-dispatch-v1-20261228"
New-Item -ItemType Directory -Force $RunDir | Out-Null

.\.venv\Scripts\python.exe -m plugpull.harness `
    --concurrent-effect-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir $RunDir `
    --agent-worker-counts 2,4,8 `
    --provider-delay-seconds 0.2 `
    --agent-process-timeout 120 `
    --agent-http-timeout 30 `
    --agent-step-timeout 45 `
    --seed 20261230

$ExitCode = $LASTEXITCODE
"BENCHMARK_EXIT_CODE=$ExitCode"
```

The benchmark writes `concurrent-effect-dispatch-report.json` under `$RunDir`
and appends a row to `results/log.jsonl`. It does not reset Oracle history;
each invocation has a fresh unique logical identity. Oracle configuration is
restored in a `finally` block.

## Scope and limitations

This first slice is framework-neutral and validates the shared `ManagedTool`
execution boundary. It is a local, single-host, SQLite process-concurrency
experiment. It does not yet test Postgres/multi-host races, concurrent process
crashes, lease expiry while provider calls remain in flight, or framework-
specific parallel tool scheduling. Those remain follow-on scenarios. Results
must be reported per run and host; no performance claim should be inferred from
a single concurrency sweep.

## Results

## Recorded run — Linux validation

- **Date:** 2026-12-28
- **Execution ID:** `16a5c2f3057e4262b4af29b83795c94c`
- **Seed:** `20261230`
- **Platform:** `Linux-6.18.64-x86_64-with-glibc2.41`
- **Python:** `3.13.5`
- **Duration:** 11.384 seconds
- **Overall result:** PASS
- **Oracle configuration restored:** Yes

| Workers | Completed workers | Provider requests | Provider effects | Ledger states | Winning dispatches | Suppressed invocations | Result |
|---:|---:|---:|---:|---|---:|---:|---|
| 2 | 2 | 2 | 2 | COMMITTED=2 | 2 | 26 | PASS |
| 4 | 4 | 2 | 2 | COMMITTED=2 | 2 | 79 | PASS |
| 8 | 8 | 2 | 2 | COMMITTED=2 | 2 | 174 | PASS |


Across the three worker-count levels, 14 worker processes completed the two-step workflow. The independent Oracle recorded exactly 6 provider requests and 6 committed effect instances: two actions per concurrency level. All six PlugPull ledger effects ended in `COMMITTED`. The Oracle ran with `idempotency_mode=ignore`, so PlugPull's ledger—not provider-side deduplication—prevented duplicate provider requests. Competing workers made 279 suppressed invocations while waiting for or observing the winning durable effects.

**Evidence:** [`concurrent-effect-dispatch-report.json`](../artifacts/benchmark-runs/concurrent-effect-dispatch-v1-linux-20261228-run2/concurrent-effect-dispatch-report.json).

This is a Linux container validation run (Python 3.13.5), not a Windows benchmark result. Re-run on the target Windows machine and preserve that evidence as a separate run before making platform-specific claims. An earlier run is also preserved in `results/log.jsonl` and the `run1` evidence directory.
