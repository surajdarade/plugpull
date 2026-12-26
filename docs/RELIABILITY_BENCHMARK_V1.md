# Reliability Benchmark v1

## Purpose

Reliability Benchmark v1 repeats the Fault Matrix v3 experiment and summarizes
recovery correctness, provider-effect safety, request amplification, human
escalation, and recovery latency. It also measures a separate normal-path
comparison between bare provider HTTP and the durable protected execution path.

The benchmark does not claim universal exactly-once execution. Matrix success
means the reference runtime followed the configured provider lookup contract:
strong `FOUND` observations may resolve `COMMITTED`; eventual `NOT_FOUND` and
unsupported lookup remain `NEEDS_HUMAN` without a new provider dispatch.

## Run

Start a fresh Effect Oracle in one terminal:

```powershell
New-Item -ItemType Directory -Force .\plugpull-runs | Out-Null
$env:PLUGPULL_ORACLE_DB = Join-Path (Get-Location) "plugpull-runs\oracle-benchmark.sqlite3"
.\.venv\Scripts\python.exe -m plugpull.sim.oracle
```

Run the benchmark in another terminal:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness --benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs `
    --repetitions 3 `
    --samples 20 `
    --warmup-samples 2 `
    --seed 20261226
```

For a quick smoke run, use `--repetitions 1 --samples 3 --warmup-samples 1`.

## Repeatability

Each matrix repetition uses `seed + repetition_index`. The seed deterministically
shuffles the nine-case execution order. The per-case inputs use unique logical
IDs to avoid accidental idempotency collisions across repetitions. The report
records each seed and points to the full Fault Matrix v3 report for that run.

The seed controls case order; it does not currently randomize crash points,
provider behavior, or payload values. This keeps the benchmark reproducible and
comparable across revisions.

## Metrics

- **Policy-correct recovery rate:** passed case executions divided by all case
  executions. A correct `NEEDS_HUMAN` escalation counts as policy-correct.
- **Duplicate case/effect rate:** cases where Oracle truth shows more than one
  provider effect for one logical effect, and the corresponding extra effect
  instances.
- **Unexpected effect count:** actual Oracle effects in excess of each case's
  expected effect count. This also catches a side effect before a pre-dispatch
  crash, which is an unexpected effect but not necessarily a duplicate.
- **Provider request amplification:** actual provider requests divided by the
  matrix's expected provider requests.
- **NEEDS_HUMAN rate:** proportion of all cases that conservatively escalated.
  This is a diagnostic metric, not a failure by itself.
- **Recovery latency:** controller-observed elapsed time from the initial
  worker's crash/exit through lease-expiry wait, recovery worker startup,
  lookup/reconciliation, and recovery completion. p50/p95/p99 use the nearest
  rank method.
- **Normal-path overhead:** paired samples of bare provider HTTP POST versus
  SQLite initialization + durable intent + claim + provider POST + durable
  completion. The report provides p50/p95/p99 and median overhead in ms and %.

## Interpretation limits

The normal-path comparison is intentionally asymmetric: the baseline omits
local durability and therefore is a lower-bound reference, not a feature-equivalent
competitor. Results include local SQLite and localhost Oracle behavior and are
specific to the machine, OS, filesystem, Python version, and current load. Do
not compare raw latency values across machines without controlled environments.

Matrix runs use real subprocess termination and the v2 TCP reset proxy. The
Oracle's database is independent of the runtime SQLite databases and remains
the source of truth for provider effect counts.

## Output

The benchmark creates a unique directory under `plugpull-runs` containing:

- `benchmark-report.json` — aggregate metrics and run metadata;
- `normal-path/` — local SQLite databases used in protected overhead samples;
- `matrices/matrix-*/fault-matrix-report.json` — complete v3 reports for every
  repetition, including Oracle truth, lookup traces, state journals, and scores.

A passing report requires every matrix repetition to pass and zero unexpected
extra effects or duplicate provider effects.
