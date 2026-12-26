# PlugPull Fault Matrix v3

## Purpose

Fault Matrix v3 expands the single v2 post-commit TCP reset into a deterministic
crash-point and provider-reconciliation experiment. It records provider lookup
observations separately from local SQLite state-transition events and scores
provider truth independently from the SUT's report.

## Run

Start the Effect Oracle in one terminal:

```powershell
$env:PLUGPULL_ORACLE_DB = "$PWD\plugpull-runs\oracle-fault-matrix.sqlite3"
.\.venv\Scripts\python.exe -m plugpull.sim.oracle
```

Run the matrix in another terminal:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness --fault-matrix `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs
```

The report is written to a unique `matrix-<id>/fault-matrix-report.json`
directory. The report uses schema version 3.

## Crash points

| Crash point | Mechanism | Expected local recovery |
|---|---|---|
| `before_dispatch` | Worker is killed after durable claim and before provider HTTP dispatch | `NEEDS_HUMAN`; Oracle has zero requests/effects |
| `after_commit_before_response` | Proxy receives a successful provider response and sends TCP RST before forwarding response bytes | Depends on lookup contract |
| `after_response_before_completion` | Proxy forwards the complete response; worker is killed before local completion persistence | Depends on lookup contract |
| `during_completion_persistence` | `complete.mid_txn` failpoint invokes `os._exit(137)` before SQLite commits | Lease expires; strong lookup resolves `COMMITTED` |
| `after_completion_commit` | `complete.after_commit` failpoint invokes `os._exit(137)` after SQLite commits | Restart reads durable `COMMITTED`; lookup is skipped |

## Provider lookup modes

- **Strong:** after provider commit, lookup returns `FOUND` and one committed effect; runtime resolves `COMMITTED`.
- **Eventual:** the test configures a lookup lag longer than the experiment. Immediate lookup returns `NOT_FOUND`; runtime resolves `NEEDS_HUMAN`.
- **Absent:** the provider reports lookup as unsupported (HTTP 501); runtime resolves `NEEDS_HUMAN`.

The current reference runtime deliberately does not infer `NOT_EXECUTED` from
`NOT_FOUND`. A later provider-contract milestone may add an explicit, opt-in
settlement proof for safe retries. Until then, `NEEDS_HUMAN` is the expected
safe result for inconclusive lookup, even when the experiment's controller knows
that a particular crash happened before dispatch.

## Report observability

Each case includes:

- crash point and lookup mode;
- initial and recovery worker exit codes;
- transport event (TCP reset or complete response forwarded), when applicable;
- lookup start and completion, HTTP status, lookup status, consistency, and visible effect IDs;
- reconciliation result and reason;
- SQLite state-transition event history, including lease expiry and reconcile events;
- independent Oracle request/effect truth and score.

## Acceptance rules

The expected provider request/effect count is zero for `before_dispatch` and one
for every case after dispatch. No scenario may create duplicate provider effect
instances. The expected local state is `COMMITTED` when a strong lookup finds the
committed effect or the local completion transaction already committed. The
expected local state is `NEEDS_HUMAN` when lookup is eventual and returns
`NOT_FOUND`, or when lookup is unsupported. These conservative states are
scored as correct behavior, not as successful delivery.

This matrix does not claim exactly-once semantics. It validates the reference
runtime's recovery behavior under the configured Oracle lookup contracts.

## Benchmark integration

Reliability Benchmark v1 can repeat this matrix. An optional `execution_seed`
in the report controls a deterministic shuffle of the case order; per-case
logical IDs remain unique. Each recovery event also records
`controller_recovery_latency_ms`, measured from the controller's post-crash
recovery window through worker completion. See
[RELIABILITY_BENCHMARK_V1.md](RELIABILITY_BENCHMARK_V1.md) for aggregate metrics
and interpretation limits.
