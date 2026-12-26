# Crash Harness v1

## Purpose

The first outside-plane experiment demonstrates the difference between a naive
retrying agent and a protected agent after a provider-side effect commits but the
worker does not persist a successful completion.

The harness uses three isolated processes/planes:

1. **Effect Oracle** — separate provider simulator and independent ground-truth DB.
2. **SUT worker** — child process running either the naive or protected workflow.
3. **Harness controller** — parent process that observes the crash-point event,
   forcibly terminates the worker with the OS process API, starts a replacement,
   and reads the Oracle truth for scoring.

The Oracle DB must never share a path with either SUT runtime ledger.

## Run it

Install the project extras:

```powershell
python -m pip install -e ".[dev,oracle]"
```

In terminal 1, start the Oracle:

```powershell
$env:PLUGPULL_ORACLE_DB = "$PWD\oracle-ground-truth.sqlite3"
python -m plugpull.sim.oracle
```

The server binds to `127.0.0.1:8765` by default. In terminal 2, run the
comparison:

```powershell
python -m plugpull.harness `
  --oracle-url http://127.0.0.1:8765 `
  --work-dir .\plugpull-runs
```

When admin-token protection is enabled, set the same
`PLUGPULL_ORACLE_ADMIN_TOKEN` in both terminals. The controller uses it only for
Oracle administration and ground-truth access.

The controller creates one runtime SQLite DB per SUT and a `report.json` under
a unique run directory. It resets Oracle request/effect history between the two
scenarios while preserving the configured provider contract.

## Experiment sequence

For each scenario the worker submits one synthetic `$125.00` refund. The Oracle
commits it, then returns its deterministic
`drop_response_after_commit` marker. The worker flushes a crash-point event; the
controller immediately kills that worker process. The worker does not persist a
provider success or completion acknowledgement.

- **Naive:** the restarted worker has no durable effect ledger and retries
  without a provider idempotency key. The Oracle therefore records a second
  effect instance.
- **Protected:** the first worker persisted intent and claimed execution before
  sending the request. The restarted worker waits for the old execution lease
  to expire, moves the effect to `UNKNOWN`, performs provider lookup by logical
  ID, and resolves `COMMITTED` from the single committed Oracle record. It does
  not submit a second provider request.

The scorer consumes only Oracle `/admin/truth` output. It does not trust worker
stdout, worker exit status, or the local PlugPull ledger to count effects.

## Expected result

| Scenario | Oracle requests | Oracle effect instances | Expected score |
|---|---:|---:|---|
| Naive | 2 | 2 | Pass |
| Protected | 1 | 1 | Pass |

These are acceptance criteria for this deterministic experiment, not benchmark
performance results. The harness records the actual observations in its JSON
report; it does not append synthetic numbers to `results/log.jsonl`.

## Correctness boundary and limitations

- The Oracle's current `599` response is a **simulation marker**. It is not a
  real TCP reset or a packet-level response drop. The worker receives the marker
  and signals the controller; the controller then performs a real OS-level
  process kill before the worker can acknowledge completion in PlugPull storage.
- This validates process-crash recovery after a provider commit under a strong
  lookup contract. It does not yet validate packet loss, power loss, kernel
  failure, multi-host coordination, or every provider's consistency behavior.
- The protected case uses the Oracle's `strong` lookup mode and declares a keyed
  idempotent provider contract. If lookup is absent, malformed, partial, or
  returns multiple effect instances, the reference runtime fails closed to
  `NEEDS_HUMAN`. It does not blindly retry from `NOT_FOUND`.
- The outcome is not a general exactly-once guarantee. It is one successful
  effectively-once recovery demonstration under explicit provider assumptions.
- The worker uses a fixed synthetic refund payload. It is a harness fixture, not
  a production payment integration.

## Relevant implementation

- `plugpull.runtime.EffectRuntime`: framework-independent durable workflow.
- `plugpull.harness.controller`: process lifecycle and external scorer orchestration.
- `plugpull.harness.worker`: naive and protected subprocess workloads.
- `plugpull.harness.scorer`: independent Oracle truth scoring.
- `tests/integration/test_crash_harness.py`: end-to-end process-kill experiment.
