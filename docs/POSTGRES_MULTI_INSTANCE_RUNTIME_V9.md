# PostgreSQL Multi-Instance Runtime Coordination V9

## Objective

V9 verifies that independent PlugPull runtime processes coordinate through one shared PostgreSQL schema without relying on process-local locks or shared Python objects. Each child process constructs its own `PostgresStorage` and `EffectRuntime`. The parent only prepares the effect and inspects final evidence.

The experiment has two scenario families at each configured runtime-instance count:

1. **Cross-instance claim race.** Multiple runtime processes start behind a common barrier and attempt to claim the same durable effect. Exactly one process may acquire the execution lease, call the independent Effect Oracle, and persist completion. All other processes must be denied. The shared budget hold must be consumed exactly once.
2. **Cross-instance crash and recovery.** One runtime process claims the effect, commits the provider-side refund to the independent Oracle, then terminates with exit code 86 before local completion. After the execution lease expires, multiple replacement runtime processes concurrently sweep and attempt reconciliation. Exactly one reconciliation claim may resolve the effect to `COMMITTED`. A further independent process attempts completion using the stale pre-crash fence; PostgreSQL must reject and journal it.

Each scenario gets a unique PostgreSQL schema and a matching unique business/provider identity. The identity includes the execution ID, repetition, instance count, and scenario label because Oracle truth is cumulative per logical ID. All runtime processes within that scenario use the same schema and identity, but each process constructs its own storage and runtime objects and opens independent database connections.

## Scope

This is a **same-host, multi-process** coordination experiment. It validates independent runtime instances sharing PostgreSQL; it does not simulate separate physical hosts, network partitions, PostgreSQL server restart/failure, storage-device failure, or machine power loss. The provider is the local independent Effect Oracle, not a live payment provider. No live LLM is used.

## Preconditions

- PostgreSQL 16 is running from `docker/postgres-compose.yml`.
- `PLUGPULL_TEST_POSTGRES_DSN` points to that database.
- The Effect Oracle is running at `http://127.0.0.1:8765` (or the configured URL).
- The virtual environment has `plugpull[postgres,oracle,dev]` installed.

The benchmark temporarily configures the Oracle for honored idempotency and strong lookup, then restores the previous Oracle configuration. It does not reset or delete existing Oracle evidence; each case uses a unique logical identity.

## Run

Smoke run with two independent runtime instances per scenario:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness.postgres_multi_instance_v9 `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir artifacts/postgres-multi-instance-v9/smoke `
    --instances 2 `
    --repetitions 1 `
    --lease-ttl 0.8 `
    --reconcile-ttl 3.0 `
    --seed 20261230
```

Full experiment:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness.postgres_multi_instance_v9 `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir artifacts/postgres-multi-instance-v9/full `
    --instances 2,4,8 `
    --repetitions 2 `
    --process-timeout 45 `
    --lease-ttl 1.5 `
    --reconcile-ttl 5.0 `
    --seed 20261230
```

The canonical JSON report is written to:

`artifacts/postgres-multi-instance-v9/full/postgres-multi-instance-v9-report.json`

## Acceptance criteria

For every instance count and repetition:

- Every runtime worker is a distinct OS process with its own PID and `EffectRuntime` / `PostgresStorage` instance.
- Claim race: exactly one claim winner, all other instances denied, exactly one Oracle request/effect, one execution attempt, and one `EXECUTION_COMMITTED` event.
- Crash recovery: the provider owner exits with code 86 after the Oracle commit; exactly one recovery instance wins the reconciliation claim; all others are denied; exactly one `RECONCILE_COMMITTED` event is recorded.
- A stale completion attempt using the original execution fence is rejected and emits `STALE_COMPLETION_REJECTED`.
- Both scenarios finish in `COMMITTED`, with one provider request/effect, no outstanding budget hold, the expected budget consumption, and a clean storage integrity report.
- Isolated schemas are dropped after the evidence snapshot is captured.

Performance timings and process start order are descriptive only. A worker winning a race is not required to be deterministic.

## Evidence and caveats

The report intentionally omits the PostgreSQL DSN and credentials. It includes process IDs, worker outcomes, claim/reconciliation fences, final event journals, Oracle counts, budget totals, integrity results and scenario durations. PostgreSQL server logs and server-side resource telemetry are outside this V9 report.
