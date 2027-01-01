# SQLite / PostgreSQL Differential Reliability V1

## Goal

Run the same deterministic reliability workloads against SQLite and PostgreSQL,
then compare normalized state, fencing, attempts, and append-only journal
outcomes. This is a correctness differential, not a throughput shootout.

## Coverage

The V1 runner executes four scenarios in the same order and with the same fixed
seed and deterministic clock against both backends:

1. Intent idempotency, argument-conflict rejection, and atomic budget rejection.
2. Competing execution claims, exclusive winner selection, and fenced completion.
3. Lease renewal, committed completion, and idempotent budget finalization.
4. Lease expiry, stale-worker rejection, reconciliation after the settle window,
   and successful retry/commit.

Each scenario runs in a fresh logical run with deterministic effect keys. The
PostgreSQL run uses a unique temporary schema, which is dropped during cleanup.
The SQLite run uses a fresh temporary database by default. A caller-supplied
SQLite path must not already exist.

## Comparison model

The runner compares semantic outcomes rather than backend-specific row IDs or
elapsed time. The event projection includes timestamp, event type, transition
states, fence, worker-presence, and payload. Database event identity values are
omitted. In the concurrent-claim scenario, the winning worker's identity is
normalized because either contender may win; the comparison still requires
exactly one winner and one denial, the same denial reason, one attempt, the same
fence, and the same final event/state sequence.

Elapsed times are reported as descriptive metadata only. They are not included
in the parity decision and must not be used as a performance conclusion from a
single run. The machine-readable JSON report records the seed, runtime
environment, per-backend normalized results, timings, and field-level mismatch
paths.

## Windows 11 / PowerShell

Start the local PostgreSQL service and configure the same DSN used by the native
conformance suite:

```powershell
docker compose -f docker/postgres-compose.yml up -d
$env:PLUGPULL_TEST_POSTGRES_DSN = "postgresql://plugpull:plugpull_dev_only@127.0.0.1:54329/plugpull"
```

Run the differential workload:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness.storage_differential `
    --seed 20261229 `
    --output artifacts/storage-differential-v1/report.json
```

A custom PostgreSQL DSN can be supplied with `--postgres-dsn`. A custom SQLite
path can be supplied with `--sqlite-path`, but it must be a new/nonexistent file.

Expected successful summary:

```text
PASS: intent_idempotency_and_budget_atomicity
PASS: exclusive_claim_and_fenced_completion
PASS: committed_completion_and_budget_finalization
PASS: lease_expiry_and_reconciliation_recovery
Parity: 4/4 passed; 0 mismatched
```

The command exits `0` only when every scenario matches. A mismatch exits `1`
and includes field-level differences in the JSON report. PostgreSQL is required;
without a DSN the command exits before executing a SQLite-only run so that a
partial run cannot be mistaken for parity evidence.

## Validation

Unit tests for determinism and mismatch reporting:

```powershell
.\.venv\Scripts\python.exe -m pytest tests/differential -v
```

Native PostgreSQL parity must be run on a machine with the PostgreSQL service
and `plugpull[postgres]` installed. The unit tests intentionally use SQLite
only and do not certify PostgreSQL parity.

## V1 boundaries

- Workloads are deterministic storage-level scenarios; they do not yet replay
  OS-process crashes, TCP faults, or real provider/agent execution.
- The concurrency scenario verifies the shared exclusive-claim boundary with
  two threads in one process. Multi-host PostgreSQL contention remains covered
  by the PostgreSQL-specific conformance tests.
- Event payloads and final domain state are compared; physical page layout,
  query plans, database identity sequences, and storage-engine diagnostics are
  intentionally excluded.
- The fixed seed derives deterministic run/effect keys. It does not currently
  randomize scenario shape; future versions can add property-generated schedules.
