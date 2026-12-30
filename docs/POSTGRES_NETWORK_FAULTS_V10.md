# PostgreSQL Network Faults V10

## Objective

V10 adds deterministic TCP-level fault injection between independent PlugPull
runtime processes and PostgreSQL. It builds on the multi-instance coordination
proved by V9 and checks that short-lived database connections fail visibly
when the network path is interrupted, then recover safely when fresh processes
retry against the same durable ledger.

## Fault model

`PostgresTcpFaultProxy` is a protocol-agnostic TCP relay. It does not terminate
TLS or parse PostgreSQL messages. The harness can:

- reject new client connections with an abortive TCP close;
- reset all currently proxied client/server TCP pairs;
- add a bounded delay to each forwarded data chunk;
- record accepted, rejected, reset, and forwarded-byte counts.

The worker processes use a PostgreSQL URI rewritten to the local proxy. The
controller initializes schemas and reads final evidence through the original
PostgreSQL DSN, so the fault injector does not prevent independent inspection.

## Scenarios

### 1. Active transaction TCP reset

A separate worker opens a read-only PostgreSQL transaction and holds its
connection at a controller-driven second gate. The controller samples proxy
counters, releases the `pg_sleep` query, waits for query bytes to be forwarded,
and confirms the exact worker backend is executing `pg_sleep` through a separate
direct PostgreSQL observer connection. Only then does it reset the active TCP
pair. This avoids relying on a fixed sleep that can expire before the controller
is scheduled. The worker must observe a database connection error and exit
cleanly; a fresh connection through the same proxy must then succeed.

This is an in-flight transaction interruption probe, not a write transaction
or a lost-COMMIT-acknowledgement test.

### 2. Connection outage during execution claim

For each configured runtime count (default 2, 4, and 8), independent V9 worker
processes establish their preflight connections and wait at a barrier. The
controller rejects new TCP connections and aborts any already accepted proxy
connections before releasing the barrier. Every claim attempt must fail visibly,
and the effect must remain `INTENDED` with zero attempts (the canonical initial
state name in PlugPull's state machine). The harness compares the full pre-outage
ledger snapshot with the post-outage snapshot, including version, fence, budget
holds and event journal. After connectivity is restored, a fresh worker wave retries the same
business identity. The expected result is one claim winner, one Oracle provider
request/effect, one committed ledger effect, and clean integrity/budget state.

### 3. Connection outage during provider-outcome recovery

A runtime process claims the effect, commits the provider-side operation in the
independent Effect Oracle, and is hard-terminated before local completion. After
the execution lease expires, a recovery wave is released while the proxy rejects
new connections and resets accepted connections. The failed recovery attempts
must leave the durable effect
available for retry. Once connectivity returns, a fresh recovery wave races to
reconcile the known provider outcome. Exactly one reconciliation winner is
expected, all other instances are denied, and an old fencing token must still
be rejected after reconnection.

### 4. Added network latency

Five read-only `SELECT 1` round trips are executed with a configured delay per
forwarded TCP data chunk (default 3 ms). The report records individual samples,
median, and p95. These values are local diagnostic observations, not general
PostgreSQL performance claims.

## Run locally

Start PostgreSQL using the existing project Compose configuration and start the
independent Effect Oracle in a separate terminal as documented in the root
README. Then install the PostgreSQL extra if it is not already installed:

```powershell
.\.venv\Scripts\python.exe -m pip install -e ".[postgres,oracle,dev]"
```

Set the same PostgreSQL DSN used by V9 and run the V10 harness:

```powershell
$env:PLUGPULL_TEST_POSTGRES_DSN = "postgresql://plugpull:plugpull_dev_only@127.0.0.1:54329/plugpull"
.\.venv\Scripts\python.exe -m plugpull.harness.postgres_network_faults_v10 `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\artifacts\postgres-network-faults-v10 `
    --instances 2,4,8 `
    --repetitions 1 `
    --seed 20261230

$ExitCode = $LASTEXITCODE
"V10_EXIT_CODE=$ExitCode"
```

The report is written to:

`artifacts/postgres-network-faults-v10/postgres-network-faults-v10-report.json`

## Validation

Focused unit tests:

```powershell
.\.venv\Scripts\python.exe -m pytest tests/unit/test_postgres_network_faults_v10.py -v
```

PostgreSQL + Oracle integration test:

```powershell
$env:PLUGPULL_ORACLE_URL = "http://127.0.0.1:8765"
.\.venv\Scripts\python.exe -m pytest tests/integration/test_postgres_network_faults_v10_integration.py -v
```

Regression tests should also include V9 and the PostgreSQL storage conformance
suite. V10 must not be accepted solely on the unit tests; the live integration
suite and full 2/4/8 benchmark report are required.

## Success criteria

- Active TCP connection reset is observed during an in-flight PostgreSQL query.
- New connection attempts fail while the proxy is blocked and succeed after it
  is restored.
- Failed claim attempts do not mutate the pending effect.
- Replaying the same business effect after connectivity returns results in one
  provider request and one provider effect according to independent Oracle truth.
- Provider-committed work is reconciled after a network outage, with one
  reconciliation winner and no duplicate provider effect.
- A stale fencing token is rejected after reconnect and final ledger integrity
  and budget invariants pass.
- The Oracle's previous configuration is restored after the run.

## Explicit limitations

This is a same-host process and TCP-proxy experiment. It does not claim to test
multiple physical hosts, WAN routing, firewall/NAT state expiry, packet loss on
an arbitrary network, PostgreSQL process or host failure, storage-device failure,
or machine power loss. The active reset is on a read-only transaction; V10 does
not simulate the narrow case where PostgreSQL commits a write transaction but
the client loses only the COMMIT acknowledgement. Workers do not transparently
retry an active transaction: the harness demonstrates bounded failure followed
by an explicit fresh-process retry/reconciliation after connectivity returns.
The provider is the local Effect Oracle, not a live payment service.
