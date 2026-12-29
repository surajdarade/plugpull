# PostgreSQL Storage Parity V1

## Scope

V1 adds a PostgreSQL implementation of the existing `Storage` protocol and
runs the same backend-neutral conformance suite used by SQLite. PostgreSQL is
a multi-host backend; SQLite remains a single-host backend.

The relational operation semantics are shared in `plugpull.storage._relational`.
Concrete backends own connection lifecycle, transaction boundaries, schema
creation and backend-specific diagnostics. PostgreSQL uses `READ COMMITTED`,
conditional updates as compare-and-set operations, server time for lease
calculations by default, and native row-level locking. Each operation uses a
short-lived connection; there is no process-local writer lock.

## Schema

The PostgreSQL schema is version `1`. `pp_events.event_id` uses a PostgreSQL
identity column. Epoch timestamps and budget values use `DOUBLE PRECISION` to
preserve the existing runtime's numeric contract. JSON payloads remain canonical
JSON text so both backends share serialization and fingerprints.

`PostgresStorage.initialize()` is idempotent and rejects an unknown schema
version. This V1 implementation does not yet include an online migration runner;
version upgrades require an explicit migration in a later milestone.

## Local PostgreSQL service

From the repository root:

```powershell
docker compose -f docker/postgres-compose.yml up -d
```

Wait until healthy:

```powershell
docker compose -f docker/postgres-compose.yml ps
```

Install the optional extra:

```powershell
.\.venv\Scripts\python.exe -m pip install -e ".[postgres,dev]"
```

Configure the test DSN for the current PowerShell session:

```powershell
$env:PLUGPULL_TEST_POSTGRES_DSN = "postgresql://plugpull:plugpull_dev_only@127.0.0.1:54329/plugpull"
```

Run the shared backend-neutral suite against PostgreSQL:

```powershell
.\.venv\Scripts\python.exe -m pytest tests/conformance/test_storage_contract.py -v
```

Run PostgreSQL-specific contention checks:

```powershell
.\.venv\Scripts\python.exe -m pytest tests/conformance/test_postgres_storage_conformance.py -v
```

Run the SQLite suite independently (unset the DSN first):

```powershell
Remove-Item Env:PLUGPULL_TEST_POSTGRES_DSN -ErrorAction SilentlyContinue
.\.venv\Scripts\python.exe -m pytest tests/conformance/test_storage_contract.py tests/conformance/test_sqlite_storage_conformance.py -v
```

Stop the service without deleting its volume:

```powershell
docker compose -f docker/postgres-compose.yml down
```

To destroy the local test data as well, use `down -v`. The credentials in the
Compose file are for local development only and must never be reused in a
production deployment.

## Correctness model

- `claim_execution`, `renew_lease`, `complete`, `expire_leases`, and
  reconciliation use conditional updates on current state/fence/lease values.
- Budget reservations use a conditional `UPDATE` on the shared budget row. The
  row lock serializes concurrent reservations and the limit predicate is
  evaluated against the latest committed row version.
- Journal events are inserted in the same transaction as their state change.
- Every transaction is `READ COMMITTED`; no process-local lock is part of the
  correctness boundary.
- The default lease clock is `clock_timestamp()` from the PostgreSQL server.
  Tests may inject a deterministic `Clock`.

## Current validation boundary

PostgreSQL is optional and requires `plugpull[postgres]` plus a reachable server.
SQLite regression tests and static validation run without Docker. The actual
PostgreSQL conformance and contention suites must be run against the local
Compose service before claiming backend parity. SQLite and PostgreSQL benchmark
numbers must remain separately labelled.

## Known V1 limitations

- No connection pool; one connection is opened per operation.
- No online schema migration runner beyond version detection.
- No Postgres throughput/latency claim is made until repeated native runs are
  recorded in `results/log.jsonl`.
- Cross-backend differential fault-matrix execution remains a follow-on step.
