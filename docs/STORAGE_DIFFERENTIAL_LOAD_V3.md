# Storage Differential Load V3

## Purpose

V3 adds controlled steady-state load measurements to the V1/V2 semantic and fault-injection suites. It compares the current SQLite and PostgreSQL storage implementations under the same seeded workloads and worker levels. V3 is a benchmark, not a storage implementation change.

## Workloads

- `plain_lifecycle`: begin with pre-created run, then repeated intent, allow-policy, execution-claim and committed-completion transactions without budget rows.
- `shared_budget_contention`: the same lifecycle, with every worker reserving and consuming against one shared budget key. This intentionally creates a hot budget row and measures contention.

Each run uses a fresh SQLite database or PostgreSQL schema. Warm-up effects are executed first and excluded from measured latency and throughput. Worker threads synchronize at a barrier before measured operations. Backend execution order alternates across repetition, worker count and workload.

## Measurements

For each backend/workload/worker/repetition profile the report captures:

- End-to-end effect throughput and storage transaction throughput (four measured storage transactions per effect).
- p50/p95/p99 and additional distribution statistics for intent, policy, claim, completion and end-to-end latency, using nearest-rank percentiles.
- Process CPU time/utilization and current RSS before/after where supported.
- Database footprint before/after; SQLite includes the main database, WAL and shared-memory files, while PostgreSQL uses total relation size for the isolated schema.
- SQLite connection/transaction diagnostics and effective durability pragmas.
- Effect/attempt/event counts, budget aggregates, and a full storage integrity check.

Initialization and post-run integrity verification are reported separately from measured workload time. RSS readings are process-level snapshots, not per-thread attribution. Database byte growth is not a direct measure of write amplification.

## Default profile

Defaults are three repetitions, worker levels 1/2/4/8/16/32, ten measured effects per worker, two warm-up effects per worker, and both workloads. This yields 36 backend-paired profiles (12 worker/workload combinations across three repetitions), each profile containing an isolated run per backend.

## Run

Start the development PostgreSQL service and set its DSN:

```powershell
docker compose -f docker/postgres-compose.yml up -d
$env:PLUGPULL_TEST_POSTGRES_DSN = "postgresql://plugpull:plugpull_dev_only@127.0.0.1:54329/plugpull"
```

Run a small smoke benchmark first:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness.storage_load_v3 `
    --seed 20261229 `
    --repetitions 1 `
    --workers 1,2 `
    --operations-per-worker 3 `
    --warmup-per-worker 1 `
    --output artifacts/storage-load-v3/smoke-report.json
```

Run the default benchmark:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness.storage_load_v3 `
    --seed 20261229 `
    --repetitions 3 `
    --workers 1,2,4,8,16,32 `
    --operations-per-worker 10 `
    --warmup-per-worker 2 `
    --output artifacts/storage-load-v3/report.json
```

Increase `--operations-per-worker` (for example, 50 or 100) for more stable tail-latency estimates. Keep the same machine, database configuration and workload parameters when comparing releases.

## Acceptance and interpretation

A profile passes only if both backends finish the requested effects, all effects are committed, attempts match expected effects, the budget is fully consumed with no held amount where applicable, and both integrity reports are clean. The cross-backend comparison checks those semantic aggregates; it does not require timing equality.

The benchmark does not claim that one backend is universally faster. Results depend on hardware, database configuration, connection strategy, cache state, concurrency and workload mix. The PostgreSQL implementation currently creates a fresh connection per storage operation; no connection pool is introduced by this benchmark. Use larger workloads and additional independent runs before drawing performance conclusions.

PostgreSQL schemas are uniquely named and dropped after each profile. Run only against a disposable development/test database, never a production database. Reports contain benchmark metadata and normalized result counts, not DSN values.
