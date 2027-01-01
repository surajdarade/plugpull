# PlugPull Effect Oracle v1

## Purpose and trust boundary

The Effect Oracle is a provider-side simulator and the harness's independent
source of truth. Its SQLite database MUST NOT be shared with a SUT or with the
PlugPull runtime ledger. The oracle stores every valid request arrival and each
committed effect instance. The scorer should use `/admin/truth` or a database
export, never a SUT's self-reported state, to count logical effects.

## Install and run

Add the optional dependencies from `patches/pyproject-oracle-extra.patch`, then
install both development and oracle extras:

```powershell
python -m pip install -e ".[dev,oracle]"
$env:PLUGPULL_ORACLE_DB = "$PWD\oracle-ground-truth.sqlite3"
python -m plugpull.sim.oracle
```

The server binds to `127.0.0.1:8765`. Keep it local: admin endpoints are intended
for a hermetic development harness, not exposure to an untrusted network. To
require an admin token, set `PLUGPULL_ORACLE_ADMIN_TOKEN`; admin requests must
then send `X-PP-Admin-Token`.

## Endpoints

- `POST /refunds`, `/charges`, `/emails`: commit a simulated provider effect.
  Each payload must contain a stable `logical_id` supplied by the scenario.
  Supply provider idempotency with the `Idempotency-Key` header (preferred) or
  `idempotency_key` in the body.
- `GET /lookup?logical_id=...` or `?idempotency_key=...`: provider lookup.
- `GET /admin/truth`: independent request/effect history; optional `logical_id`
  filter.
- `POST /admin/config`: update simulator behavior.
- `POST /admin/reset`: clear request/effect history. Configuration is preserved
  unless `{"preserve_config": false}` is supplied.
- `GET /health`: liveness check.

## Configuration

The config fields are `idempotency_mode`, `idempotency_ttl_seconds`,
`lookup_mode`, `lookup_lag_seconds`, `default_fault`, and
`default_delay_seconds`. Updates are partial and unknown fields are rejected.

Idempotency modes:

- `honor`: repeat key returns the original provider effect.
- `ignore`: every request creates a new provider effect.
- `honor_with_ttl`: deduplicates only while the first effect is within the TTL.
- `honor_but_hash_conflict`: repeat key plus changed canonical payload returns
  HTTP 409 instead of silently replaying a different request.

Lookup modes:

- `strong`: immediately exposes committed effects.
- `eventual`: hides effects until `lookup_lag_seconds` has elapsed.
- `absent`: reports lookup as unsupported (HTTP 501).

## Per-request fault injection

A request may override the configured default using `X-PP-Fault`, with optional
`X-PP-Delay-Seconds` and `X-PP-Seed` headers. Supported fault names:

- `none`
- `drop_request`: records arrival but does not commit an effect; returns 503.
- `drop_response_after_commit`: commits the effect and returns a 599 simulation
  marker (`X-PP-Simulated-Transport-Fault: response_dropped`).
- `delay_commit`: delays before the provider transaction commits.
- `duplicate_delivery`: commits two effect instances for one logical request,
  deliberately bypassing idempotency deduplication.
- `5xx_after_commit`: commits, then returns 503.
- `slow`: delays before commit, then completes normally.
- `kill_client_after_commit`: commits and emits `X-PP-Kill-Client: true` with
  status 599 for a harness controller to act on.
- `partial`: records a partial provider effect rather than a complete one.

**Transport fidelity boundary:** `drop_response_after_commit` and
`kill_client_after_commit` remain application-level Oracle simulation modes;
they return explicit markers and do not tear down a TCP connection. The v2
crash comparison does not use these modes. It uses the separate
`plugpull.harness.transport.TcpFaultProxy`, which waits for a normal successful
Oracle response and then issues a real TCP reset on the worker-facing socket.
The Oracle still exposes its simulated modes for isolated Oracle behavior tests.

## Ground truth semantics

`oracle_requests` records each valid received request, including headers,
request body hash, seed, configured fault and terminal outcome.
`oracle_effects` records one row per provider-side effect instance. Repeated
logical IDs are intentionally allowed so duplicate commits are measurable.
`logical_effect_counts` in `/admin/truth` counts effect instances by logical ID;
more than one is a duplicate candidate for a scenario that expects one effect.

The oracle uses its own SQLite database with WAL and `synchronous=FULL`. This
models process-level service behavior; it does not emulate power loss or
packet-level network partitions. Request headers are retained for audit, with
common credential-bearing headers (`Authorization`, cookies, and `X-API-Key`)
redacted. Use synthetic scenario data only; do not send real customer records.

Add these entries to the repository `.gitignore` so the local oracle database
is not committed:

```gitignore
# PlugPull local Effect Oracle database
oracle.db
oracle-ground-truth.sqlite3
```
