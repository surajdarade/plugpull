<CodeBlock language="markdown" editable>
# Production Readiness


This document describes the operational contracts, deployment requirements,
and release qualification expectations for PlugPull.

PlugPull provides durable effect execution, replay protection, and recovery
primitives. It does not automatically make an external provider transactional,
guarantee exactly-once effects across arbitrary providers, or replace the
operational responsibilities of the host application.
1. Runtime safety
Managed execution and leases
Managed executions use leases and fencing tokens to protect ownership.

A worker whose lease has expired must not be allowed to complete an effect
after another worker has acquired a newer fence. The runtime treats stale
completion attempts as ambiguous rather than allowing an obsolete provider
result to overwrite newer ownership.

The heartbeat runs in a daemon thread alongside the synchronous provider
callback. A provider/storage client should have its own bounded network and
socket timeouts. A storage call blocked beyond its driver's timeout can delay
completion of the managed call while the heartbeat thread is being joined.
Provider request timeouts
request_timeout_seconds is optional on ManagedTool. When supplied, it is
validated as finite and positive and must be less than 90% of lease_ttl to
leave a completion margin. The value is exposed as
ToolExecutionContext.request_timeout_seconds.

This is an integration contract, not a mechanism for forcibly interrupting a
Python thread. The provider callback must pass the value to its own SDK/client
request timeout. If the callback ignores it, PlugPull cannot stop the request.
When no value is configured, the context field is None and provider timeout
behaviour remains the callback's responsibility.

Example callback pattern (adapt the parameter name to the actual provider SDK):
def provider_call(arguments, context):
    return provider.refund(
        order_id=arguments["order_id"],
        idempotency_key=context.idempotency_key,
        timeout=context.request_timeout_seconds,
    )


Configure the SDK's connection timeout and read/response timeout where those
are separate controls. A single SDK timeout parameter may not bound every phase
of a request.
Async cancellation
The LangGraph and OpenAI Agents async adapters call the synchronous durable
execution path through a shared cancellation-safe helper. When the awaiting
coroutine is cancelled, it shields and waits for the worker thread to finish,
then propagates asyncio.CancelledError. Repeated cancellation requests are
also deferred while the worker is active.

This prevents the adapter coroutine from abandoning a provider operation whose
worker is still executing. It does not terminate the worker. A provider callback
that never returns and ignores its configured SDK timeout can therefore keep
the cancelled task pending indefinitely. Cancellation must not be interpreted
as proof that an external side effect was cancelled.
Lease sweeper and reconciliation
EffectRuntime.expire_stale_executions(limit=...) is the explicit sweeper entry
point. The library does not start a background scheduler automatically. The
host application must schedule it at a cadence appropriate to its lease TTL and
operational latency budget, and monitor failures. Lease expiry moves an
EXECUTING effect to UNKNOWN and invalidates the old fence.

Reconcile UNKNOWN outcomes through an independent provider lookup where the
provider offers a reliable lookup API. EffectRuntime.reconcile_lookup() only
accepts one fully committed matching observation; ambiguous, missing, malformed,
partial, or duplicate observations fail closed to NEEDS_HUMAN. Do not convert
an eventually consistent NOT_FOUND into permission to retry without a
provider-specific safety contract.
2. Storage durability
SQLite
The SQLite backend is a single-host backend. It configures WAL mode,
synchronous=FULL, foreign keys, and bounded busy timeouts. Do not place the
live database on a network filesystem or use it as a multi-host coordination
service.

Useful operational methods:
- storage.health_check() checks connectivity, schema identity, WAL mode, and
  synchronous=FULL.
- storage.verify_integrity() checks PlugPull's logical referential, state
  transition, budget, and event-journal invariants.
- storage.diagnostics_snapshot() reports connection, queue, and transaction
  counters/latencies without returning SQL credentials or application payloads.
- storage.checkpoint_passive() samples WAL checkpoint state without requesting
  a blocking truncate checkpoint.
- storage.backup_to(path, overwrite=False) creates an online SQLite backup,
  runs SQLite's integrity check, checks PlugPull schema/backend metadata, fsyncs
  the temporary file, and publishes it without overwriting an existing backup.
Example:
from pathlib import Path

backup = storage.backup_to(
    Path("backups") / "plugpull-2026-12-31.sqlite3",
)
assert backup["integrity"] == "ok"


Run backups to a separate durable volume and enforce retention outside the
library. The destination directory must be on a filesystem that supports
same-directory hard links for the no-overwrite atomic publish. overwrite=True
uses atomic replacement instead. Do not call backup_to() from inside an active
storage transaction.

A restore rehearsal should use a stopped application and a copied backup:
1. Stop all writers and retain the original database and its sidecars for
   rollback.
2. Restore/copy the backup to a new database path.
3. Construct and initialize a fresh SQLiteStorage against that path.
4. Run health_check() and verify_integrity() before directing traffic to it.
5. Verify expected effect states and application-level invariants before
   decommissioning the old database.
Do not manually copy a live database file while it is being written; use the
online backup API or SQLite's documented backup facilities.
PostgreSQL
PostgreSQL is the backend for multi-instance/server-based coordination. Run
PostgresStorage.initialize() as a bootstrap/migration role with permission to
create the configured schema (when non-public), tables, indexes, and sequences.
Normal application connections no longer issue CREATE SCHEMA; the runtime role
should receive only the DML and sequence permissions it needs on the provisioned
schema. For example, provision ownership/privileges with DBA-controlled SQL and
then connect the application with a restricted role.

PostgresStorage.health_check() verifies connectivity and PlugPull's schema
version/backend marker and reports database, schema, and server version. It does
not include the DSN or credentials.

Use PostgreSQL-native backup and restore tooling, such as a custom-format
pg_dump followed by pg_restore, with a documented retention policy and
periodic restore drills. PlugPull does not currently implement a PostgreSQL
backup API. Restrict database network access, require TLS when traffic leaves a
trusted host/network, and keep credentials in a secret manager or protected
runtime environment variables rather than source control or logs.
Schema compatibility
The current storage schema marker is version 1. Initialization checks the
marker and fails on an unsupported version; it is not a general automatic
migration engine. Before upgrading a deployment with persisted data, take and
verify a backup, apply an explicitly reviewed schema migration, then run health
and integrity checks. Do not edit pp_meta.schema_version manually to bypass a
compatibility failure.
3. Security
- Keep PostgreSQL DSNs, API keys, bearer tokens, and provider credentials out of
  source control, exception details, benchmark artifacts, and logs. Use a
  secret manager or deployment-provided secret environment variables.
- Configure arguments_redactor and result_redactor for application-specific
  secrets or personal data before persisting effect arguments/results. PlugPull
  cannot infer every domain-specific sensitive field.
- Treat provider callbacks, SDK logs, application logs, and model prompts as
  separate data egress surfaces; redacting the PlugPull ledger does not redact
  data already sent to a provider.
- The Effect Oracle is a local test simulator, not a production provider. It
  records request bodies for independent truth scoring; never send production
  customer data or real credentials to it.
- The Oracle binds to 127.0.0.1 when started with python -m plugpull.sim.oracle. Keep it loopback-only. If
  PLUGPULL_ORACLE_ADMIN_TOKEN is set, admin routes require the matching
  X-PP-Admin-Token. A set-but-empty token denies admin access; an unset token
  leaves admin routes unauthenticated for local development, so do not expose
  that mode beyond localhost. Use a non-empty high-entropy token in any shared
  test environment.
- Oracle request-header logging redacts authorization, cookie, API-key, and
  token-like headers. This is not a substitute for protecting the SQLite file
  or avoiding sensitive request bodies.
- Review dependency updates and pin deployment artifacts through your normal
  software supply-chain process. CI and Dependabot provide automated checks and
  update proposals; they are not a third-party security audit or vulnerability
  warranty.
4. Operability
At minimum, the host application should expose and alert on:
- storage health_check() failures and schema incompatibility;
- database connection/transaction failures and SQLite busy/backpressure
  diagnostics;
- stale execution lease count and age, sweeper failures, and unresolved
  UNKNOWN/NEEDS_HUMAN effects;
- provider timeout/failure rates and reconciliation outcomes;
- backup age, backup integrity, restore-drill success, and remaining storage
  capacity.
PlugPull exposes storage/runtime primitives but does not impose a logging,
metrics, alerting, scheduler, or secrets-management vendor. Integrate these
signals with the application's existing observability and operations stack.
Do not log raw provider arguments/results unless the application has explicitly
approved that data handling.
5. Release qualification
The repository CI workflow performs:
- Ruff lint and format checks;
- Mypy on the configured core/runtime scope;
- import-layer architecture checks;
- the unit, property, Oracle, and storage-contract suite on Python 3.11, 3.12,
  3.13, and 3.14, plus each integration test file in an isolated runner;
- PostgreSQL 16 storage conformance against a real service;
- PostgreSQL multi-instance and network-fault integration tests against a real
  PostgreSQL service and the Effect Oracle;
- wheel/sdist builds and Twine metadata validation;
- an installed-dependency vulnerability audit with pip-audit.
Run the local release verification subset with scripts/verify_release.ps1.

The script executes quality checks, the locally available test suite, and
import architecture checks. PostgreSQL conformance and runtime integration are
conditional on their required environment variables and services being
available. Package validation and dependency auditing run when their
respective tools are installed.

A skipped local check is not evidence that the corresponding qualification
passed. CI remains authoritative for the complete Python matrix, PostgreSQL
service-backed tests, dependency audit, and package validation.

CI gives each process/socket-heavy integration file a fresh runner to isolate
test lifecycle state.

A release is not production-qualified until CI passes on the release commit,
live PostgreSQL conformance passes, the target provider callbacks enforce
bounded timeouts and idempotency correctly, secrets/redactors are configured,
and operators have rehearsed backups, restore, sweeper, and reconciliation
procedures in the deployment environment.