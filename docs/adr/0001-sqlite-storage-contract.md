# ADR 0001: SQLite storage semantics and stable effect identifiers

- Status: Accepted for v0.1 implementation
- Date: 2026-12-26

## Context

PlugPull needs a backend-neutral atomic storage contract. SQLite is the first
backend and is intentionally single-host. Every state transition must be
committed atomically with its event-journal record. Execution claims and
completions must use compare-and-set predicates, and budget reservations must
be atomic with intent creation.

The blueprint specifies UUIDv5 effect identifiers under a project-owned
`PLUGPULL_NAMESPACE`, but does not provide the namespace UUID value.

## Decisions

1. Use SQLite WAL mode with `synchronous=FULL`, foreign keys enabled on every
   connection, and `BEGIN IMMEDIATE` for write transactions.
2. Use an injectable `Clock` interface. Production uses Unix wall-clock time;
   tests use a deterministic fake clock.
3. Derive effect IDs with UUIDv5 and the immutable namespace UUID
   `8d987b35-5708-4f9e-9a91-bb7a1b3bfc31`. The namespace is part of the durable
   idempotency contract and must not change after ledgers or provider requests
   have been created.
4. Use an execution fence that monotonically increases on claim and lease
   expiry. Reconciliation claims also advance the same fence so stale
   reconciliation workers cannot resolve an effect after a later claimant.
5. Require the settle window to elapse before accepting `NOT_EXECUTED` from the
   generic storage API. This is a conservative guard; a future reconciler may
   add an explicit, separately reviewed keyed-retry authorization path.
6. Preserve the first policy decision. A granted approval authorizes the
   persisted `REQUIRE_APPROVAL` decision without rewriting it to `ALLOW`.

## Consequences

- Storage operations are deterministic under a fixed clock and serialized by
  SQLite's single-writer transaction model.
- Process-kill durability is targeted; this does not claim power-loss testing.
- Changing the UUID namespace requires a schema/data migration and must never
  be done as a routine refactor.
- The conservative settle-window rule may delay safe retry for keyed providers,
  but avoids trusting an early negative lookup.

## Verification

`tests/conformance/test_sqlite_storage_conformance.py` exercises idempotent
admission, intent deduplication and argument conflicts, atomic budget holds,
first-wins policy, approvals, execution claims, fencing, retries, ambiguous
outcomes, lease expiration, reconciliation, operator resolution, and integrity
checks.
