# Performance Optimization v1: atomic durable preparation

## Observed bottleneck

Reliability Benchmark v2 on the Windows development host measured protected
`prepare` p95 latency growing from approximately 22.8 ms at concurrency 1 to
667.984 ms at concurrency 10, 3,792.6 ms at concurrency 50, and 7,566.332 ms
at concurrency 100. Claim and completion p95 remained below 47 ms at the highest
concurrency level. The dominant contention point was therefore the preparation
path, not provider HTTP or completion. These measurements are host-specific.

## Root cause

`EffectRuntime.prepare` previously called four Storage operations in sequence:

1. `begin_run`
2. `record_intent`
3. `record_policy_decision`
4. `record_intent` again to read the current state

Each operation opened a fresh connection and acquired a `BEGIN IMMEDIATE`
writer reservation. The first three operations made durable changes, while the
last readback still acquired the writer reservation despite making no changes.
This multiplied serialized writer-lock acquisition and FULL-synchronous commit
boundaries under contention.

## Optimization

`Storage.prepare_effect` now performs run admission, idempotent intent insertion,
and first-wins policy persistence in one transaction. Event ordering remains
`RUN_BEGAN`, `INTENT_RECORDED`, followed by the corresponding policy event.
Argument conflicts still commit an `ARGS_CONFLICT` journal entry before raising
the domain exception. Repeated preparations preserve the first policy decision.

The transaction has explicit failpoints:

- `runtime.prepare.before_txn`
- `runtime.prepare.mid_txn`
- `runtime.prepare.after_commit`

A crash before commit rolls back the entire preparation; a crash after commit
leaves the fully prepared effect durable. The standalone `begin_run`,
`record_intent`, and `record_policy_decision` APIs remain unchanged for callers
that need those individual operations.

The redundant per-connection `PRAGMA busy_timeout` is removed because the
`sqlite3.connect(timeout=...)` argument already configures SQLite's busy handler.
Foreign-key enforcement and `synchronous=FULL` remain explicit.

## Expected effect

The normal runtime prepare path now executes one `BEGIN IMMEDIATE` transaction
instead of four. This reduces writer-lock acquisitions by 75% and groups the
three durable writes into one FULL-synchronous commit. It does not relax the
durability setting or change the provider idempotency/reconciliation contract.

## Validation

The unit tests verify one transaction per runtime preparation, event ordering,
first-wins policy semantics, denial and approval-required states, committed
argument-conflict events, and rollback/after-commit failpoint behavior. The
existing crash-point matrix and reliability/scalability benchmarks must be run
after this optimization to verify that the improved hot path preserves all
previous correctness invariants.

## Benchmark comparison method

Re-run the Reliability Benchmark v2 command with the same concurrency levels,
operations per worker, warmup count, Oracle configuration, and host load as the
saved v2 baseline. Compare protected throughput, prepare p95, claim/complete
p95, provider request amplification, duplicate effects, and full matrix pass
status. The report includes the prepare strategy and transaction-boundary count
for provenance. Do not attribute all observed latency changes solely to SQLite
without repeating the run and controlling background load.
