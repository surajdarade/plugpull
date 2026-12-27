# Changelog

## Unreleased

- Establish initial state-machine, storage-contract, and SQLite-schema foundations.
- Implement SQLite storage operations for run admission, effect intent,
  policy decisions, approvals, claims, leases, completion, reconciliation,
  budget holds, and ledger integrity verification.
- Add deterministic clock injection and SQLite storage conformance tests.
- Add a framework-independent `EffectRuntime` for durable preparation, fenced
  claims, lease expiry, and conservative provider-lookup reconciliation.
- Add a subprocess crash controller, naive/protected refund workers, and an
  independent Oracle-truth scorer for the first process-crash comparison.
- Add an end-to-end integration test and document the experiment's provider
  assumptions and initial simulated transport-fault boundary (v1).
- Replace the Oracle's simulated HTTP 599 lost-response marker in the crash
  comparison with a localhost TCP proxy that issues an abortive reset only after
  receiving a successful upstream Oracle response; record transport evidence in
  report schema v2 and add proxy and end-to-end regression tests.


## Unreleased — Fault Matrix v3

- Added a deterministic crash-point and provider-reconciliation matrix with nine cases.
- Added explicit provider lookup observations and recovery traces to matrix reports.
- Exposed read-only SQLite effect-event history for independent recovery diagnostics.
- Exercised worker death before dispatch, after commit/before response, after response/before local completion, inside completion transaction, and after completion commit.
- Verified strong, eventual, and unsupported lookup behavior; inconclusive lookup remains fail-closed to `NEEDS_HUMAN`.

## Unreleased — Reliability Benchmark v1

- Added repeatable multi-run execution of the Fault Matrix v3 recovery scenarios.
- Added seed-recorded deterministic case ordering and controller-observed recovery latency.
- Added policy-correct recovery, duplicate/unexpected effect, request-amplification, and human-escalation metrics.
- Added p50/p95/p99 summaries using nearest-rank percentiles.
- Added a separately labelled normal-path latency comparison between bare provider HTTP and durable protected execution.
- Added benchmark CLI mode and an aggregate JSON report referencing each full matrix report.

## Reliability Benchmark v2

- Added synchronized concurrency sweeps for direct provider HTTP and protected
  PlugPull execution at configurable worker levels.
- Added separate cold SQLite initialization measurements and steady-state
  prepare/claim/provider/completion latency distributions.
- Added shared-database SQLite contention measurements, throughput, error rates,
  and independent Oracle effect-count verification.


## Unreleased — Performance Optimization v1

- Added atomic `Storage.prepare_effect` to combine run admission, durable intent,
  and first-wins policy persistence into one SQLite transaction.
- Added preparation crash boundaries and tests for rollback and post-commit
  durability.
- Removed the redundant SQLite busy-timeout PRAGMA; the connection timeout
  argument already installs the busy handler.
- Added benchmark report metadata describing the preparation transaction path.
