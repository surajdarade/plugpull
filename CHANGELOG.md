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
