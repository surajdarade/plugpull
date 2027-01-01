# Findings

Record each reproducible failure discovered by the harness. Include the SUT, scenario,
seed, crash plan, observed oracle truth, expected invariant, root cause, and regression test.

No findings have been recorded yet.

## PP-CRASH-001 — Unprotected retry duplicates a committed effect

- **SUT:** Naive reference worker (no durable PlugPull effect ledger).
- **Scenario:** Synthetic refund; provider commits, then returns the Oracle's
  `drop_response_after_commit` simulation marker; controller kills the worker;
  replacement worker retries without an idempotency key.
- **Observed Oracle truth:** 2 request arrivals and 2 provider effect instances
  for the same logical refund in the integration experiment.
- **Expected invariant:** At most one provider effect instance for this logical
  refund.
- **Root cause:** The restarted worker has no durable intent/reconciliation
  state and cannot distinguish a request that did not commit from one that
  committed without a persisted acknowledgement. It submits a second unkeyed
  request.
- **Protected comparison:** The reference runtime persists intent and an
  execution claim before the provider call. After lease expiry it consults the
  independent provider lookup and resolves the single committed effect. The
  Oracle observes one request and one provider effect instance.
- **Regression test:** `tests/integration/test_crash_harness.py`.
- **Boundary:** The Oracle fault is currently an HTTP marker, not a real TCP reset.
  The controller does perform a real OS-level child-process kill.
