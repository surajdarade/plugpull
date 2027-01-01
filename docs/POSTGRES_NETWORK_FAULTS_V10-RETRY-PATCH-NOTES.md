# PostgreSQL Network Faults V10 — Retry Patch Notes

## Defects corrected from the first Windows live run

1. The claim-outage acceptance check expected `PENDING`. PlugPull's actual initial effect state is `INTENDED`. The prior check therefore failed without proving that the ledger had changed.
2. The active-transaction probe used a fixed 750 ms delay after its ready marker. On a delayed host, the query could be sent before the controller sampled the proxy byte counter, causing the probe to miss the in-flight connection.
3. The outage callback rejected new connections but did not explicitly reset already accepted proxy streams.
4. A partially ready worker wave could be released before all workers reached the barrier, potentially permitting work to proceed without the intended fault being armed.

## Changes

- Claim outage now captures a complete pre-outage ledger snapshot and compares state, version, fence, attempt count, budget, budget holds, integrity and event journal against the post-outage snapshot. It also validates the canonical `INTENDED` baseline and zero attempts.
- The active transaction worker publishes its PostgreSQL backend PID and waits at a second controller-driven query gate. The controller samples proxy counters, releases the query, confirms forwarded query bytes and verifies that the exact backend is actively executing `pg_sleep` through a direct PostgreSQL observer connection before resetting the TCP pair.
- Both claim and recovery outage phases reject new connections and reset already accepted proxy streams.
- Worker waves are killed and rejected before the gate is released when not every process reaches readiness.
- Added regression tests for the canonical state, full-snapshot mutation detection, and backend PID marker validation.

## Local validation performed for this patch

- Focused V10 unit tests: 14 passed.
- Focused V10/V9/PostgreSQL test selection: 35 passed, 6 skipped.
- Python compile check: passed.
- PostgreSQL conformance and V9/V10 integration tests were skipped in this environment because no live PostgreSQL DSN and Effect Oracle URL were configured. The live V10 benchmark has not been rerun here.
