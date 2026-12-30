# Pre-registered experiment definitions live here.

- `unified-reliability-fault-matrix-v1.toml` pre-registers the aggregate run
  across crash-point/lookup, concurrent-dispatch, refund-crash, and
  receipt-crash suites. Commit it before running the unified CLI mode.

- `multi-crash-schedule-exploration-v1.toml` pre-registers a seeded schedule
  explorer for one workflow with two sequential post-provider-commit process
  crashes, parameter shrinking, and exact schedule replay. Commit it before
  running the exploration CLI.

- `postgres-storage-parity-v1.toml` pre-registers the PostgreSQL backend
  conformance suite and concurrent budget-reservation test. Run against the
  pinned local PostgreSQL Compose service; do not merge PostgreSQL benchmark
  figures with native SQLite results.

- `storage-differential-soak-v4.toml` pre-registers the sustained SQLite/PostgreSQL
  soak experiment, including repeated worker-pool epochs, transaction rollback and
  acknowledgement-loss probes, integrity checkpoints, and budget reconciliation.
- `storage-differential-process-crash-v5.toml` pre-registers hard worker-process termination at intent, claim, and completion transaction boundaries while survivor workers continue committing effects. It requires matching recovery outcomes and clean integrity/budget reconciliation from SQLite and PostgreSQL.
- `storage-differential-resilience-v6.toml` pre-registers three waves of paired
  hard worker-process kills at intent, claim, and completion transaction
  boundaries while independent survivor processes keep committing. Two fresh
  replacement processes recover each wave concurrently; every survivor must
  make progress before each crash wave and while replacements remain alive
  after recovery. Database-server and machine-level failures are out of scope.
- `real-agent-cross-framework-recovery-v7.toml` pre-registers the two crash
  boundaries exercised through LangGraph, OpenAI Agents SDK, and MCP: after
  provider commit but before PlugPull completion, and after PlugPull completion
  but before the framework receives the tool result. It requires checkpoint or
  session restoration, replay suppression, receipt continuation, and exact
  independent Oracle counts for all six framework/phase scenarios.

## Real-agent concurrent replay V8

`real-agent-concurrent-replay-v8.toml` defines the concurrent cross-framework
shared-business-identity race and provider-crash/reconciliation replay storm.
Run it with `python -m plugpull.harness.agent_concurrent_replay_v8` after
starting the independent Oracle and installing the `agent-benchmark` extra.
