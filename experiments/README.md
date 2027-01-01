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

- `postgres-multi-instance-runtime-v9.toml` pre-registers independent PlugPull
  runtime processes coordinating through one shared PostgreSQL schema. It
  covers simultaneous execution-claim races, provider-committed hard worker
  termination, cross-instance lease expiry and reconciliation, and rejection
  of completion attempts carrying a stale fence. It is a same-host
  multi-process experiment, not a multi-host or physical-infrastructure test.
## PostgreSQL Network Faults V10

`postgres-network-faults-v10.toml` pre-registers active PostgreSQL TCP reset,
connection-outage retry, provider-outcome recovery after reconnection, and an
added-latency probe. The harness routes worker connections through a local
protocol-agnostic TCP proxy and uses the independent Effect Oracle to verify
provider-side outcomes. See `docs/POSTGRES_NETWORK_FAULTS_V10.md` for the exact
fault model, commands, success criteria, and limitations.

## Agent Evaluations V1

`evals-v1.toml` defines the provider-neutral dataset, adapter, scorer, and
independent-evidence contract. The five bundled JSONL datasets are task
specifications only; no model results are embedded or implied. Use
`python -m plugpull.evals list` and `python -m plugpull.evals validate <name>`
to discover and validate them. Real model-backed runs are deferred to Evals V2.

## Agent Evaluations V3

`evals-v3-concurrent.toml` pre-registers the paired six-session direct-versus-PlugPull
concurrent ticket-creation benchmark. It uses per-session model cassettes and the
independent Effect Oracle to verify requests, committed effects, and duplicate
effects. The protected runtime backend is SQLite; do not generalize the result to
PostgreSQL or multi-host coordination.
