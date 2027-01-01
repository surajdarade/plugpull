## Unreleased — Agent Evaluations V3

- Added a six-session concurrent agent benchmark with paired direct-control and
  PlugPull-protected conditions using the real model-backed tool loop.
- Added an independent Effect Oracle support-ticket endpoint and verified
  provider-side request/effect counts separately from the PlugPull SQLite ledger.
- Added per-session model cassette recording and strict offline replay, plus
  aggregate latency, token, cost, dispatch, and duplicate-effect comparison.
- Added a PowerShell live/replay runner, pre-registered experiment definition,
  V3 operating guide, and unit/integration coverage. The benchmark is limited to
  the bundled ticket-creation workload and SQLite protected runtime.

## Unreleased — Agent Evaluations V2

- Added real model-backed tool-calling clients for OpenAI Responses, Anthropic Messages, and Google Gemini Interactions using a provider-neutral protocol and the standard-library HTTP transport.
- Added a bounded model/tool loop with explicit tool allow-listing, JSON Schema argument checks, token/tool/turn budgets, refusal and incomplete-response handling, optional explicit-price cost accounting, and normalized agent traces.
- Added Oracle-backed sandbox order/refund/receipt tools, run-scoped provider identities, and independent request/effect verification; bundled tools do not call production payment or email systems.
- Made the failure-recovery fixture commit a refund in the Oracle and deliberately drop its response, so the model must reconcile a genuine ambiguous acknowledgement rather than a preloaded successful effect.
- Added stateless Gemini Interactions history replay that preserves all model-generated steps exactly, including thought and function-call steps, and returns function results by call ID.
- Added live-run CLI options, provider setup and safety documentation, a V2 experiment definition, and offline provider/adapter/sandbox regression tests.
- V2 is single-session and is not yet the baseline-versus-PlugPull comparative benchmark; concurrent multi-session evaluation and managed-runtime comparisons are reserved for V3.

## Unreleased — Agent Evaluations V1

- Added the provider-neutral `plugpull.evals` package with validated cases,
  datasets, normalized agent traces, run results, and aggregate metrics.
- Added built-in JSONL starter datasets for tool selection, argument extraction,
  multi-step workflows, failure recovery, and concurrent execution.
- Added sync/async callable and deterministic scripted adapters, run-scoped
  `EvalContext` identities, bounded async evaluation execution, and deterministic
  task/tool/side-effect/reliability/safety/efficiency scorers.
- Added a standard-library Effect Oracle client that cross-checks request/effect
  rows against Oracle truth; reports retain the run-scoped logical IDs inspected.
- Required independent observer provenance for provider request/effect counts;
  missing side-effect or policy evidence fails closed rather than passing.
- Added atomic JSON report output, report loading, same-dataset run comparison,
  dataset list/validation CLI commands, package data configuration, and unit tests.
- Evals V1 provides the provider-neutral dataset, trace, scoring, and reporting
  foundations; real model-backed tool-calling agents are implemented in V2.

## Unreleased — PostgreSQL Network Faults V10

- Added a protocol-agnostic PostgreSQL TCP fault proxy with abortive active-connection reset, rejection of new connections, and per-chunk latency injection.
- Added independent-process claim retry and provider-outcome recovery scenarios across network outages, backed by direct PostgreSQL ledger inspection and independent Effect Oracle truth.
- Added stale-fence verification after reconnection, active read-only transaction interruption coverage, latency samples, pre-registered experiment configuration, and explicit transport-fidelity limits.
- Hardened the active-transaction reset probe with a controller-driven query gate, reset both active and new proxy connections during outages, and corrected claim-outage ledger validation to use the canonical `INTENDED` state with full before/after snapshot comparison.
- Prevented partially ready outage waves from being released without the fault injector armed; added regression tests for initial-state and ledger-mutation scoring.
- V10 does not claim multi-host WAN coverage, PostgreSQL server failure coverage, transparent in-transaction retries, or a lost COMMIT-acknowledgement-after-server-commit test.

## Unreleased — PostgreSQL Multi-Instance Runtime V9

- Added independent OS-process runtime instances coordinating through shared PostgreSQL schemas, including execution-claim races, provider-commit crashes, concurrent reconciliation, and stale-fence rejection.
- Scoped each report case's run, effect, budget, order, and Oracle logical identities by execution, repetition, instance count, and scenario so cumulative Oracle evidence cannot leak across isolated cases.
- Added unit and integration coverage, a pre-registered experiment, and same-host multi-process scope documentation.

## Unreleased — Real-Agent Cross-Framework Crash Recovery V7

- Extended the LangGraph, OpenAI Agents SDK, and MCP session-recovery benchmark to two hard-crash boundaries: provider commit before PlugPull completion, and PlugPull completion before the framework receives the tool result.
- Added a benchmark-only ManagedTool crash hook so the second boundary terminates only after the local effect, journal, and budget transaction have committed; the existing provider callback boundary remains unchanged.
- Added pre-recovery ledger-state inspection, six framework/phase scenarios, fresh-process checkpoint/session recovery, replay suppression, receipt continuation, and independent Oracle truth scoring.
- Corrected phase-specific terminal journal validation: provider-commit crashes must finish through `RECONCILE_COMMITTED`, while framework-acknowledgement crashes must retain `EXECUTION_COMMITTED`; added explicit validation details and regression tests.
- Added a pre-registered V7 experiment, documentation, deterministic unit tests, and an optional-dependency integration test. V7 uses SQLite runtime ledgers and does not claim live LLM, live payment-provider, database-server-crash, or multi-host coverage.

## Unreleased — Storage Differential Process-Crash V5

- Added hard OS-process termination at intent, claim and completion transaction boundaries for both SQLite and PostgreSQL.
- Added a ready/go handshake that releases independent survivor workers concurrently with each crash worker, then verifies post-crash durable state and parent-process recovery.
- Added per-probe recovery latency, survivor stage latency, process exit evidence, client resource snapshots, and exact effect/attempt/budget reconciliation.
- Added a pre-registered experiment, command documentation, and SQLite subprocess regression coverage; live PostgreSQL execution remains an environment-level acceptance step.

## Unreleased — Storage Differential Load V3

- Added a repeatable SQLite/PostgreSQL load benchmark with plain effect lifecycle and shared-budget contention workloads.
- Added configurable worker scaling, warm-up, repeated trials, stage-level p50/p95/p99 latency, end-to-end throughput, process CPU/RSS snapshots, database footprint growth, SQLite diagnostics, and post-run integrity checks.
- Kept performance observations separate from semantic parity checks; backend execution order alternates across profiles to reduce ordering bias.

## Unreleased — Storage Differential Reliability V2

- Added a repeated SQLite/PostgreSQL fault-injection and concurrency matrix covering transactional rollback, lost acknowledgements after commit, execution claims, concurrent completion/budget finalization, lease expiry, reconciliation, and budget contention.
- Added normalized per-case state, attempt, event-journal, budget, and integrity comparisons with reproducible seed-based reports.

## Unreleased — SQLite / PostgreSQL Differential Reliability V1

- Added a fixed-seed storage reliability runner that executes the same four scenarios against fresh SQLite and isolated PostgreSQL stores.
- Compared normalized effect state, version, fencing, attempt counts, event traces, claim outcomes, and integrity reports while excluding backend identity values and elapsed timings from parity decisions.
- Covered intent idempotency and budget atomicity, concurrent execution claims, lease renewal and budget finalization, and lease-expiry/reconciliation recovery.
- Added field-level mismatch reporting, a JSON report, a pre-registered experiment, and deterministic unit coverage.
- Documented the boundary: V1 is a storage-level differential suite and does not yet claim OS-process crash, transport-fault, real-agent, or throughput parity.

## Unreleased — PostgreSQL Storage Parity V1

- Added a PostgreSQL schema and `PostgresStorage` implementation for the existing Storage contract, using PostgreSQL server time by default and READ COMMITTED transactions with conditional updates for claims, fencing, leases, reconciliation and budget reservations.
- Extracted shared relational operations so SQLite and PostgreSQL execute the same state-transition, journal, approval, reconciliation, budget and integrity semantics.
- Added schema-version detection, a local PostgreSQL Compose service, backend-selectable conformance fixtures, and PostgreSQL-specific concurrent budget reservation tests.
- Added operating instructions and explicit validation boundaries; native PostgreSQL parity is not claimed until the conformance suite passes against a real server.

## Unreleased — Multi-crash Schedule Exploration v1

- Added seeded schedule exploration for a single refund/receipt workflow with two sequential post-provider-commit process crashes.
- Added a recovery winner that proves the previously committed refund is replay-suppressed before the receipt crash.
- Randomized worker count, stage provider delays, lease timing margin, and burst/staggered competitor release order.
- Added deterministic schedule JSON serialization and replay, plus bounded failure confirmation and parameter shrinking that preserves the failure signature.
- Added CLI mode, pre-registered experiment definition, report/results-log output, and unit/integration coverage.
- Kept provider idempotency disabled and independently checked Oracle request/effect counts for both business effects.

## Unreleased — Multi-step Crash Recovery Reliability Benchmark v2

- Added a second crash boundary after the receipt provider commits, with the refund predecessor already committed and independently verified.
- Reused the concurrent worker harness to hold competing workers on the receipt identity while the designated worker terminates before local ledger completion.
- Added controller-driven receipt lease expiry and strong Oracle reconciliation, then verified all survivors finish without replaying the refund or receipt.
- Added CLI selection, report metadata distinguishing the receipt crash boundary, pre-registered experiment criteria, and unit/integration coverage.
- Kept Oracle idempotency disabled so provider deduplication cannot mask repeated effects.

## Unreleased — Concurrent Crash Recovery Reliability Benchmark v1

- Added a multi-process crash/recovery benchmark that terminates the designated refund lease owner after independent provider commit and before PlugPull ledger completion.
- Kept competing workers active while the controller expires the stale lease, reconciles `UNKNOWN` from strong Oracle truth, and resumes the receipt step.
- Disabled Oracle idempotency during the experiment and independently scored refund and receipt request/effect counts.
- Added CLI support, a pre-registered experiment, detailed methodology and scope limitations, and unit/integration regression coverage.

## Unreleased — Concurrent Effect Dispatch Reliability Benchmark v1

- Added a multi-process benchmark in which workers concurrently attempt the same refund and receipt effects under stable business identities.
- Configured the independent Oracle to ignore provider idempotency keys and delay commits, ensuring duplicate provider requests cannot be hidden by provider-side deduplication.
- Added a worker release gate, shared SQLite ledger validation, Oracle request/effect scoring, configuration restoration, JSON reporting, and results-log entries.
- Added pre-registered experiment criteria, CLI support, and unit/integration coverage.
- Documented single-host SQLite scope and explicit non-claims for Postgres, multi-host races, crash-under-contention, and framework-specific parallel scheduling.

## Unreleased — Real-Agent Session Reliability Benchmark v2

- Added a checkpoint/session recovery benchmark for LangGraph, OpenAI Agents SDK, and MCP.
- Added file-backed LangGraph SQLite checkpoints, OpenAI Agents SDK SQLite sessions, and an MCP stdio reconnect path backed by an application-owned recovery envelope.
- Added a multi-step plan/refund/receipt workflow that crashes after provider commit, reconciles from independent Oracle truth, restores framework/application state, suppresses a regenerated refund dispatch, and continues the receipt step.
- Added regenerated transient tool-call IDs for LangGraph and OpenAI Agents, plus process-PID verification for MCP server restart.
- Added v2 CLI selection, an expanded `agent-benchmark` extra, report schema, documentation, and unit/integration coverage.
- Kept framework persistence state distinct from PlugPull's durable business-effect identity and independent provider ground truth.

## Unreleased — Real-Agent Reliability Benchmark v1

- Added a deterministic subprocess benchmark that exercises LangGraph `ToolNode`,
  OpenAI Agents SDK `Runner`/`FunctionTool`, and MCP client/server tool execution.
- Added hard process termination after the independent Oracle commits but before
  PlugPull persists local completion.
- Added lease expiry, provider-truth lookup, fenced reconciliation, and replay
  suppression checks after process restart.
- Added a real MCP stdio client/server process boundary; OpenAI Agents uses
  `ScriptedModel`, so no live model API calls are required.
- Added Oracle request/effect truth scoring, benchmark JSON output, CLI selection,
  and an optional `agent-benchmark` dependency bundle.
- Documented v1 limits: deterministic model inputs and stable effect replay are
  tested; arbitrary framework checkpoint/session restoration and multi-host runs
  remain future work.

# Changelog

## Unreleased — Production Hardening and Release Readiness

- Added fenced lease heartbeat renewal to managed provider execution, including fail-closed ambiguity when lease ownership cannot be confirmed before persisting an outcome.
- Added an optional provider request-timeout contract through `ToolExecutionContext`; provider callbacks must apply the value to their SDK/client because Python cannot safely terminate an arbitrary running thread.
- Hardened LangGraph and OpenAI Agents async cancellation so cancellation is deferred until the synchronous durable execution worker finishes; added repeated-cancellation and ambiguous-provider-failure regressions.
- Made SQLite shutdown retryable after writer-drain timeouts and serialized concurrent close attempts; preserve primary transaction errors if rollback also fails.
- Added verified SQLite online backup publication and SQLite/PostgreSQL health checks; backup validation includes SQLite integrity and PlugPull schema/backend metadata.
- Restricted PostgreSQL custom-schema creation to explicit initialization and added best-effort rollback after failed commit acknowledgement without masking the original error.
- Tightened Effect Oracle admin-token handling and redacted additional credential-bearing request headers.
- Added production operations/recovery guidance, a local release-verification script, Python-version CI, live PostgreSQL conformance CI, packaging checks, dependency vulnerability auditing, and Dependabot update configuration.

## Unreleased — MCP Integration v1

- Added an optional MCP Python SDK v2 server adapter that exposes PlugPull-managed side-effecting tools as MCP tools.
- Required trusted run-ID, business effect-key, and policy resolvers; MCP request IDs and unverified client headers are not used as durable identity.
- Added Pydantic input-model schema exposure, MCP tool annotations, explicit durable result envelopes, and model-readable execution errors.
- Added server factory support and protocol-level in-memory client tests.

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

## Unreleased — Performance Optimization v2

- Added optional per-thread persistent SQLite connections with explicit shutdown,
  while retaining ephemeral connections as the default storage behavior.
- Added a process-wide, per-database writer gate as an alternative to SQLite-native
  contention handling; SQLite remains the cross-process correctness authority.
- Added thread-safe diagnostics for connection lifecycle, writer-gate wait,
  `BEGIN IMMEDIATE` wait, commit latency, transaction duration, and busy errors.
- Added effective SQLite PRAGMA snapshots and post-workload PASSIVE WAL checkpoint
  metrics.
- Added an architecture benchmark comparing all four connection/writer strategy
  combinations under identical shared-database protected workloads.
- Added regression tests for thread-local connection ownership/cleanup, gate sharing
  across storage instances, durability PRAGMAs, transaction metrics, and benchmark
  scoring.

## Unreleased — Performance Optimization v3

- Added an opt-in bounded SQLite writer queue with one writer-owned connection
  and a dedicated non-daemon writer thread.
- Added FIFO transaction ownership from `BEGIN IMMEDIATE` through commit or
  rollback; transactions from different callers cannot interleave.
- Added bounded queue admission, a reserved active-transaction continuation
  slot, backpressure timeouts, queue-wait/service diagnostics, and explicit
  drain-and-close lifecycle handling.
- Added queued `executemany` command support without combining independent
  transaction commit boundaries.
- Extended the SQLite architecture benchmark to compare the dedicated queue
  against SQLite-native and process-gate coordination across ephemeral and
  thread-local connection configurations.
- Added process-kill tests for pre-commit rollback and post-commit durability,
  plus representative dedicated-writer crash/reconciliation integration tests.
- Kept the default storage strategy unchanged (`sqlite_native`).


## Unreleased — Performance Optimization v4

- Added an opt-in `AdaptiveSQLitePolicy` that selects a storage architecture
  from a declared expected-concurrency hint at storage construction time.
- Added `SQLiteStorage.for_workload(...)`, immutable decision diagnostics, and
  bounded queue capacity sizing from concurrency with configured minimum and
  maximum limits.
- Kept the default `SQLiteStorage(...)` constructor and native SQLite behavior
  unchanged; no live transaction migration or automatic provider retry is added.
- Added an adaptive benchmark comparing thread-local native locking, a fixed
  thread-local dedicated queue, and the adaptive selection against independent
  Effect Oracle truth.

## Unreleased — Framework-neutral integrations v1

- Added `ManagedTool`, a synchronous framework-neutral boundary for routing side-effecting tool calls through `EffectRuntime`.
- Added stable run/tool/effect identity, argument fingerprints, generated provider idempotency keys, policy checks, and fenced execution context.
- Defaulted provider exceptions to `AMBIGUOUS`; optional provider lookup reconciles one matching committed result and fails closed on inconclusive observations.
- Added duplicate-dispatch suppression, explicit definite-failure classification, JSON input/output validation, unit tests, and integration contract documentation.
- Kept framework dependencies out of the core and runtime; framework adapters are implemented as separate optional packages/extras.

## Unreleased — LangGraph integration v1

- Added `LangGraphManagedTool`, an optional adapter that exposes framework-neutral
  `ManagedTool` instances as LangChain `StructuredTool` objects for LangGraph
  `ToolNode` and agent tool registration.
- Added stable checkpoint-thread and tool-call identity defaults, configurable
  business effect-key/run-ID resolvers, and explicit trusted policy decisions.
- Added sync and async graph-tool entry points; async invocation runs the existing
  synchronous durable execution path off the event loop.
- Added explicit errors when PlugPull refuses dispatch, preserving durable effect
  state instead of returning an ambiguous empty success result.
- Added an optional `langgraph` dependency extra and unit/ToolNode integration tests.
- Kept LangGraph imports out of PlugPull core, runtime, and framework-neutral
  integration imports.


## Unreleased — OpenAI Agents SDK integration v1

- Added `OpenAIAgentsManagedTool`, an optional adapter that exposes the
  framework-neutral `ManagedTool` as an Agents SDK `FunctionTool`.
- Added explicit trusted run context for stable PlugPull run identity, policy
  decisions/resolvers, application dependencies, and an optional input fingerprint.
- Added default SDK tool-call identity plus custom business effect-key and run-ID
  resolvers for durable replay protection across regenerated model calls.
- Added asynchronous SDK invocation that runs the existing synchronous durable
  lifecycle off the event loop; ambiguous provider failures remain fail-closed.
- Added the optional `openai-agents` dependency extra and unit/ScriptedModel
  integration coverage without importing the SDK from PlugPull core or runtime.


## Unreleased — MCP integration v1

- Added an optional MCP Python SDK v2 server adapter that exposes PlugPull-managed
  side-effecting tools as validated MCP tools with structured output.
- Required trusted run-ID, business effect-key, and policy resolvers; protocol
  request IDs and unverified client headers are not used as durable identity.
- Added conservative side-effect annotations, model-readable tool errors,
  argument-conflict handling, and an MCP server factory.
- Added framework-independent identity/replay tests and in-memory MCP
  Client/MCPServer integration coverage.


## Unreleased — Real-agent reliability benchmark v1

- Added deterministic native tool-workflow benchmarks for LangGraph, OpenAI
  Agents SDK, and MCP, with no live model API calls.
- Added hard process-crash injection after independent Oracle commit and before
  PlugPull completion, followed by lease expiry, strong provider lookup, durable
  reconciliation, framework restart, and replay-suppression verification.
- Added independent Oracle ground-truth scoring for provider request/effect counts.
- Added unique per-invocation identities and runtime database namespaces for
  repeatability, and save/restore of the Oracle's original provider configuration.
- Added CLI, documentation, optional dependency bundle (including local Oracle
  server requirements), and unit/integration tests.

## Unreleased — Unified reliability fault matrix v1

- Added one aggregate CLI mode that composes the existing crash-point and lookup
  matrix, concurrent effect dispatch, concurrent refund crash recovery, and
  multi-step receipt crash recovery suites.
- Added deterministic seed offsets, one aggregate case row per suite cell,
  suite-level pass accounting, retained detailed sub-reports, and an aggregate
  `results/log.jsonl` entry.
- Captured and restored the Oracle's original configuration around the complete
  suite, including when an individual sub-suite fails.
- Passed the configured seed through the standalone `--fault-matrix` CLI path.
- Added a pre-registered experiment definition, usage documentation, CLI tests,
  validation tests, and failure-path coverage.

## Storage Differential Soak V4

- Added a time-bounded SQLite/PostgreSQL soak harness with repeated worker-pool epochs, mixed budgeted/unbudgeted effect lifecycles, periodic transaction rollback and post-commit acknowledgement-loss probes, integrity checkpoints, budget reconciliation, latency percentiles, and client-process/database footprint measurements.
- Added an experiment specification and deterministic SQLite regression tests. PostgreSQL soak parity must be verified against a live PostgreSQL instance.

## Unreleased — Storage Differential Resilience V6

- Added paired SQLite/PostgreSQL resilience trials combining long-lived
  independent survivor processes with three waves of concurrent hard process
  termination at intent, claim, and completion transaction boundaries.
- Added concurrent replacement-process recovery, parent-controlled release
  barriers, and per-survivor progress gates before crash waves and while
  replacement processes remain alive after recovery.
- Added exact effect/attempt/budget reconciliation, crash-boundary state
  comparison, integrity assertions, resource snapshots, and recovery latency
  reporting, plus a preregistered experiment definition and regression tests.
- Explicitly scoped the experiment to application worker-process termination;
  database-server crashes, machine power loss, and multi-host network failures
  are not covered.
- Hardened survivor progress snapshot publication against transient Windows
  file-sharing locks with bounded atomic-replace retries and phase/traceback error
  diagnostics.

## 2026-12-30 — PostgreSQL Multi-Instance Runtime V9

- Added independent OS-process runtime instances that coordinate through a
  shared PostgreSQL schema using separate `PostgresStorage` and
  `EffectRuntime` objects.
- Added synchronized cross-instance claim races with one provider winner and
  shared budget finalization.
- Added provider-committed hard worker termination, competing cross-instance
  reconciliation, and stale-fence completion rejection.
- Added per-scenario schema isolation, Oracle ground-truth checks, event-journal
  snapshots, budget reconciliation, and storage integrity evidence.
