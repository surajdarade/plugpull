# PlugPull

**Pull the plug on your AI agent mid-action and prove it still does the right thing.**

PlugPull crash-tests agent setups from the outside against an independent ground truth, and ships a small reference runtime that makes agent actions safe to retry, resume and audit.

## Project status

The foundational reliability programme V1–V10 and Evals V1–V3 are implemented: durable effect execution, SQLite/PostgreSQL storage, independent Effect Oracle verification, crash recovery, concurrency, framework replay, PostgreSQL network-fault recovery, and agent evaluation/benchmarking. Production hardening now covers lease heartbeats, cancellation-safe async adapters, SQLite backup/health checks, PostgreSQL bootstrap/health checks, and Oracle credential-redaction controls. See [docs/PRODUCTION_READINESS.md](docs/PRODUCTION_READINESS.md) for deployment assumptions, operating procedures, and the release qualification checklist. Production qualification still requires passing the repository CI workflow, live PostgreSQL conformance, provider-specific timeout/idempotency verification, and environment-level restore/recovery drills.

## Scope and guarantees

PlugPull does not claim exactly-once delivery. Its target is effectively-once effects under explicitly stated provider and storage assumptions, while surfacing ambiguous outcomes as `UNKNOWN` rather than guessing.

The harness and its independent effect oracle remain central product components. The reference runtime is one system under test as well as a reusable library. The reliability suite now includes process crashes, multi-instance PostgreSQL coordination, and PostgreSQL TCP network faults. The separate `plugpull.evals` package evaluates agent task behavior with deterministic scorers and real model adapters. Evals V2 uses explicit allow-listed tools backed by the simulated Effect Oracle; it does not connect to production customer systems.

## Development

Requires Python 3.11+.

```powershell
py -3.14 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
.\.venv\Scripts\python.exe -m pytest
.\.venv\Scripts\ruff.exe check .
.\.venv\Scripts\mypy.exe
.\.venv\Scripts\lint-imports.exe
```


## Production hardening and release checks

The runtime renews fenced execution leases during long provider callbacks. Configure
`request_timeout_seconds` on `ManagedTool` and make the provider callback apply
`ToolExecutionContext.request_timeout_seconds` to its SDK/client; PlugPull cannot
forcibly terminate a running Python thread. LangGraph and OpenAI Agents async
adapters defer cancellation until their durable worker execution has finished.

SQLite exposes `health_check()`, `verify_integrity()`, diagnostics, passive WAL
checkpointing, and verified online `backup_to()`. PostgreSQL exposes
`health_check()` and creates custom schemas only during explicit initialization;
normal application connections need no schema-creation privilege. The host
application is responsible for scheduling stale-lease expiry, alerting, backups,
and reconciliation operations.

Run the release checks from PowerShell with:

```powershell
.\scripts\verify_release.ps1
```

Set `PLUGPULL_TEST_POSTGRES_DSN` to include live PostgreSQL conformance. The CI
workflow also validates Python 3.11–3.14, builds wheel/source distributions,
and runs the PostgreSQL 16 conformance job. See
[docs/PRODUCTION_READINESS.md](docs/PRODUCTION_READINESS.md) before deployment.

## Run the crash comparison

Install the development and Oracle extras:

```powershell
python -m pip install -e ".[dev,oracle]"
```

Start the independent Oracle in one terminal:

```powershell
$env:PLUGPULL_ORACLE_DB = "$PWD\oracle-ground-truth.sqlite3"
python -m plugpull.sim.oracle
```

Run the controller in another terminal:

```powershell
python -m plugpull.harness --oracle-url http://127.0.0.1:8765 --work-dir .\plugpull-runs
```

The initial deterministic experiment expects two provider-side refund effects
from the naive retry and one from the protected recovery. A local TCP proxy now
waits for the Oracle's successful commit response and then resets the worker-side
connection without forwarding the response. Results include the proxy event and
are scored from the Oracle's independent ground truth under a unique run directory.
See [docs/CRASH_HARNESS.md](docs/CRASH_HARNESS.md) for the sequence, assumptions,
and transport-fidelity limitations.

## Agent evaluations (Evals V1 and V2)

List and validate the bundled evaluation datasets:

```powershell
.\.venv\Scripts\python.exe -m plugpull.evals list
.\.venv\Scripts\python.exe -m plugpull.evals validate failure_recovery
```

The `plugpull.evals` API provides versioned JSONL datasets, deterministic
scorers, model-neutral traces, and JSON reports. Evals V2 adds OpenAI Responses,
Anthropic Messages, and Gemini Interactions clients, a bounded tool-calling loop,
and a simulated Effect Oracle sandbox. See [docs/EVALS_V1.md](docs/EVALS_V1.md)
for the framework contract and [docs/EVALS_V2.md](docs/EVALS_V2.md) for provider
configuration, live-run commands, and the safety boundaries.

## Engineering rules

- Interfaces first, tests second, implementation third.
- Core and runtime remain independent of agent frameworks and integrations.
- Unit tests do not access the network; the effect oracle runs locally.
- Every discovered failure becomes a regression test and a finding.
- Benchmark numbers are generated from recorded runs; never invent or hand-edit them.

## License

MIT. See `LICENSE`.


### Crash-point and reconciliation matrix (v3)

With the Effect Oracle running at `http://127.0.0.1:8765`, execute:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness --fault-matrix `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs
```

The v3 matrix exercises crashes before dispatch, after a provider commit but
before response delivery, after response receipt but before local completion,
inside the local completion transaction, and immediately after its durable
commit. It also tests strong, eventual, and unsupported provider lookup. The
report contains explicit lookup observations and the SQLite state-transition
event history for each case. Inconclusive lookup is expected to fail closed to
`NEEDS_HUMAN`; the matrix never treats an eventual or unsupported `NOT_FOUND`
as permission to retry.

## Reliability Benchmark v1

PlugPull can repeat the nine-case crash/reconciliation matrix and produce
reliability metrics plus a separately labelled normal-path overhead comparison.

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness --benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs `
    --repetitions 3 `
    --samples 20 `
    --warmup-samples 2 `
    --seed 20261226
```

See [Reliability Benchmark v1](docs/RELIABILITY_BENCHMARK_V1.md) for metric
definitions, interpretation limits, and report structure.

## Reliability Benchmark v2: concurrency and contention

After starting the Effect Oracle, run the concurrency benchmark:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness --scale-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs `
    --concurrency-levels 1,10,50,100 `
    --operations-per-worker 5 `
    --warmup-operations-per-worker 1 `
    --startup-samples 5 `
    --seed 20261227
```

This reports SQLite startup separately from steady-state operation costs and
compares direct provider HTTP with protected execution under a shared SQLite
database. See [Reliability Benchmark v2](docs/RELIABILITY_BENCHMARK_V2.md) for
methodology, limitations, and the optional 500-worker stress level.


## Concurrent effect dispatch reliability benchmark v1

This benchmark races independent OS processes on the same business effect keys
across a two-step workflow (refund, then receipt email). All processes share one
SQLite ledger. The independent Effect Oracle deliberately runs with provider
idempotency disabled and a controlled delay, so duplicate requests cannot be
masked by provider-side key handling.

```powershell
$RunDir = ".\plugpull-runs\concurrent-effect-dispatch-v1"
New-Item -ItemType Directory -Force $RunDir | Out-Null

.\.venv\Scripts\python.exe -m plugpull.harness `
    --concurrent-effect-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir $RunDir `
    --agent-worker-counts 2,4,8 `
    --provider-delay-seconds 0.2 `
    --agent-process-timeout 120 `
    --agent-http-timeout 30 `
    --agent-step-timeout 45 `
    --seed 20261230
```

The pass criteria require exactly one Oracle request and committed provider
effect for each business step, two `COMMITTED` PlugPull ledger records, and
completion by every worker. This is a single-host SQLite test, not a multi-host
or Postgres concurrency result. See
[`docs/CONCURRENT_EFFECT_DISPATCH_V1.md`](docs/CONCURRENT_EFFECT_DISPATCH_V1.md)
and the pre-registered plan at
[`experiments/concurrent-effect-dispatch-v1.toml`](experiments/concurrent-effect-dispatch-v1.toml).


### Performance Optimization v1

The runtime's SQLite preparation hot path uses one atomic `prepare_effect`
transaction for run admission, intent creation, and first-wins policy persistence.
This replaces four sequential `BEGIN IMMEDIATE` boundaries while retaining
FULL-synchronous durability. See [`docs/PERFORMANCE_OPTIMIZATION_V1.md`](docs/PERFORMANCE_OPTIMIZATION_V1.md)
for the rationale and validation methodology.

## SQLite concurrency architecture benchmark (Performance Optimization v2–v3)

This benchmark compares per-context connections against per-thread connection
reuse, combined with SQLite-native writer locking, a process-wide per-database
writer gate, or a bounded dedicated writer queue. It reports connection setup,
gate/queue wait, `BEGIN IMMEDIATE` wait, commit/transaction latency, busy errors,
effective PRAGMAs, and WAL checkpoint state. Every strategy retains WAL +
`synchronous=FULL` and the same durable runtime operations.

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness --sqlite-architecture-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs `
    --concurrency-levels 1,10,50,100 `
    --operations-per-worker 5 `
    --warmup-operations-per-worker 1 `
    --startup-samples 5 `
    --sqlite-connection-modes ephemeral,thread_local `
    --sqlite-writer-coordinations sqlite_native,process_gate,dedicated_queue `
    --sqlite-writer-queue-capacity 128 `
    --sqlite-writer-queue-admission-timeout 30 `
    --seed 20261228
```

See [SQLite concurrency architecture benchmark](docs/SQLITE_CONCURRENCY_ARCHITECTURE_V1.md)
for methodology and limitations. The process-local writer gate does not coordinate
other processes or hosts; SQLite's own locks remain authoritative.

## Performance Optimization v3: serialized SQLite writer

The optional `dedicated_queue` writer strategy sends SQLite transaction
commands to one dedicated writer thread and one writer-owned connection. The
queue is bounded, applies backpressure, and preserves transaction ownership
from `BEGIN IMMEDIATE` through commit or rollback. Independent transactions
retain independent `synchronous=FULL` commit boundaries; this version does not
batch separate transactions. SQLite WAL locking remains authoritative across
processes, and the default storage strategy is still `sqlite_native`.

Compare all six connection/writer combinations:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness --sqlite-architecture-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs `
    --concurrency-levels 1,10,50,100 `
    --operations-per-worker 5 `
    --warmup-operations-per-worker 1 `
    --startup-samples 5 `
    --sqlite-connection-modes ephemeral,thread_local `
    --sqlite-writer-coordinations sqlite_native,process_gate,dedicated_queue `
    --sqlite-writer-queue-capacity 128 `
    --sqlite-writer-queue-admission-timeout 30 `
    --seed 20261229
```

Run the full crash/reconciliation matrix with the dedicated writer:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness --fault-matrix `
    --sqlite-writer-coordination dedicated_queue `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs
```

See [Serialized SQLite writer architecture](docs/SQLITE_SERIALIZED_WRITER_V1.md)
for queue capacity semantics, shutdown behavior, durability guarantees,
diagnostics, and limitations.


## Performance Optimization v4: adaptive SQLite execution architecture

The opt-in `SQLiteStorage.for_workload(...)` factory evaluates a deterministic
policy once from an expected-concurrency hint. It selects thread-local
connections with SQLite-native locking below the configured high-contention
threshold, and thread-local connections with the bounded dedicated writer
queue at or above that threshold. The decision is immutable for the storage
instance lifetime and is included in diagnostics. The default `SQLiteStorage`
constructor remains unchanged.

Compare the policy against the native baseline and a fixed dedicated-writer
candidate:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness --adaptive-sqlite-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs `
    --concurrency-levels 1,10,50,100 `
    --operations-per-worker 5 `
    --warmup-operations-per-worker 1 `
    --startup-samples 5 `
    --adaptive-queue-threshold 10 `
    --seed 20261228
```

See [Adaptive SQLite architecture](docs/ADAPTIVE_SQLITE_ARCHITECTURE_V1.md)
for policy selection, queue sizing, lifecycle, safety limits, and benchmark
interpretation. The policy is workload-hint driven, not a live auto-tuner;
SQLite-native locking remains authoritative across processes.


## Framework-neutral managed tool integration v1

`plugpull.integrations.ManagedTool` is the first adapter boundary for routing a
side-effecting Python tool through the durable runtime. It requires a stable
`run_id` and caller-supplied `effect_key`, fingerprints JSON arguments, persists
intent and policy, claims the effect, and supplies a stable idempotency key to
the provider callable. Provider exceptions default to `AMBIGUOUS`; optional
provider lookup reconciles only a single matching committed effect and otherwise
fails closed.

This is a synchronous, framework-neutral primitive. The LangGraph, OpenAI Agents,
and MCP adapters build on this shared boundary rather than duplicating lifecycle
logic. See
[`docs/INTEGRATIONS_V1.md`](docs/INTEGRATIONS_V1.md) for usage, provider contracts,
recovery semantics, and limitations.

## LangGraph integration v1

`plugpull.integrations.langgraph.LangGraphManagedTool` wraps a framework-neutral
`ManagedTool` as a LangChain `StructuredTool` for LangGraph `ToolNode` or agent
tool registration. Install the optional dependency with
`pip install -e ".[langgraph]"`. The adapter uses checkpoint thread identity
and tool-call IDs by default, requires a trusted policy decision, and suppresses
re-dispatch when LangGraph replays the same checkpointed tool call. Applications
can supply business-key resolvers for cross-generation deduplication. See
[`docs/LANGGRAPH_INTEGRATION_V1.md`](docs/LANGGRAPH_INTEGRATION_V1.md) for
installation, graph setup, identity rules, failure behavior, and limitations.


## OpenAI Agents SDK integration v1

`plugpull.integrations.openai_agents.OpenAIAgentsManagedTool` exposes a
framework-neutral `ManagedTool` as an OpenAI Agents SDK `FunctionTool`. Install
with `pip install -e ".[openai-agents]"`. Supply an
`OpenAIAgentsRunContext` to `Runner.run(context=...)` with a stable run ID and a
trusted `PolicyDecision` or policy resolver. The adapter uses the SDK's
`ToolContext.tool_call_id` by default; applications should provide a business
effect-key resolver when regenerated model calls must deduplicate by business
meaning. See [`docs/OPENAI_AGENTS_INTEGRATION_V1.md`](docs/OPENAI_AGENTS_INTEGRATION_V1.md)
for the execution and replay contract.

## MCP integration v1

`plugpull.integrations.mcp.MCPManagedTool` exposes a framework-neutral `ManagedTool`
as a tool on the official MCP Python SDK v2 server (`MCPServer`). Install the
optional dependency with `pip install "plugpull[mcp]"`. The adapter requires
trusted application resolvers for durable `run_id`, business `effect_key`, and
policy. It deliberately does not use an MCP request ID as a durable identity: a
request ID identifies one protocol call, not a workflow across client retries.

Use a Pydantic v2 model for the public input schema, then register the adapter on
an `MCPServer` instance:

```python
from pydantic import BaseModel, Field
from mcp.server import MCPServer

from plugpull.integrations.mcp import MCPManagedTool


class RefundInput(BaseModel):
    order_id: str
    amount: float = Field(gt=0)


managed_refund = MCPManagedTool(
    refund_managed_tool,
    input_model=RefundInput,
    description="Issue a refund for an order.",
    policy=refund_policy_resolver,
    run_id_resolver=trusted_run_id_from_authenticated_context,
    effect_key_resolver=refund_business_key,
)

server = MCPServer("PlugPull Payments", instructions="Use managed payment tools.")
managed_refund.register(server)

if __name__ == "__main__":
    server.run(transport="stdio")
```

The SDK injects its `Context` object into the handler; it is omitted from the
model-facing input schema. The default input model is exposed as a nested
`payload` object. For remote deployments, configure MCP authentication at the
server/transport boundary and derive the durable run ID from the authenticated
application principal or trusted workflow context. Do not treat raw request
headers as identity, and do not use `Context.request_id` as a retry key. The SDK
uses synchronous handlers on a worker thread, which matches PlugPull's current
synchronous provider contract. See `docs/MCP_INTEGRATION_V1.md`.


## Real-agent reliability benchmark v1

Run deterministic tool workflows through the native LangGraph, OpenAI Agents
SDK, and MCP adapters, then crash the process immediately after the provider
Oracle commits and before PlugPull records local completion. The harness waits for
lease expiry, reconciles against independent Oracle truth, restarts the framework
tool workflow, and verifies replay suppression (one provider request and one
effect). Inputs are scripted and no live LLM API calls are made.

Install the optional framework bundle with `pip install -e ".[agent-benchmark]"`.
Start the Effect Oracle separately, then run:

```powershell
python -m plugpull.harness `
    --agent-reliability-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs\real-agent-v1 `
    --agent-frameworks langgraph,openai-agents,mcp `
    --process-timeout 60 `
    --http-timeout 30 `
    --seed 20261228
```

The benchmark requires Oracle admin access to read independent request/effect
counts and temporarily configure deterministic provider behavior. It saves and
restores the prior provider configuration and never resets Oracle history. When
admin authentication is enabled, set `PLUGPULL_ORACLE_ADMIN_TOKEN` in both the
Oracle server and benchmark process environments. See
[`docs/REAL_AGENT_RELIABILITY_V1.md`](docs/REAL_AGENT_RELIABILITY_V1.md) for
workflow details, interpretation, and limitations.


## Real-agent checkpoint/session recovery benchmark v2

V2 extends the v1 provider-commit crash test to persistent framework state. It
crashes a multi-step workflow after the refund commits, reconciles the PlugPull
ledger from independent Oracle truth, then restores LangGraph's SQLite
checkpoint, the OpenAI Agents SDK's `SQLiteSession`, or reconnects to a restarted
MCP stdio server using a trusted application recovery envelope. The resumed
workflow re-enters the refund with a regenerated transient identity, proves the
refund is not dispatched twice, and proceeds to a receipt step. Inputs are
scripted; no live LLM API call is made.

Install the optional bundle and run the benchmark with the Oracle running
separately:

```powershell
python -m pip install -e ".[agent-benchmark]"
python -m plugpull.harness `
    --agent-session-reliability-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs\real-agent-v2 `
    --agent-frameworks langgraph,openai-agents,mcp `
    --process-timeout 60 `
    --http-timeout 30 `
    --seed 20261229
```

MCP stdio sessions are not resumed: the benchmark starts a new server/client
session and reloads trusted identity from the host's recovery envelope. See
[`docs/REAL_AGENT_SESSION_RELIABILITY_V2.md`](docs/REAL_AGENT_SESSION_RELIABILITY_V2.md)
for exact semantics, scoring, and limitations. See [`docs/REAL_AGENT_SESSION_RELIABILITY_V2_RESULTS.md`](docs/REAL_AGENT_SESSION_RELIABILITY_V2_RESULTS.md) for the recorded Windows run and per-framework results.


## Concurrent crash recovery reliability benchmark v1

This extends the concurrent effect-dispatch experiment by terminating the
worker that owns the refund lease after the independent Oracle commits the
refund but before PlugPull records local completion. Other workers remain
active against the same SQLite ledger while the controller expires the lease,
reconciles the effect from strong Oracle truth, and lets a surviving worker
complete the receipt step. Oracle idempotency is disabled during the experiment,
so provider-side deduplication cannot conceal duplicate requests.

```powershell
$RunDir = ".\artifacts\benchmark-runs\concurrent-crash-recovery-v1"
New-Item -ItemType Directory -Force $RunDir | Out-Null

.\.venv\Scripts\python.exe -m plugpull.harness `
    --concurrent-crash-recovery-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir $RunDir `
    --agent-worker-counts 2,4,8 `
    --concurrent-crash-lease-ttl 1.5 `
    --concurrent-crash-provider-start-delay 0.4 `
    --agent-process-timeout 120 `
    --agent-http-timeout 10 `
    --agent-step-timeout 45 `
    --seed 20261231

$ExitCode = $LASTEXITCODE
"BENCHMARK_EXIT_CODE=$ExitCode"
```

See [Concurrent Crash Recovery V1](docs/CONCURRENT_CRASH_RECOVERY_V1.md) for
the fault sequence, acceptance criteria, evidence schema, and limitations.


## Multi-step crash recovery reliability benchmark v2

V2 moves the crash boundary from the first business effect to the second step of
the workflow. A designated worker first commits the refund normally, then
claims the receipt effect and is terminated after the Oracle commits the receipt
but before PlugPull records local completion. Competing workers remain active
against the shared ledger. The controller verifies that the refund was already
committed exactly once, expires and reconciles only the receipt effect, and
allows surviving workers to finish without replaying either provider effect.
Oracle idempotency is disabled throughout the experiment.

```powershell
$RunDir = ".\artifacts\benchmark-runs\multi-step-crash-recovery-v2"
New-Item -ItemType Directory -Force $RunDir | Out-Null

.\.venv\Scripts\python.exe -m plugpull.harness `
    --multi-step-crash-recovery-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir $RunDir `
    --agent-worker-counts 2,4,8 `
    --concurrent-crash-lease-ttl 1.5 `
    --concurrent-crash-provider-start-delay 0.4 `
    --agent-process-timeout 120 `
    --agent-http-timeout 10 `
    --agent-step-timeout 45 `
    --seed 20261232

$ExitCode = $LASTEXITCODE
"BENCHMARK_EXIT_CODE=$ExitCode"
```

See [Multi-step Crash Recovery V2](docs/MULTI_STEP_CRASH_RECOVERY_V2.md) for
the full crash sequence, acceptance criteria, evidence interpretation, and
limitations.

## Unified reliability fault matrix v1

The unified mode composes four existing reliability suites into one run: the
nine-cell crash-point/lookup matrix, concurrent refund/receipt dispatch at the
configured worker levels, concurrent refund crash recovery, and multi-step
receipt crash recovery. With the default worker levels (`2,4,8`) this produces
18 independently scored cells. Each detailed sub-report is retained, and the
aggregate report records suite/case pass counts, deterministic seed offsets,
provider request/effect totals across independent scenarios, and Oracle
configuration restoration.

Pre-register `experiments/unified-reliability-fault-matrix-v1.toml` before the
run. Start the Effect Oracle, then execute:

```powershell
$RunDir = ".\artifacts\benchmark-runs\unified-reliability-matrix-v1"
New-Item -ItemType Directory -Force $RunDir | Out-Null

.\.venv\Scripts\python.exe -m plugpull.harness `
    --unified-reliability-matrix `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir $RunDir `
    --agent-worker-counts 2,4,8 `
    --lease-ttl 0.5 `
    --process-timeout 30 `
    --http-timeout 10 `
    --provider-delay-seconds 0.2 `
    --concurrent-crash-lease-ttl 1.5 `
    --concurrent-crash-provider-start-delay 0.4 `
    --agent-process-timeout 120 `
    --agent-http-timeout 10 `
    --agent-step-timeout 45 `
    --seed 20261233

$ExitCode = $LASTEXITCODE
"UNIFIED_MATRIX_EXIT_CODE=$ExitCode"
```

See [Unified Reliability Fault Matrix v1](docs/UNIFIED_RELIABILITY_FAULT_MATRIX_V1.md)
for the complete case inventory, acceptance criteria, output layout, and
interpretation limits.
## PostgreSQL network-fault experiment V10

The PostgreSQL-backed runtime includes independent-process coordination coverage
(V9) and a TCP-proxy network-fault experiment (V10). V10 injects active
connection resets, bounded connection outages, and added latency, then verifies
explicit fresh-process retry and provider-outcome reconciliation against the
independent Effect Oracle. It is a same-host network-path experiment; it does not
claim multi-host WAN or PostgreSQL server-failure coverage. See
[`docs/POSTGRES_MULTI_INSTANCE_RUNTIME_V9.md`](docs/POSTGRES_MULTI_INSTANCE_RUNTIME_V9.md)
and [`docs/POSTGRES_NETWORK_FAULTS_V10.md`](docs/POSTGRES_NETWORK_FAULTS_V10.md).
