# Real-Agent Cross-Framework Crash Recovery V7

## Purpose

V7 extends the existing real-agent session-recovery benchmark from one crash
boundary to two distinct points in the durable tool lifecycle. It executes the
same trusted multi-step workflow through LangGraph, the OpenAI Agents SDK, and
MCP, then verifies that a fresh framework process restores or reconstructs the
workflow, suppresses a duplicate business effect, and completes the receipt step.

The benchmark runs six scenarios:

- Three framework paths: `langgraph`, `openai-agents`, and `mcp`.
- Two crash phases for each framework.

## Crash phases

### 1. Provider commit before PlugPull local completion

The independent Effect Oracle commits the provider effect. The benchmark worker
is terminated from the provider callback before `ManagedTool` can persist the
local `COMMITTED` transition. The local runtime record must remain
`EXECUTING` until its lease expires. The controller then queries independent
Oracle truth, reconciles the `UNKNOWN` effect to `COMMITTED`, and starts a fresh
framework worker. The final local journal must contain `RECONCILE_COMMITTED`;
it must not be scored as a normal `EXECUTION_COMMITTED` transition because
the original worker died before that transition could occur.

### 2. PlugPull commit before framework acknowledgement

`ManagedTool.execute` returns only after the durable effect transition and its
journal/budget work have committed. A benchmark-only `ManagedTool` subclass
immediately terminates the process with exit code 86 before the framework
adapter can return the tool result to LangGraph, the Agents SDK, or the MCP
server transport. The local ledger must already show `COMMITTED`; the
controller does not run reconciliation. A fresh framework worker resumes the
workflow and PlugPull suppresses the replay from the local committed record.
The final journal must retain `EXECUTION_COMMITTED` and must not contain
`RECONCILE_COMMITTED`, because reconciliation is unnecessary after the local
durable commit.

The crash hook exists only in the benchmark worker. No production integration
adapter or runtime crash hook is added.

## Framework paths

- **LangGraph:** a file-backed SQLite checkpointer persists the
  `plan -> refund -> receipt` graph. Recovery reopens the same thread and
  re-enters the pending refund node.
- **OpenAI Agents SDK:** a file-backed `SQLiteSession` preserves session history.
  The recovery worker starts a new scripted run with a new transient tool-call
  ID, then completes the receipt step.
- **MCP:** a new stdio server process and client session are created for recovery.
  A trusted application-owned recovery envelope carries the durable business
  identity; MCP request IDs are not used as business identity and the old
  protocol session is not resumed.

The framework worker and PlugPull runtime database remain separate from the
independent Effect Oracle database.

## Install and run

Install the optional framework bundle:

```powershell
.\.venv\Scripts\python.exe -m pip install -e ".[agent-benchmark]"
```

Start the Effect Oracle in a separate terminal:

```powershell
$env:PLUGPULL_ORACLE_DB = "$PWD\oracle-ground-truth.sqlite3"
.\.venv\Scripts\python.exe -m plugpull.sim.oracle
```

Run one framework first as a smoke check:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness.agent_framework_recovery_v7 `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs\agent-framework-recovery-v7-smoke `
    --agent-frameworks langgraph `
    --seed 20261230
```

Run all supported frameworks:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness.agent_framework_recovery_v7 `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs\agent-framework-recovery-v7 `
    --agent-frameworks langgraph,openai-agents,mcp `
    --process-timeout 60 `
    --http-timeout 30 `
    --lease-ttl 0.35 `
    --seed 20261230
```

The runner writes `agent-framework-recovery-v7-report.json` into the selected
work directory and exits non-zero if any matrix cell fails.

## Acceptance criteria

A full run must report all six scenarios as passed. Each scenario requires:

- The expected process or MCP transport interruption at the configured boundary.
- Exactly one Oracle provider request and one provider effect before recovery.
- The expected pre-recovery PlugPull state: `EXECUTING` for provider-commit
  crashes, `COMMITTED` for framework-acknowledgement crashes.
- Successful Oracle reconciliation for provider-commit crashes, and no
  unnecessary reconciliation for already-committed effects.
- A fresh framework worker/session that restores the existing checkpoint,
  session, or trusted MCP recovery envelope.
- Replay suppression for the refund and successful receipt-step completion.
- Exactly one Oracle request and provider effect after recovery.
- For MCP, proof that the server process PID changed between the crash and
  recovery sessions.

## Interpretation limits

- Inputs and model outputs are deterministic and scripted. The benchmark does
  not call a live LLM API or assess model quality.
- The provider is the local Effect Oracle simulator, not a live payment vendor.
- Each framework's PlugPull runtime ledger uses SQLite in this benchmark. V7 is
  cross-framework, not a cross-storage test; SQLite/PostgreSQL behavior is
  separately covered by Storage Differential V1–V6.
- LangGraph recovery uses SQLite checkpoints; OpenAI Agents uses `SQLiteSession`;
  MCP creates a new stdio server/client session backed by the host recovery
  envelope. It does not restore the old MCP protocol session.
- The benchmark proves one provider effect under the Oracle's configured
  idempotency/lookup contract and tested crash boundaries. It is not a universal
  exactly-once guarantee or a production payment-provider certification.
- It tests application worker/server process termination on one host. It does
  not simulate database-server crashes, host power loss, multi-host network
  partitions, or every framework persistence backend.
