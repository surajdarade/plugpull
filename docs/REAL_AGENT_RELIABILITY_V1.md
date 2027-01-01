# Real-Agent Reliability Benchmark v1

## Purpose

This benchmark exercises PlugPull through the real tool execution pipelines of
LangGraph, the OpenAI Agents SDK, and MCP. It uses deterministic scripted/model-less
inputs, so it requires no live LLM API key and does not measure model quality or
provider inference latency.

The benchmark's provider is the independent local Effect Oracle. The critical
fault boundary is a hard process termination after the Oracle has committed the
refund but before `ManagedTool` can persist its local `COMMITTED` transition.
Every benchmark invocation uses a fresh execution namespace and runtime database
subdirectory, so re-running the same seed does not collide with previous effects.
The Oracle's pre-existing provider configuration is saved and restored, and its
ground-truth history is never reset or deleted.

## Workflows

For each selected framework, v1 runs two independent workflows:

1. **Baseline:** invoke the managed refund tool through the framework's native
   tool pipeline. Verify exactly one Oracle request and one provider effect.
2. **Crash and replay:** invoke the same workflow in a child process. After the
   Oracle returns a successful committed result, terminate the worker (or, for
   MCP, terminate the stdio server subprocess). Let the PlugPull execution lease
   expire, move the durable effect to `UNKNOWN`, query the Oracle by the durable
   logical ID, and reconcile the single committed provider record. Restart the
   framework workflow with the same trusted run/effect identity. The adapter
   must suppress the replay; the Oracle must still report exactly one request
   and one effect.

The MCP case uses the official SDK's stdio client/server transport. The LangGraph
and OpenAI Agents cases use their native `ToolNode` and `Runner` / `FunctionTool`
execution pipelines. OpenAI Agents uses `ScriptedModel`; no model API call is made.

## Safety and identity

The harness creates a trusted run ID and business effect key outside the model
arguments. Each framework adapter resolves to those stable values. It never uses
new model-generated tool arguments or transport request IDs to create a fresh
identity after an ambiguous result.

The provider callback sends the PlugPull-generated idempotency key to the Oracle.
The parent benchmark scores outcomes from `/admin/truth` and `/lookup`, not from
agent final text or tool messages. A successful benchmark requires exactly one
provider request and one effect for each baseline and crash/replay workflow.

## Run

Install the optional framework bundle:

```powershell
python -m pip install -e ".[agent-benchmark]"
```

Start the Effect Oracle in a separate terminal. Keep its database separate from
the PlugPull runtime database. The benchmark reads and saves the current Oracle
provider configuration, applies deterministic idempotency/lookup/fault settings,
and restores the saved configuration afterward. It never resets Oracle request or
effect history. If Oracle admin authentication is enabled, set
`PLUGPULL_ORACLE_ADMIN_TOKEN` in both the Oracle and benchmark process environments.

Run all three frameworks:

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

Run one framework when isolating an adapter:

```powershell
python -m plugpull.harness --agent-reliability-benchmark `
    --agent-frameworks langgraph
```

The report is written to `agent-reliability-report.json` under the selected work
directory. The process exits non-zero if any crash, reconciliation, replay
suppression, provider-request count, or effect count check fails.

## v1 limits

- The model/agent decision is deterministic and scripted. This isolates the
  tool-execution and crash-recovery boundary from model nondeterminism.
- v1 replays the same trusted business effect identity after process restart. It
  does not claim to restore arbitrary framework conversation state or validate
  model reasoning after a checkpoint/session restore.
- The MCP boundary is exercised over stdio. LangGraph and OpenAI Agents execute
  their native framework tool paths inside the worker process.
- The provider is the local Effect Oracle, not a live payment or external vendor.
- A single local machine and SQLite runtime are measured; cross-host fencing,
  distributed coordination, live model APIs, and throughput sweeps are future work.
- This is not an exactly-once guarantee. The report demonstrates one committed
  effect under this provider idempotency/lookup contract and these tested failure
  boundaries.
