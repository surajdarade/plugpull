# Real-Agent Concurrent Replay and Recovery V8

## Purpose

V8 moves the reliability test from one agent session at a time to independent
agent sessions that execute simultaneously across LangGraph, OpenAI Agents SDK,
and MCP. Every session has its own framework-native state store and transport
call identity, but sessions in the same cohort share one trusted PlugPull
`run_id`, one business `effect_key`, one tool identity, and identical arguments.

The intended invariant is one business effect for one shared business identity,
regardless of which framework session wins the concurrent claim.

## Scenarios

### 1. Concurrent shared-business-identity race

The harness initializes one shared SQLite runtime ledger, starts the configured
number of independent worker processes, waits until every worker reaches a
start barrier, and releases them together. Each worker executes a native
framework workflow:

`refund tool -> session-specific receipt`

The shared durable identity is identical across all sessions. The worker that
wins the execution claim invokes the independent Oracle once. Other workers
that encounter an in-flight claim wait for the durable effect to reach
`COMMITTED`, replay the same identity, and receive PlugPull's duplicate
suppression result. Each session then completes its safe receipt step.

Acceptance requires exactly one worker to report `committed`, all remaining
workers to report `already_committed`, one Oracle provider request/effect, one
runtime attempt, one `EXECUTION_COMMITTED` event, unique framework session IDs,
and clean storage integrity.

### 2. Provider-commit crash, reconciliation, and concurrent cross-framework replay

A designated native framework worker is hard-terminated by the existing V7
provider crash hook after the Oracle commits but before PlugPull records local
completion. The parent verifies the provider truth and `EXECUTING` ledger state,
then performs lease-expiry reconciliation against the independent Oracle. The
original framework checkpoint/session is resumed and completes its receipt.

A fresh, barrier-released cohort spanning all configured frameworks then
replays the same shared business identity concurrently from independent agent
sessions. All concurrent sessions must be suppressed as already committed;
none may dispatch a second provider request. The final journal must terminate
with `RECONCILE_COMMITTED`, not `EXECUTION_COMMITTED`.

## CLI

```powershell
python -m plugpull.harness.agent_concurrent_replay_v8 `
  --oracle-url http://127.0.0.1:8765 `
  --work-dir .\plugpull-runs\agent-concurrent-replay-v8 `
  --agent-frameworks langgraph,openai-agents,mcp `
  --agents-per-framework 2 `
  --seed 20261230
```

The default run launches six concurrent agents per cohort (two per framework).
Each scenario uses a separate runtime database and an execution-unique business
identity. The harness configures the Oracle for deterministic idempotency and
strong lookup, then restores the prior Oracle configuration in a `finally`
block.

## Report and acceptance

The JSON report is written to:

`agent-concurrent-replay-v8-report.json`

It includes per-worker framework/session results, one-winner and replay
suppression counts, crash-owner/reconciliation evidence, final effect snapshots,
Oracle provider request/effect counts, and storage integrity results.

Both scenarios must pass. In particular:

- Every agent process exits successfully and sends its session receipt.
- Every cohort uses distinct session IDs but one shared run/effect identity.
- The race cohort has exactly one provider execution.
- The post-crash cohort performs Oracle reconciliation and suppresses all fresh
  cross-framework replays.
- Both scenarios have exactly one Oracle provider request and one provider
  effect for their unique logical business identity.
- The final ledger is `COMMITTED`, attempt count is one, and integrity is clean.
- Oracle configuration is restored.

## Scope boundaries

V8 uses the deterministic local Effect Oracle and scripted model outputs; it does
not call a live LLM or a real payment provider. The PlugPull runtime ledger is
SQLite for this agent-session experiment. It tests multiple local worker
processes and framework-native sessions on one host; it does not test
multi-machine orchestration or database-server failure. Receipt completion is a
safe simulated follow-up step, not a second external side effect.

## Windows execution procedure

Install the optional integration bundle if it is not already present:

```powershell
.\.venv\Scripts\python.exe -m pip install -e ".[agent-benchmark,dev]"
```

Start the independent Oracle in a separate PowerShell terminal (or reuse the
already-running Oracle on port 8765):

```powershell
$env:PLUGPULL_ORACLE_DB = "$PWD\oracle-ground-truth.sqlite3"
.\.venv\Scripts\python.exe -m plugpull.sim.oracle
```

Run a smaller smoke cohort with one agent per framework:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness.agent_concurrent_replay_v8 `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs\agent-concurrent-replay-v8-smoke `
    --agent-frameworks langgraph,openai-agents,mcp `
    --agents-per-framework 1 `
    --seed 20261230
```

Then run the default six-agent cohorts:

```powershell
.\.venv\Scripts\python.exe -m plugpull.harness.agent_concurrent_replay_v8 `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs\agent-concurrent-replay-v8 `
    --agent-frameworks langgraph,openai-agents,mcp `
    --agents-per-framework 2 `
    --process-timeout 90 `
    --http-timeout 30 `
    --contention-timeout 15 `
    --seed 20261230
```

Run focused tests before the live experiment:

```powershell
.\.venv\Scripts\python.exe -m pytest `
    tests\unit\test_agent_concurrent_replay_v8.py -v

.\.venv\Scripts\python.exe -m pytest `
    tests\integration\test_real_agent_concurrent_replay_v8.py -v
```

The integration test starts its own local Oracle and skips when any optional
framework dependency is missing.
