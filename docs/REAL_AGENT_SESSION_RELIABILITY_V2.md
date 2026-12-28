# Real-Agent Session Reliability Benchmark v2

## Purpose

V2 extends the v1 provider-commit crash test from tool replay to framework-state
recovery. It tests whether an agent workflow can reopen its durable framework
state, re-enter the interrupted effect step, avoid a second provider dispatch,
and continue to a later workflow step.

The workflow is deterministic and uses the local Effect Oracle. It does not call
a live LLM API and does not measure model quality. The refund is the only
provider-side effect scored by the Oracle; the receipt action is a deterministic
follow-up step used to prove that the workflow continued after recovery.

## Scenario

For each selected framework, the harness:

1. Starts a multi-step workflow and persists its framework state.
2. Commits one refund in the independent Effect Oracle.
3. Terminates execution after the provider commit but before PlugPull persists
   local completion.
4. Waits for the runtime lease to expire, queries the Oracle, and reconciles the
   local effect record to `COMMITTED`.
5. Starts a fresh worker process and restores framework/application state.
6. Re-enters the refund step using a regenerated application tool-call identity
   where the framework exposes one. PlugPull must suppress a second provider
   dispatch because the trusted business effect identity is unchanged.
7. Completes the receipt step and verifies exactly one Oracle request and one
   provider effect.

The stable `run_id` and business `effect_key` are supplied by trusted benchmark
application code. They are not derived from model-generated arguments, graph
checkpoint IDs, Agents SDK tool-call IDs, or MCP request IDs.

## Framework recovery paths

### LangGraph

The benchmark compiles a graph with a file-backed `SqliteSaver` checkpointer.
The graph has `plan -> refund -> receipt` nodes. The process crashes inside the
refund node, leaving the preceding checkpoint with `refund` pending. A new
process opens the same checkpoint database and thread ID, confirms that the
pending node is `refund`, then invokes the graph with a new transient
`transport_call_id` in runtime configuration. The refund node re-executes and
PlugPull reports the already-committed effect; the graph proceeds to `receipt`.

This uses a checkpoint saver for lightweight local benchmarking. It does not
claim that SQLite is the right multi-host production checkpointer. LangGraph's
persistence model distinguishes thread-scoped checkpoints from long-term stores;
see the [LangGraph persistence guide](https://docs.langchain.com/oss/python/langgraph/persistence)
and the [SQLite checkpointer reference](https://reference.langchain.com/python/langgraph.checkpoint.sqlite/SqliteSaver).

### OpenAI Agents SDK

The benchmark uses the SDK's file-backed `SQLiteSession`. The initial process
writes workflow context into the session and is terminated during the refund
function tool. A new process opens the same session ID and SQLite file. Its
scripted model emits a new refund tool-call ID, then a receipt tool call. The
application catches PlugPull's explicit `COMMITTED` replay-suppression outcome
at the tool boundary and returns a structured result to the agent so it can
continue.

The SDK documentation notes that interrupted tool execution can leave a
session without a tool call and its output. The benchmark therefore treats
session history as conversational context, not proof of provider outcome; the
Effect Oracle lookup and PlugPull ledger remain authoritative. See the [Agents
SDK session documentation](https://openai.github.io/openai-agents-python/sessions/).

### MCP

The MCP Python SDK's stdio transport runs the server as a subprocess. A server
process is terminated after the provider commit. The client observes an
interrupted stdio exchange. Recovery starts a **new server process and a new
stdio client session**; it does not attempt to resume the dead MCP protocol
session.

Because stdio session state is process-scoped, the host persists a small
application-owned recovery envelope containing the trusted run ID, business
effect key, session ID, order ID, and amount. The restarted server receives
those same values. The refund call is suppressed by PlugPull, then the client
invokes the safe receipt tool. The report records both server PIDs and requires
them to differ. The benchmark does not claim that an MCP JSON-RPC request ID is
stable or that the MCP protocol session itself is resumable.

## Install and run

Install the framework benchmark dependencies, including the SQLite LangGraph
checkpointer:

```powershell
python -m pip install -e ".[agent-benchmark]"
```

Start the Effect Oracle in a separate terminal, then run:

```powershell
python -m plugpull.harness `
    --agent-session-reliability-benchmark `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs\real-agent-v2 `
    --agent-frameworks langgraph,openai-agents,mcp `
    --process-timeout 60 `
    --http-timeout 30 `
    --seed 20261229
```

A subset can be selected with `--agent-frameworks langgraph` or
`--agent-frameworks openai-agents,mcp`.

The benchmark requires Oracle admin access to read independent request/effect
counts and temporarily configure deterministic provider behavior. It saves and
restores the prior provider configuration and never resets Oracle history. When
admin authentication is enabled, set `PLUGPULL_ORACLE_ADMIN_TOKEN` in both the
Oracle server and benchmark process environments.

The report is written to
`agent-session-reliability-report.json` under the work directory. A passing
framework scenario requires the crash boundary to be observed, one pre-recovery
provider request/effect, successful `FOUND` reconciliation to `COMMITTED`,
restored framework/application state, explicit replay suppression, receipt-step
completion, and exactly one final provider request/effect.

## Interpretation and limits

- The test uses a local deterministic provider simulator and scripted model
  outputs. It does not test live payment vendors, live LLM reasoning, or model
  quality.
- The LangGraph scenario resumes a pending graph node from SQLite checkpoints;
  it does not compare all checkpointer implementations or durability modes.
- The OpenAI Agents scenario restores an SDK SQLite session and starts a new
  scripted run. It is not a general serialization test for every possible
  interrupted `RunState` or approval workflow.
- The MCP scenario reconnects to a restarted stdio server using a durable
  application recovery envelope. It does not restore an MCP protocol session.
- The receipt action is a deterministic workflow continuation marker, not an
  independently simulated external side effect.
- The Oracle verifies one effect under its idempotency and strong-lookup
  contract. This is not a universal exactly-once guarantee.
- A single local machine and SQLite runtime are measured. Cross-host fencing,
  production persistence backends, extended soak testing, and live provider
  fault modes remain separate validation work.
