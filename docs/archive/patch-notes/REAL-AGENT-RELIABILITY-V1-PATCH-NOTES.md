# Real-Agent Reliability Benchmark v1 Patch Notes

## Added

- `plugpull.harness.agent_reliability`: orchestrates baseline and crash/replay
  workflows across LangGraph, OpenAI Agents SDK, and MCP.
- `plugpull.harness.agent_worker`: subprocess that exercises the native tool
  execution path with deterministic inputs.
- `plugpull.harness.agent_mcp_server`: MCP SDK v2 stdio server subprocess used
  for a real client/server process boundary.
- `plugpull.harness.agent_provider`: Oracle HTTP provider and strong-lookup
  callbacks, including a hard-exit hook after provider commit.
- `--agent-reliability-benchmark` CLI mode and `--agent-frameworks` selection.
- Unit tests, opt-in end-to-end integration test, and run documentation.
- `agent-benchmark` optional dependency bundle, including local Oracle server
  dependencies required by the end-to-end integration test.

## Correctness contract

Each framework must pass a normal baseline and a process-crash/replay workflow.
The crash hook runs after the Oracle has returned a committed provider result and
before PlugPull completes the local effect. The parent waits for lease expiry,
transitions the execution to `UNKNOWN`, reconciles against Oracle lookup, and
replays the same trusted effect identity through the framework adapter.

The final Oracle truth must contain exactly one provider request and one provider
effect. The replay must be suppressed by PlugPull. Agent final text is not used
as a source of truth. Each run uses a unique identity namespace and isolated
runtime database files so repeated seeds cannot collide. The original Oracle
provider config is restored after the run; Oracle request/effect history is never
reset or deleted.

## Limits

No live LLM API is called. OpenAI Agents uses `ScriptedModel`. v1 replays the same
trusted effect identity after restart; it does not claim full framework checkpoint
or session restoration. MCP uses stdio; LangGraph and OpenAI Agents use their
native tool pipelines within the worker process. The benchmark saves and restores
the Oracle's pre-existing configuration and never resets its ground-truth history.
