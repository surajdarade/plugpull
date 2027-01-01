# OpenAI Agents SDK Integration v1 — Patch Notes

## Added

- `src/plugpull/integrations/openai_agents.py`
  - `OpenAIAgentsRunContext` for trusted run identity, policy, application context, and optional input fingerprint.
  - `OpenAIAgentsManagedTool` exposing `ManagedTool` as an Agents SDK `FunctionTool`.
  - SDK `ToolContext.tool_call_id` as the default effect identity.
  - Configurable run-ID and business effect-key resolvers.
  - Async `FunctionTool` execution through `asyncio.to_thread`.
  - Explicit errors when a durable effect is not dispatched.
  - Lazy optional SDK imports.
- `tests/unit/test_openai_agents_integration.py`
- `tests/integration/test_openai_agents_tool.py` using `ScriptedModel`.
- `docs/OPENAI_AGENTS_INTEGRATION_V1.md`

## Modified

- `pyproject.toml`: added the `openai-agents` optional extra (`openai-agents>=0.30.0`).
- `src/plugpull/integrations/__init__.py`: exported the adapter and context/error types.
- `docs/INTEGRATIONS_V1.md`, `README.md`, and `CHANGELOG.md`.

## Important behavior

- PlugPull's durable policy is still mandatory and remains outside model arguments.
- SDK tool-call IDs deduplicate exact tool-call replays; use a business effect-key resolver for regenerated calls representing the same action.
- Provider exceptions remain ambiguous by default; no automatic retry is introduced.
- The adapter runs synchronous `ManagedTool` in a worker thread. Coroutine cancellation does not stop an already-running provider thread.
- OpenAI Agents SDK approval state is not treated as PlugPull's durable approval ledger.

## Validation boundary

The unit suite does not require the optional Agents SDK. The real SDK integration test is skipped when `openai-agents` is not installed and should be run after installing `plugpull[openai-agents]`.
