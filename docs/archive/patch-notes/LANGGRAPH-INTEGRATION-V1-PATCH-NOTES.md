# LangGraph Integration v1 — Patch Notes

## Added

- `src/plugpull/integrations/langgraph.py`
  - `LangGraphManagedTool` wrapper around framework-neutral `ManagedTool`.
  - `StructuredTool` conversion using LangGraph-injected `ToolRuntime`.
  - Stable checkpoint-thread and tool-call identity defaults.
  - Custom run identity and business effect-key resolver hooks.
  - Explicit trusted policy decision or policy resolver.
  - Sync and async invocation paths.
  - Explicit not-executed error for duplicate, denied, or non-ready effects.
- `tests/unit/test_langgraph_integration.py` (14 dependency-isolated unit tests).
- `tests/integration/test_langgraph_tool_node.py` (real optional ToolNode test).
- `docs/LANGGRAPH_INTEGRATION_V1.md`.
- Updated `docs/INTEGRATIONS_V1.md`, README, and changelog.
- Optional `langgraph` dependency extra in `pyproject.toml`.

## Safety semantics

- The core, runtime, and framework-neutral integration layer do not import
  LangGraph or LangChain.
- The model cannot provide PlugPull's run ID, effect key, or policy decision.
- A checkpoint replay with the same thread and tool-call ID maps to the same
  durable PlugPull effect and does not dispatch the provider again.
- Provider exceptions retain `ManagedTool`'s conservative ambiguous-outcome
  handling. No automatic retry is added.
- No universal exactly-once guarantee is claimed; provider idempotency and lookup
  semantics remain authoritative.

## Validation status in the generation environment

- 14 LangGraph adapter unit tests passed without requiring LangGraph installed.
- 236 unit, conformance, and Oracle tests passed.
- The optional real `ToolNode` integration test is included but was skipped here
  because LangGraph is not installed. Package-index network access was unavailable,
  so the extra could not be installed in this environment.
- Python compile validation passed. Ruff and Mypy were not installed in this
  environment; run those quality gates in the project's Windows virtualenv.
