# Framework-neutral Agent Tool Integration v1 — Patch Notes

## New implementation

- `src/plugpull/integrations/tool.py`
  - Adds `ManagedTool`, `ToolExecutionContext`, `ToolExecutionResult`, and
    `ToolInvocationError`.
  - Provides a synchronous, framework-neutral wrapper around `EffectRuntime`.
  - Derives stable run/scope/tool/effect identity and a deterministic provider
    idempotency key.
  - Persists intent and policy before dispatch, claims with a fence, and records
    successful results.
  - Defaults provider exceptions to `AMBIGUOUS`; optional normalized provider
    lookup reconciles a single committed effect and fails closed otherwise.
  - Supports deliberate argument/result redaction for persisted ledger data.
  - Does not retry ambiguous operations or dispatch duplicate effect keys.
- `src/plugpull/integrations/__init__.py`
  - Exports the public integration API.
- `tests/unit/test_managed_tool.py`
  - Covers execution, duplicate suppression, argument conflicts, policy denial,
    ambiguity, provider lookup reconciliation, safe definite-failure
    classification, JSON validation, and redaction.
- `docs/INTEGRATIONS_V1.md`
  - Documents API usage, provider contracts, semantics and limitations.
- `README.md` and `CHANGELOG.md`
  - Record the integration foundation and its scope.

## Deliberate v1 boundaries

- Synchronous callable API only; async and framework-specific wrappers are not
  included in this milestone.
- No OpenAI Agents SDK, LangGraph, or MCP dependency is added. Those should be
  thin adapters over this common API in subsequent milestones.
- Repeated calls for an already-resolved effect are blocked, but v1 does not
  replay the previously stored provider result to the framework caller.
- A provider's idempotency and lookup guarantees must be real provider contracts;
  passing a generated key through context does not enforce provider behavior.
- Ambiguous outcomes never trigger automatic retry. Inconclusive lookup remains
  conservative and does not authorize a retry.

## Validation in the patch-generation environment

- `python -m pytest -q tests/unit/test_managed_tool.py`: 14 passed.
- `python -m pytest -q tests/unit tests/conformance tests/oracle`: 222 passed.
- Python compile/AST validation passed for the new module and tests.
- Full repository test collection could not be completed in this environment
  because the `hypothesis` dependency is unavailable; package installation was
  blocked by network access. Ruff and Mypy were also unavailable here. Run the
  project's full local quality gates after applying the overlay.
