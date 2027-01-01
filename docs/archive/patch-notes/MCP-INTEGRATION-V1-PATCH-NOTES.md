# MCP Integration v1 — Patch Notes

## Scope

This overlay adds an MCP server adapter for the framework-neutral
`plugpull.integrations.ManagedTool`. It targets the official MCP Python SDK v2
line and does not add a second effect runtime or an MCP client implementation.

## Implementation

- Added `MCPManagedTool`, which wraps a `ManagedTool` and registers it as an MCP
  `MCPServer` tool with a Pydantic v2 input model and injected `Context`.
- Added `create_mcp_server(...)` for applications that want PlugPull to create
  the server and register a collection of managed tools.
- Required application-supplied trusted resolvers for `run_id` and business
  `effect_key`, plus a trusted `PolicyDecision` or policy resolver.
- Deliberately excluded MCP `Context.request_id` and unverified request headers
  from durable identity decisions.
- Added explicit structured output with an `effect_id`, `effect_state`, and
  provider `result` envelope.
- Added conservative MCP side-effect annotations (`read_only_hint=False`,
  `destructive_hint=True` by default) and model-visible `ToolError` handling for
  policy/replay refusal, argument conflicts, and managed provider failures.
- Kept MCP SDK imports lazy; core and runtime do not import MCP.
- Added optional dependency extra: `mcp>=2.4.1,<3`.

## Files

- `src/plugpull/integrations/mcp.py`
- `src/plugpull/integrations/__init__.py`
- `tests/unit/test_mcp_integration.py`
- `tests/integration/test_mcp_server.py`
- `docs/MCP_INTEGRATION_V1.md`
- `docs/INTEGRATIONS_V1.md`
- `pyproject.toml`
- `README.md`
- `CHANGELOG.md`

## Validation in the build environment

- MCP adapter unit tests: 10 passed.
- MCP in-memory server/client integration module: skipped because the optional
  MCP SDK could not be installed in this environment (package-index access was
  unavailable). The real `Client(MCPServer)` tests are included and must run
  locally without skipping.
- Unit, conformance, and Oracle suites: 260 passed.
- `compileall` and lazy-import smoke checks: passed.
- Ruff, Mypy, and import-linter executables were not available in this build
  environment; run the repository quality gates in the local development venv.

## Local validation

Install the optional dependency with:

```powershell
.\.venv\Scripts\python.exe -m pip install -e ".[mcp]"
```

Run the focused tests and ensure the integration module executes rather than
skips:

```powershell
.\.venv\Scripts\python.exe -m pytest -v `
    tests\unit\test_mcp_integration.py `
    tests\integration\test_mcp_server.py
```

Then run the full test suite, Ruff, Mypy, and import-linter before committing.

## Safety and semantics

MCP tool annotations are hints, not authorization controls. Durable policy,
execution claims, provider idempotency, and reconciliation remain owned by
PlugPull and the provider contract. A repeated protocol request must reuse the
same business effect key; a new MCP request ID is not permission to create a new
logical side effect. Ambiguous provider outcomes remain fail-closed and are not
blindly retried.
