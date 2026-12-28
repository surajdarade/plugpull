# MCP Integration v1

## Scope

MCP Integration v1 exports PlugPull-managed side-effecting callables as tools on
the official Model Context Protocol Python SDK v2 server. It does not implement
an independent client, MCP resources/prompts, OAuth provider, or a second effect
runtime. Provider execution, durable intent, policy persistence, fencing,
completion, and reconciliation remain owned by `ManagedTool` and `EffectRuntime`.

The adapter intentionally targets the official `mcp` SDK v2 line (`mcp>=2.4.1,<3`)
and its `MCPServer` API. It does not target the SDK v1 `FastMCP` import path or
the separate third-party `fastmcp` package.

## Architecture

```text
MCP host / agent
      |
      | tools/list, tools/call (MCP JSON-RPC)
      v
MCP Python SDK v2 (MCPServer + injected Context)
      |
      v
MCPManagedTool
      |-- parse and validate Pydantic input model
      |-- trusted run_id resolver
      |-- business effect_key resolver
      |-- trusted PolicyDecision / resolver
      |
      v
ManagedTool.execute(...)
      |-- durable intent + first-wins policy
      |-- fenced execution claim
      |-- provider callback with idempotency key
      |-- durable completion / ambiguous failure / reconciliation
      v
Provider system
```

The MCP adapter is a transport/framework boundary. It does not make the provider
side effect atomic with the MCP response. A client disconnect or cancellation
can occur after the provider commits; the PlugPull ledger remains authoritative.

## Installation

```powershell
python -m pip install -e ".[mcp]"
```

The `mcp` dependency is optional and imported lazily. Importing
`plugpull.integrations` or `plugpull.integrations.mcp` does not require the MCP
SDK to be installed. Registering a tool or creating an MCP server requires the
optional extra.

## Register a managed tool

```python
from pydantic import BaseModel, Field
from mcp.server import MCPServer

from plugpull.integrations.mcp import MCPManagedTool


class RefundInput(BaseModel):
    order_id: str
    amount: float = Field(gt=0)


refund = MCPManagedTool(
    managed_refund_tool,  # existing framework-neutral ManagedTool
    input_model=RefundInput,
    description="Issue a refund for an order.",
    policy=refund_policy_resolver,
    run_id_resolver=trusted_run_id_from_context,
    effect_key_resolver=refund_business_effect_key,
)

server = MCPServer(
    "PlugPull Payments",
    instructions="Payment side effects are executed through PlugPull-managed tools.",
    version="0.1.0",
)
refund.register(server)

if __name__ == "__main__":
    server.run(transport="stdio")
```

The SDK publishes a nested `payload` object for the configured Pydantic model.
The injected `ctx` parameter is not present in the model-facing schema. The
returned structured result contains `effect_id`, `effect_state`, and the
provider `result`. Execution failures are raised as the SDK's `ToolError`, which
produces `isError=true`; an error is never returned as a normal success string.

`create_mcp_server(name=..., tools=[...])` is available for the common case where
an application wants PlugPull to create the server. Use `MCPManagedTool.register`
on an application-owned `MCPServer` when you need to configure authentication,
custom dependencies, lifespan state, resources, prompts, or other MCP features.

## Durable identity requirements

Both `run_id_resolver` and `effect_key_resolver` are required. There is
intentionally no default based on `Context.request_id`:

- `Context.request_id` identifies one MCP protocol request. Retries and
  reconnects can generate a different request ID for the same business action.
- A business effect key must identify the intended action, not the protocol
  attempt. For example, `refund:<order_id>` may be appropriate when the
  application has verified that the caller is allowed to refund that order.
- The run ID must be stable for the workflow or execution scope across retries.
  Resolve it from authenticated application state or a trusted workflow context.
- The `PolicyDecision` must come from trusted application code. Never accept a
  model-supplied `ALLOW`, policy version, tenant identifier, or run ID.

The MCP SDK's `Context` exposes request metadata, headers, and lifespan state.
Raw headers are client-supplied and must not be treated as identity unless an
upstream authentication layer has validated them and attached a trusted
principal. For multi-tenant remote deployments, authenticate callers at the
MCP transport/server boundary and derive run/effect identity and authorization
from the authenticated principal plus server-validated business data.

If a model regenerates a tool call with different arguments or a different MCP
request ID, the resolver must still return the same effect key for the same
business side effect. If the business identity cannot be established safely,
reject the request rather than inventing a new key.

## Failure and replay semantics

- PlugPull policy denial/approval requirements prevent provider dispatch.
- A completed or otherwise non-`INTENDED` effect is not dispatched again. The
  adapter reports a tool error and tells the caller not to bypass it with a new
  identity.
- Provider exceptions are ambiguous by default. `ManagedTool` persists the
  ambiguous state and never blindly retries. A configured provider lookup can
  reconcile the outcome.
- A client disconnect, timeout, cancellation, or lost MCP response does not
  prove that the provider did not execute. Re-submit only through the same
  business effect key and let PlugPull inspect durable state.
- The synchronous MCP tool handler is executed by the SDK on a worker thread,
  matching the current synchronous `ManagedTool`/provider callback contract.

## Tool annotations

The adapter marks managed tools as side-effecting (`read_only_hint=False`) and
uses `destructive_hint=True` by default. Set it to `False` only for operations
that are genuinely additive and non-destructive. The default idempotency hint is
derived from the PlugPull contract class. MCP annotations are host-facing hints,
not authorization or execution controls; PlugPull policy and the provider
idempotency contract remain authoritative.

## MCP transports

Use stdio for local subprocess-hosted integrations. Use Streamable HTTP for
remote deployments; configure the SDK's authentication/token verification and
network controls in the application. The older SSE transport is retained by the
SDK for compatibility but is not the recommended transport for new deployments.

The adapter does not configure OAuth, TLS termination, tenancy, or authorization
policy. Those remain deployment/application responsibilities.

## Tests

The unit tests exercise identity requirements, deterministic business keys,
policy denial, argument conflict detection, fail-closed ambiguous outcomes, and
replay suppression without importing the optional MCP SDK.

The integration tests use the SDK's in-memory `Client(MCPServer)` pair. They
verify tool discovery/schema visibility, structured results, policy-denial
`isError` behavior, and that ambiguous provider failures are not retried. No
network port or API key is required.
