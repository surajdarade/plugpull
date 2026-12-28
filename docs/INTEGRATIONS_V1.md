# Framework-neutral managed tool integration v1

## Purpose

`plugpull.integrations.ManagedTool` is the first integration boundary between an
agent framework's tool function and PlugPull's durable effect runtime. It is
intentionally framework-neutral: OpenAI Agents, LangGraph, MCP and other adapters
should translate their tool-call input into this API rather than reimplementing
effect persistence, execution fencing, or ambiguous-outcome handling.

This release provides the synchronous, framework-neutral callable adapter.
The [LangGraph integration v1](LANGGRAPH_INTEGRATION_V1.md) exposes it as a
`StructuredTool` for LangGraph `ToolNode`; the OpenAI Agents SDK adapter exposes
it as a native `FunctionTool`; and the MCP adapter registers it as a tool on the
official MCP Python SDK v2 `MCPServer`.

## Execution contract

Every invocation requires:

- A stable `run_id` for the agent run.
- A stable caller-supplied `effect_key` for the logical side effect. Reuse the
  same key when the agent retries or resumes the same action; do not generate a
  new random key for a retry of the same logical action.
- JSON-compatible arguments. The argument fingerprint is calculated before the
  provider callable runs.
- An explicit durable `PolicyDecision`.
- A provider callable that accepts the arguments and `ToolExecutionContext`.

PlugPull composes the run, scope, tool name and caller key into a durable effect
key. It derives a stable `pp_...` idempotency key from that identity and passes
it to the provider callable in `ToolExecutionContext`. For an
`IDEMPOTENT_KEYED` provider, the callback must actually forward this key to the
provider. Merely receiving the key does not make a provider idempotent.

The execution sequence is:

1. Validate and fingerprint arguments.
2. Persist run admission, intent and the first policy decision.
3. Claim the effect with a monotonically increasing fence.
4. Invoke the provider callable once.
5. Persist a successful JSON-compatible result as `COMMITTED`.
6. If the provider callable raises, classify the outcome. The default is
   `AMBIGUOUS`, not `FAILED`, because an exception may occur after the provider
   committed the side effect.
7. When a lookup callback is configured, normalize its observation to the
   provider lookup contract and reconcile. Inconclusive observations fail
   closed; this adapter never infers that `NOT_FOUND` authorizes a retry.

## Example

```python
from plugpull.core.types import ContractClass, PolicyDecision, PolicyDecisionKind
from plugpull.integrations import ManagedTool, ToolInvocationError


def issue_refund(arguments, context):
    # The provider must honor this key for IDEMPOTENT_KEYED semantics.
    return payment_client.refund(
        order_id=arguments["order_id"],
        amount=arguments["amount"],
        idempotency_key=context.idempotency_key,
    )


def lookup_refund(context):
    provider_record = payment_client.lookup_by_idempotency_key(context.idempotency_key)
    if provider_record is None:
        return {"status": "NOT_FOUND", "effects": []}
    return {
        "status": "FOUND",
        "effects": [
            {
                "effect_id": provider_record["id"],
                "logical_id": context.logical_id,
                "status": "COMMITTED",
            }
        ],
    }


refund_tool = ManagedTool(
    runtime,
    name="payments.refund",
    version="1",
    scope_path="agent/root/payments",
    contract_class=ContractClass.LOOKUP_RECONCILABLE,
    provider_call=issue_refund,
    provider_lookup=lookup_refund,
    provider_reference=lambda value: value.get("id") if isinstance(value, dict) else None,
)

try:
    outcome = refund_tool.execute(
        run_id="agent-run-2026-001",
        effect_key="refund-order-123",
        arguments={"order_id": "123", "amount": 45.0},
        policy=PolicyDecision(PolicyDecisionKind.ALLOW, "refund-policy-v1"),
    )
except ToolInvocationError as error:
    # Inspect error.effect.state. Do not blindly submit the provider operation again.
    raise

if not outcome.executed:
    # The durable effect was not dispatched by this invocation. Handle the state
    # (for example DENIED, AWAITING_APPROVAL, EXECUTING or already COMMITTED).
    raise RuntimeError(outcome.reason)

agent_tool_result = outcome.value
```

The provider lookup callback must return the normalized shape consumed by
`EffectRuntime.reconcile_lookup`:

```python
{
    "status": "FOUND",
    "effects": [
        {
            "effect_id": "provider-effect-id",
            "logical_id": context.logical_id,
            "status": "COMMITTED",
        }
    ],
}
```

One matching committed record can resolve an ambiguous result to `COMMITTED`.
Missing, malformed, unsupported, partial, or multiple records fail closed to
`NEEDS_HUMAN`. A lookup callback exception is treated as inconclusive.

## Important semantics and limitations

- The adapter does not promise exactly-once delivery. Outcomes depend on the
  provider's idempotency and lookup contract plus the durability of storage.
- The same `run_id` and `effect_key` with changed arguments raises `ArgsConflict`.
- A repeated call for an already-resolved effect is not dispatched again. This
  v1 returns the current effect state but does not replay the previously stored
  provider result to the framework caller.
- A claim denial returns `ToolExecutionResult(executed=False, reason=...)`;
  framework adapters must not turn this into an unguarded provider call.
- `UNKNOWN` and `NEEDS_HUMAN` are not permission to retry. A new effect key must
  not be used to bypass an unresolved prior effect.
- `failure_classifier` may return `FAILED` or `RETRY` only when the callback can
  prove the provider did not execute the effect. Otherwise keep the default
  `AMBIGUOUS` classification. `RETRY` makes the durable effect `INTENDED`, but
  this adapter does not automatically dispatch another attempt.
- `LOOKUP_RECONCILABLE` requires a provider lookup callback. `BLIND` effects are
  never automatically retried after an ambiguous outcome.
- Inputs and successful outputs must be JSON-compatible. Sensitive arguments
  are not stored by default; configure `arguments_redactor` to persist only a
  deliberate redacted representation. Configure `result_redactor` to persist a
  deliberate redacted result while still returning the original value to the
  current caller. Error details persisted in the ledger contain the exception
  class, not the raw exception message.
- Provider calls are synchronous in the framework-neutral v1 primitive. The
  LangGraph adapter provides an async entry point by running that synchronous
  execution on a worker thread; native async provider callbacks and lease renewal
  remain future work. Approval UI and cached result replay are also future work.

## Validation

`tests/unit/test_managed_tool.py` exercises successful execution, duplicate
suppression, argument conflicts, policy denial, ambiguous errors, provider
lookup reconciliation, fail-closed lookup results, explicit definite failures,
and JSON validation.


## OpenAI Agents SDK adapter

The optional OpenAI Agents SDK adapter exposes `ManagedTool` as a native
`FunctionTool`. See [`OPENAI_AGENTS_INTEGRATION_V1.md`](OPENAI_AGENTS_INTEGRATION_V1.md)
for stable run identity, tool-call identity, trusted policy context, and SDK usage.

## MCP server adapter

The optional `MCPManagedTool` exposes a `ManagedTool` as an MCP SDK v2 server
tool with a Pydantic input model. The application must provide trusted run-ID,
business effect-key, and policy resolvers. The adapter does not use the MCP
request ID or unverified request headers as durable identity. See
[`MCP_INTEGRATION_V1.md`](MCP_INTEGRATION_V1.md) for installation, security,
transport, and failure semantics.

