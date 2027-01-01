# OpenAI Agents SDK integration v1

## Purpose

`OpenAIAgentsManagedTool` exposes PlugPull's framework-neutral `ManagedTool` as
an OpenAI Agents SDK `FunctionTool`. The adapter is deliberately thin: the
Agents SDK owns agent orchestration, model-facing schemas, and tool-call
metadata; `ManagedTool` continues to own durable intent, policy persistence,
fenced claims, provider idempotency, completion, and conservative ambiguity
handling.

The adapter uses the SDK's custom `FunctionTool` interface. Its asynchronous
`on_invoke_tool` callback receives a `ToolContext` and JSON argument string.
`ToolContext` contains the tool name, unique tool-call ID, and raw argument
string. This is an appropriate default invocation identifier, but it is not a
business-level idempotency guarantee across independently regenerated model
calls.

## Installation

```powershell
.\.venv\Scripts\python.exe -m pip install -e ".[openai-agents]"
```

The optional extra currently requires `openai-agents>=0.30.0`. The framework
adapter imports `agents` lazily, so importing `plugpull`, `plugpull.runtime`, or
`plugpull.integrations` does not require the optional SDK to be installed.

## Basic usage

```python
from agents import Agent, Runner
from pydantic import BaseModel, Field

from plugpull.core.types import ContractClass, PolicyDecision, PolicyDecisionKind
from plugpull.integrations import ManagedTool
from plugpull.integrations.openai_agents import (
    OpenAIAgentsManagedTool,
    OpenAIAgentsRunContext,
)


class RefundArguments(BaseModel):
    order_id: str = Field(description="Order to refund")
    amount: float = Field(gt=0, description="Amount to refund")


def provider_refund(arguments, execution_context):
    # Send execution_context.idempotency_key to the provider's idempotency API.
    return provider_client.refund(
        order_id=arguments["order_id"],
        amount=arguments["amount"],
        idempotency_key=execution_context.idempotency_key,
    )


managed_refund = ManagedTool(
    runtime,
    name="payments.refund",
    version="1",
    scope_path="agent/support/payments",
    contract_class=ContractClass.IDEMPOTENT_KEYED,
    provider_call=provider_refund,
)

refund_tool = OpenAIAgentsManagedTool(
    managed_refund,
    description="Issue a refund for an order.",
    params_json_schema=RefundArguments.model_json_schema(),
)

agent = Agent(
    name="Support agent",
    instructions="Help with customer support requests. Use the refund tool when authorized.",
    tools=[refund_tool.as_tool()],
)

run_context = OpenAIAgentsRunContext(
    run_id="support-case-2026-00042",
    policy=PolicyDecision(PolicyDecisionKind.ALLOW, "refund-policy-v1"),
    application_context={"tenant_id": "tenant-a"},
)

result = await Runner.run(
    agent,
    "Refund order A-42 for 25 dollars.",
    context=run_context,
)
```

`OpenAIAgentsRunContext` is an application-supplied context object, not a
model-facing parameter. The Agents SDK passes it to the function tool through
`ToolContext.context`. Keep `run_id` stable when restoring/resuming the same
logical agent workflow. Do not generate a new UUID for each `Runner.run` resume
of the same logical run.

## Identity and replay behavior

By default:

- PlugPull `run_id` comes from `OpenAIAgentsRunContext.run_id`.
- The effect key is `openai-agents-tool-call:<tool_call_id>`.
- The SDK tool-call ID is sourced from `ToolContext.tool_call_id`, never from
  model-controlled function arguments.

This suppresses redispatch when the same SDK tool-call identity is replayed.
For workflows where a model may regenerate a new tool call ID for the same
business action, supply `effect_key_resolver`. For example, a refund should
usually use a stable business key based on the order/refund request ID, not a
new model-generated call ID.

```python
refund_tool = OpenAIAgentsManagedTool(
    managed_refund,
    description="Issue a refund for an order.",
    params_json_schema=RefundArguments.model_json_schema(),
    effect_key_resolver=lambda args, _run, _tool: f"refund-request:{args['order_id']}",
)
```

Use a business key only when its uniqueness scope and reuse semantics are
well-defined. If two legitimate refunds may exist for one order, include the
refund request/version identifier rather than only the order ID.

## Trusted policy and application context

The policy is deliberately not part of `params_json_schema`. The model cannot
choose `ALLOW`, policy version, tenant, or durable run identity. A constant
`PolicyDecision` is suitable for a fixed test/policy. A resolver can inspect the
validated tool arguments and trusted application context:

```python
def refund_policy(arguments, run_context):
    customer = run_context.application_context.customer
    if customer.can_refund(arguments["order_id"]):
        return PolicyDecision(PolicyDecisionKind.ALLOW, "refund-policy-v2")
    return PolicyDecision(
        PolicyDecisionKind.DENY,
        "refund-policy-v2",
        "customer is not authorized to refund this order",
    )


run_context = OpenAIAgentsRunContext(
    run_id="support-case-2026-00042",
    policy=refund_policy,
    application_context=trusted_dependencies,
)
```

A `DENY` or `REQUIRE_APPROVAL` decision is persisted by PlugPull's runtime and
prevents provider dispatch. OpenAI Agents SDK's own `needs_approval` workflow
is separate orchestration state; it is not a substitute for PlugPull's durable
policy/approval records. Applications may layer SDK approval on top, but must
still supply a PlugPull policy that permits execution after approval.

## Asynchronous execution and errors

The Agents SDK invokes function tools asynchronously. PlugPull v1's
`ManagedTool` and provider callback are synchronous, so the adapter delegates
the durable execution to `asyncio.to_thread` and returns the provider result as
text (strings remain plain text; other JSON values are serialized as compact
JSON).

Provider exceptions retain `ManagedTool` semantics. By default, an exception
is classified as `AMBIGUOUS`, and the durable effect becomes `UNKNOWN`; the
adapter does not retry it. Provider lookup reconciliation, where configured,
remains owned by `ManagedTool`.

If PlugPull refuses dispatch because the effect is already committed, denied,
unknown, awaiting approval, or otherwise non-ready, the adapter raises
`OpenAIAgentsManagedToolNotExecuted` with the effect ID/state and tool-call ID.
It does not return a success-shaped empty result. Application error handlers
must preserve this signal and must not create a new effect identity to get
around an unresolved effect.

Avoid adding a short SDK timeout around this synchronous provider callback in
v1. Cancelling the awaiting coroutine does not terminate a Python worker thread
that is already executing the provider call. A timeout therefore cannot be
interpreted as proof that the provider did not execute; reconcile the durable
effect instead.

## Validation

- Unit tests: `tests/unit/test_openai_agents_integration.py`
- Real SDK pipeline test: `tests/integration/test_openai_agents_tool.py`

The integration test uses `agents.testing.ScriptedModel`, which runs the real
Agents SDK tool pipeline without making a model API request. It checks that the
SDK tool-call ID and trusted run context reach PlugPull and that the provider
callback is invoked once.
