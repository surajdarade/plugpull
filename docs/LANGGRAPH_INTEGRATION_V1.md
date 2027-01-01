# LangGraph integration v1

## Purpose

`plugpull.integrations.langgraph.LangGraphManagedTool` exposes an existing
framework-neutral `ManagedTool` as a LangChain `StructuredTool` that can be
registered with LangGraph's `ToolNode` or an agent tool list. It does not move
persistence, idempotency, fencing, policy decisions, or reconciliation into
LangGraph.

The adapter is optional. Install it with:

```bash
pip install -e ".[langgraph]"
```

The extra requires `langgraph>=1.1.5`, because the adapter uses the current
`ToolRuntime` injection contract and `execution_info` metadata. Core, runtime,
and the framework-neutral `ManagedTool` remain importable without LangGraph.

## Quick start

```python
from pydantic import BaseModel
from langchain_core.messages import AIMessage
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, MessagesState, StateGraph
from langgraph.prebuilt import ToolNode

from plugpull.core.types import (
    ContractClass,
    PolicyDecision,
    PolicyDecisionKind,
)
from plugpull.integrations import ManagedTool
from plugpull.integrations.langgraph import LangGraphManagedTool
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage


class RefundArguments(BaseModel):
    order_id: str
    amount: float


def issue_refund(arguments, context):
    # The provider must actually honor this idempotency key.
    return payment_client.refund(
        order_id=arguments["order_id"],
        amount=arguments["amount"],
        idempotency_key=context.idempotency_key,
    )


storage = SQLiteStorage("plugpull.sqlite3")
storage.initialize()
runtime = EffectRuntime(storage, worker_id="payments-agent", lease_ttl=60)
managed_refund = ManagedTool(
    runtime,
    name="payments.refund",
    version="1",
    scope_path="agent/payments",
    contract_class=ContractClass.IDEMPOTENT_KEYED,
    provider_call=issue_refund,
)

refund_tool = LangGraphManagedTool(
    managed_refund,
    policy=PolicyDecision(PolicyDecisionKind.ALLOW, "payments-policy-v1"),
    description="Issue a refund for an order.",
    args_schema=RefundArguments,
).as_tool()

builder = StateGraph(MessagesState)
builder.add_node("tools", ToolNode([refund_tool], handle_tool_errors=False))
builder.add_edge(START, "tools")
builder.add_edge("tools", END)
graph = builder.compile(checkpointer=InMemorySaver())

result = graph.invoke(
    {
        "messages": [
            AIMessage(
                content="",
                tool_calls=[
                    {
                        "name": "payments_refund",
                        "args": {"order_id": "order-42", "amount": 42.0},
                        "id": "refund-call-42",
                        "type": "tool_call",
                    }
                ],
            )
        ]
    },
    config={"configurable": {"thread_id": "customer-thread-42"}},
)
```

In a normal tool-calling agent, register `refund_tool` in the agent's tool list
or in a `ToolNode` reached by the graph's tool-call routing. The direct `AIMessage`
above keeps the example runnable without requiring a model provider.

## Identity and replay semantics

The adapter must construct durable identities independently of model arguments:

- By default, PlugPull `run_id` is LangGraph's stable `thread_id` from
  `ToolRuntime.execution_info.thread_id`, falling back to
  `runtime.config["configurable"]["thread_id"]`.
- By default, the effect key is `langgraph-tool-call:<tool_call_id>`. A replay of
  the same checkpointed AI tool call therefore resolves to the same PlugPull
  effect rather than dispatching the provider again.
- LangGraph's per-invocation `execution_info.run_id` is deliberately not used as
  the default durable run identity; it identifies a graph invocation, not the
  long-lived checkpoint thread.
- If the graph does not supply a stable thread ID, the adapter fails before
  creating a durable effect. Provide `run_id_resolver` only when the application
  has another durable workflow identity.
- A newly generated model tool call normally has a new `tool_call_id`. If
  semantically identical actions must deduplicate across regenerated tool calls,
  supply an `effect_key_resolver` based on a trusted business key (for example,
  the order/refund identity). That key must distinguish genuinely separate
  actions.

The `thread_id` is a conversation/workflow scope, not a substitute for an
application tenant or authorization boundary. Include tenant or principal scope
in the `ManagedTool.scope_path`, run-ID resolver, or effect-key resolver as
appropriate for the application's data isolation model. Never use a model-
supplied argument as the sole authorization identity.

## Policy is explicit and trusted

The adapter requires either:

- a precomputed `PolicyDecision`, or
- a `policy_resolver(arguments, runtime)` that returns a `PolicyDecision`.

This prevents the model from choosing `ALLOW`, `DENY`, or approval state. The
resolver may inspect trusted `ToolRuntime.context`, state, or application
services, but it must not trust authorization claims supplied in tool arguments.

## Execution and error semantics

1. LangGraph injects `ToolRuntime`; runtime metadata is not exposed in the model's
   argument schema.
2. The adapter resolves a stable thread/run identity, tool-call/effect identity,
   and trusted policy decision.
3. `ManagedTool.execute` persists intent, checks the policy, claims the effect,
   invokes the provider, and persists the provider outcome.
4. A successful JSON-compatible provider result is returned to LangGraph.
5. An ambiguous provider exception propagates as `ToolInvocationError`; the
   underlying managed effect remains `UNKNOWN` unless an explicitly configured
   provider lookup reconciles it.
6. If PlugPull refuses to execute an effect that is already resolved, currently
   executing, denied, or otherwise not `INTENDED`, the adapter raises
   `LangGraphManagedToolNotExecuted`. It does not return a success-shaped empty
   result and does not call the provider again.

Use `ToolNode(..., handle_tool_errors=False)` when the graph should propagate
PlugPull execution exceptions to the application boundary. Do not configure
middleware to silently retry `ToolInvocationError` or
`LangGraphManagedToolNotExecuted` with a new effect identity. Recovery must
inspect the durable effect and use the provider reconciliation contract.

## Sync and async graph execution

`LangGraphManagedTool.invoke()` is the synchronous adapter entry point.
`ainvoke()` executes the framework-neutral synchronous `ManagedTool` in a worker
thread so the LangGraph event loop is not blocked. The returned
`StructuredTool` exposes both sync and async call paths.

The provider callback itself remains synchronous in this release. Long-running
provider callbacks must be bounded by provider/client timeouts and an appropriate
PlugPull lease TTL. Lease renewal and true async provider execution are not part
of this adapter version.

## Tool schema and naming

The caller must provide `args_schema` (a Pydantic model or JSON Schema accepted
by `StructuredTool`) so only application-approved business arguments are visible
to the model. LangGraph's injected `ToolRuntime` is not part of that schema.

Tool names are normalized to provider-friendly alphanumeric/underscore/hyphen
names by default (`payments.refund` becomes `payments_refund`). Pass `name=` to
choose an explicit public tool name. Avoid registering colliding normalized
names in the same graph.

## Limitations

- This adapter wraps side-effecting `ManagedTool` instances; it is not a general
  adapter for read-only tools or arbitrary LangGraph nodes.
- The provider contract still determines whether an idempotency key is honored.
  PlugPull does not promise universal exactly-once delivery.
- Repeated effects are suppressed, but v1 does not replay the previously stored
  provider result into a subsequent ToolMessage. It raises an explicit
  not-executed error instead.
- The default tool-call identity deduplicates checkpoint replays of the same
  tool-call ID. Cross-generation semantic deduplication requires an explicit,
  trusted `effect_key_resolver`.
- Approval UI, lease renewal, cached result replay, streaming provider results,
  and native asynchronous provider callbacks are future work.

## Validation

- `tests/unit/test_langgraph_integration.py` tests identity derivation, policy
  enforcement, duplicate suppression, custom business keys, asynchronous entry,
  and conservative provider-failure handling without importing LangGraph.
- `tests/integration/test_langgraph_tool_node.py` exercises a real `ToolNode`
  with a checkpointed graph when the `langgraph` optional extra is installed.
