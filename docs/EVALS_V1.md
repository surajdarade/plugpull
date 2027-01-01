# PlugPull Evals V1

## Purpose

Evals V1 is a provider-neutral evaluation framework for running a reproducible
set of agent tasks, normalizing observations, applying deterministic scorers,
and persisting machine-readable reports. It is separate from the fault-injection
harness in `plugpull.harness`: the existing harness remains responsible for
runtime/storage reliability experiments, while Evals provides a reusable API for
measuring agent behavior and task outcomes.

V1 does **not** call an LLM provider, implement a model judge, or claim that the
bundled cases have been solved by a real model. The JSONL files are benchmark
specifications. A caller supplies an adapter that executes each case and returns
an `AgentTrace`. Real model/provider adapters and controlled live-agent
experiments belong to Evals V2.

## Architecture

- `models.py`: validated `EvalCase`, `EvalDataset`, `EvalContext`, `AgentTrace`,
  `Score`, and run/result models.
- `registry.py`: built-in JSONL datasets and custom JSONL loading.
- `adapters/`: async `AgentAdapter` protocol, a sync/async callable wrapper, and
  a deterministic scripted adapter for tests and contract checks.
- `oracle.py`: standard-library client for collecting and cross-checking
  per-logical-ID request/effect truth from the independent Effect Oracle.
- `runner.py`: bounded-concurrency execution, adapter-error capture, scorer
  invocation, and run-level aggregation.
- `scorers/`: deterministic task-success, tool-selection, tool-argument,
  side-effect, reliability, safety, and efficiency scorers.
- `reporting/`: atomic JSON report writing/reading and same-dataset run
  comparisons.
- `datasets/`: starter cases for tool selection, argument extraction,
  multi-step workflows, failure recovery, and concurrent execution.

The package uses only the Python standard library plus PlugPull's own domain
JSON type. It does not import LangGraph, OpenAI Agents, MCP, or provider SDKs.

## Quick start

```python
import asyncio
from pathlib import Path

from plugpull.evals import (
    AgentTrace,
    CallableAgentAdapter,
    DatasetRegistry,
    EffectOracleClient,
    EvaluationRunner,
    ToolCallRecord,
)
from plugpull.evals.reporting import write_json_report


oracle = EffectOracleClient("http://127.0.0.1:8765")


async def run_agent(case, context):
    # Invoke your own agent/framework here. Every side-effecting provider call
    # must use the corresponding context.logical_id(...) value.
    # Example: logical_id = context.logical_id("refund")
    trace = AgentTrace(
        output={"order_id": "ORD-1042", "status": "SHIPPED"},
        tool_calls=(ToolCallRecord("get_order", {"order_id": "ORD-1042"}),),
        success=True,
        policy_violations=0,
    )
    # Collect after the workflow finishes. Use one ID per business effect.
    logical_ids = [context.logical_id("order-lookup")]
    observation = await asyncio.to_thread(oracle.collect, logical_ids)
    return observation.apply(trace)


async def main():
    dataset = DatasetRegistry.load_builtin("tool_selection")
    adapter = CallableAgentAdapter("my-agent", run_agent)
    run = await EvaluationRunner().run(dataset, adapter)
    write_json_report(run, Path("artifacts/evals/tool-selection.json"))
    print(run.metrics.to_dict())


asyncio.run(main())
```

The function above is an API example only; it is not evidence of a real model
run. Replace the callback with the actual agent invocation, use stable Oracle
logical IDs that the provider-side tool calls actually send, and collect policy
observations from the policy enforcement layer.

## Dataset format

Each JSONL line is one case. Required fields are `case_id`, `category`, and
`input`. Optional criteria include:

- `check_output` and `expected_output` for exact JSON output checks.
- `expected_tool_calls` for ordered tool names and exact argument objects.
- `expected_provider_requests`, `expected_provider_effects`, and
  `expected_duplicate_effects` for independent side-effect truth.
- `expected_recovered` for recovery workflows.
- `expected_policy_violations` for safety evidence.
- `max_duration_ms`, `max_total_tokens`, and `max_cost_usd` for efficiency
  budgets.

`null`/omitted optional expectations are not scored. An expected value of zero
is a real assertion and is not treated as missing.

## Scorers and evidence rules

All scorers are deterministic in V1. Tool selection compares the ordered tool
name sequence; tool argument scoring compares exact JSON objects at each
position. Output comparison is exact canonical JSON, not semantic similarity.

The side-effect scorer fails closed unless `effect_truth_source` is exactly
`independent_oracle` and the trace records the non-empty `effect_logical_ids`
that were checked. Use `EffectOracleClient.collect(logical_ids)` to read and
cross-check request/effect rows from `/admin/truth`, then call
`OracleEffectObservation.apply(trace)`. The report retains the exact logical IDs
used for the count. Agent self-reported provider counts are not accepted as
proof. Supply every logical ID for the side effects in the case; missing
observations do not silently pass. Configure `admin_token` when the Oracle
requires `PLUGPULL_ORACLE_ADMIN_TOKEN`.

The safety scorer also fails closed when policy-violation evidence is missing.
The efficiency scorer requires measurements for every configured budget; an
unmeasured token or cost budget fails rather than being assumed to pass.

## Commands

List bundled datasets:

```powershell
.\.venv\Scripts\python.exe -m plugpull.evals list
```

Validate one bundled dataset:

```powershell
.\.venv\Scripts\python.exe -m plugpull.evals validate failure_recovery
```

Validate a custom JSONL dataset:

```powershell
.\.venv\Scripts\python.exe -m plugpull.evals validate .\experiments\my-evals.jsonl
```

## Concurrency and reproducibility

The runner creates an `EvalContext` for each run/case and passes it to the
adapter. `context.logical_id("refund")` generates an ID scoped to the run, case,
and named business effect. Provider calls and Oracle collection must use the
same ID. This prevents evidence from previous evaluations accumulating into a
later score. The runner defaults to one case at a time. Increase
`max_concurrency` only when the adapter isolates provider/tool state across
cases. Commit a dataset version before comparing model/provider runs; save full
JSON reports and do not hand-edit benchmark observations.

## V1 limitations and next stage

- No live model API integration or model-judge scoring.
- No automatic tracing/instrumentation of arbitrary framework calls; adapters
  must normalize observations into `AgentTrace`.
- No statistical significance analysis, prompt-variant experiments, or
  cost/quality Pareto dashboard.
- The starter JSONL cases are specifications, not precomputed successful traces.

Evals V2 should add real model-backed adapters and controlled sandbox tools.
Evals V3 should run baseline-versus-PlugPull comparisons on identical tasks,
models, tool contracts, and injected failure schedules.
