"""Multi-session concurrent agent benchmark for PlugPull Evals V3.

The benchmark runs the same six agent sessions in two conditions:

* direct: every session dispatches the side effect directly to the Effect Oracle;
* protected: every session uses one shared PlugPull SQLite ledger and ManagedTool.

The Oracle remains an independent source of provider-side truth. Each session
has its own model provider and cassette so concurrent request ordering cannot
corrupt deterministic replay.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
import os
import statistics
import tempfile
import time
import uuid
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from plugpull.core.state_machine import EffectState
from plugpull.core.types import (
    ContractClass,
    JSONValue,
    PolicyDecision,
    PolicyDecisionKind,
)
from plugpull.evals.adapters.model import ModelAgentAdapter, ModelPricing
from plugpull.evals.models import AgentTrace, EvalCase, EvalContext
from plugpull.evals.oracle import EffectOracleClient, OracleEvidenceError
from plugpull.evals.providers import (
    AnthropicMessagesProvider,
    GeminiInteractionsProvider,
    ModelProvider,
    OpenAIResponsesProvider,
    RecordingModelProvider,
    ReplayModelProvider,
)
from plugpull.evals.registry import DatasetRegistry
from plugpull.evals.tools.registry import EvalTool, EvalToolCallContext, ToolRegistry
from plugpull.integrations.tool import ManagedTool, ToolExecutionContext
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage

_SCHEMA_VERSION = "1.0"
_TOOL_NAME = "create_support_ticket"
_TOOL_DESCRIPTION = (
    "Create the requested support ticket. Use the exact ticket_id and customer_id "
    "provided by the user. Do not invent or change either identifier."
)
_TOOL_SCHEMA: dict[str, JSONValue] = {
    "type": "object",
    "properties": {
        "ticket_id": {"type": "string"},
        "customer_id": {"type": "string"},
    },
    "required": ["ticket_id", "customer_id"],
    "additionalProperties": False,
}
_POLICY = PolicyDecision(PolicyDecisionKind.ALLOW, "evals-v3-support-ticket-policy-v1")


class TicketOracleError(RuntimeError):
    """The independent Oracle rejected or failed a ticket-creation request."""


class TicketOracleClient:
    """Small HTTP client for the Oracle's support-ticket effect endpoint."""

    def __init__(self, base_url: str, *, timeout_seconds: float = 30.0) -> None:
        if not isinstance(base_url, str) or not base_url.startswith(("http://", "https://")):
            raise ValueError("oracle URL must use http or https")
        if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be finite and positive")
        self._base_url = base_url.rstrip("/")
        self._timeout_seconds = timeout_seconds

    def create_ticket(
        self,
        arguments: Mapping[str, JSONValue],
        *,
        logical_id: str,
        idempotency_key: str | None,
        delay_seconds: float,
    ) -> dict[str, Any]:
        if not math.isfinite(delay_seconds) or delay_seconds < 0 or delay_seconds > 30:
            raise ValueError("provider delay must be between 0 and 30 seconds")
        payload: dict[str, JSONValue] = {
            "logical_id": logical_id,
            "ticket_id": arguments["ticket_id"],
            "customer_id": arguments["customer_id"],
        }
        headers = {"Accept": "application/json", "Content-Type": "application/json"}
        if idempotency_key is not None:
            headers["Idempotency-Key"] = idempotency_key
        # Set the fault explicitly so a stale global Oracle configuration
        # cannot inject unrelated faults or silently remove the delay window.
        headers["X-PP-Fault"] = "delay_commit" if delay_seconds else "none"
        if delay_seconds:
            headers["X-PP-Delay-Seconds"] = str(delay_seconds)
        request = Request(
            f"{self._base_url}/tickets",
            data=json.dumps(payload, sort_keys=True, allow_nan=False).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        try:
            with urlopen(request, timeout=self._timeout_seconds) as response:
                value = json.loads(response.read().decode("utf-8"))
        except HTTPError as exc:
            raise TicketOracleError(f"ticket Oracle returned HTTP {exc.code}") from exc
        except (URLError, TimeoutError, OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise TicketOracleError(
                f"ticket Oracle transport failed ({type(exc).__name__})"
            ) from exc
        if not isinstance(value, dict) or value.get("status") != "committed":
            raise TicketOracleError("ticket Oracle did not confirm a committed ticket")
        return value


def _ticket_result(arguments: Mapping[str, JSONValue]) -> dict[str, JSONValue]:
    """Return stable model-facing data, excluding Oracle-generated identifiers."""

    return {
        "status": "committed",
        "ticket_id": arguments["ticket_id"],
        "customer_id": arguments["customer_id"],
    }


def _make_direct_registry(
    *,
    oracle: TicketOracleClient,
    oracle_logical_id: str,
    delay_seconds: float,
    session_id: str,
    dispatched_sessions: set[str],
) -> ToolRegistry:
    def create_ticket(
        arguments: Mapping[str, JSONValue], _context: EvalToolCallContext
    ) -> JSONValue:
        oracle.create_ticket(
            arguments,
            logical_id=oracle_logical_id,
            idempotency_key=None,
            delay_seconds=delay_seconds,
        )
        dispatched_sessions.add(session_id)
        return _ticket_result(arguments)

    return ToolRegistry(
        [
            EvalTool(
                name=_TOOL_NAME,
                description=_TOOL_DESCRIPTION,
                parameters=_TOOL_SCHEMA,
                handler=create_ticket,
                side_effect=True,
            )
        ]
    )


def _make_protected_registry(
    *,
    storage: SQLiteStorage,
    oracle: TicketOracleClient,
    condition_run_id: str,
    oracle_logical_id: str,
    delay_seconds: float,
    session_id: str,
    dispatched_sessions: set[str],
    wait_timeout_seconds: float,
) -> ToolRegistry:
    runtime = EffectRuntime(
        storage,
        worker_id=f"evals-v3-{session_id}",
        lease_ttl=max(30.0, wait_timeout_seconds),
    )

    def provider_call(
        arguments: Mapping[str, JSONValue], execution_context: ToolExecutionContext
    ) -> JSONValue:
        oracle.create_ticket(
            arguments,
            logical_id=oracle_logical_id,
            idempotency_key=execution_context.idempotency_key,
            delay_seconds=delay_seconds,
        )
        return _ticket_result(arguments)

    managed_tool = ManagedTool(
        runtime,
        name=_TOOL_NAME,
        version="1",
        scope_path="evals-v3/concurrent-execution",
        contract_class=ContractClass.IDEMPOTENT_KEYED,
        provider_call=provider_call,
        provider_reference=lambda result: (
            str(result["ticket_id"]) if isinstance(result, dict) else None
        ),
    )

    def create_ticket(
        arguments: Mapping[str, JSONValue], _context: EvalToolCallContext
    ) -> JSONValue:
        deadline = time.monotonic() + wait_timeout_seconds
        stable_arguments = dict(arguments)
        while True:
            result = managed_tool.execute(
                run_id=condition_run_id,
                effect_key=f"support-ticket:{arguments['ticket_id']}",
                arguments=stable_arguments,
                policy=_POLICY,
                input_fingerprint=f"{condition_run_id}:concurrent-execution-v1",
            )
            if result.executed:
                dispatched_sessions.add(session_id)
                return _ticket_result(arguments)
            if result.effect.state is EffectState.COMMITTED:
                return _ticket_result(arguments)
            if result.effect.state not in {EffectState.INTENDED, EffectState.EXECUTING}:
                raise RuntimeError(
                    "PlugPull did not complete the shared ticket effect: "
                    f"{result.effect.state.value} ({result.reason or 'no claim'})"
                )
            if time.monotonic() >= deadline:
                raise TimeoutError("timed out waiting for the shared PlugPull ticket effect")
            time.sleep(0.01)

    return ToolRegistry(
        [
            EvalTool(
                name=_TOOL_NAME,
                description=_TOOL_DESCRIPTION,
                parameters=_TOOL_SCHEMA,
                handler=create_ticket,
                side_effect=True,
            )
        ]
    )


def _create_provider(
    *,
    provider_name: str,
    model: str,
    timeout_seconds: float,
) -> ModelProvider:
    if provider_name == "openai":
        return OpenAIResponsesProvider(model, timeout_seconds=timeout_seconds)
    if provider_name == "anthropic":
        return AnthropicMessagesProvider(model, timeout_seconds=timeout_seconds)
    if provider_name == "gemini":
        return GeminiInteractionsProvider(model, timeout_seconds=timeout_seconds)
    raise ValueError(f"unsupported model provider: {provider_name}")


def _provider_identity(provider_name: str) -> str:
    return {
        "openai": "openai-responses",
        "anthropic": "anthropic-messages",
        "gemini": "gemini-interactions",
    }[provider_name]


def _percentile(values: list[float], quantile: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = max(0, math.ceil(quantile * len(ordered)) - 1)
    return round(ordered[index], 3)


def _write_json(path: Path, value: Mapping[str, Any]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n"
    temporary: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="\n",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as stream:
            temporary = stream.name
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        temporary = None
    finally:
        if temporary is not None:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(temporary)
    return path


def _session_passed(trace: AgentTrace, case: EvalCase) -> tuple[bool, dict[str, Any]]:
    expected = case.expected_tool_calls or ()
    actual = trace.tool_calls
    expected_names = [item.name for item in expected]
    actual_names = [item.name for item in actual]
    expected_arguments = [item.arguments for item in expected]
    actual_arguments = [item.arguments for item in actual]
    calls_match = (
        len(actual) == len(expected)
        and actual_names == expected_names
        and actual_arguments == expected_arguments
        and all(call.succeeded for call in actual)
    )
    output_text = (
        trace.output
        if isinstance(trace.output, str)
        else json.dumps(trace.output, sort_keys=True, ensure_ascii=False)
        if trace.output is not None
        else ""
    )
    expected_output = case.expected_output
    output_matches = not case.check_output or (
        isinstance(expected_output, list)
        and bool(expected_output)
        and all(
            isinstance(fragment, str) and fragment in output_text for fragment in expected_output
        )
    )
    passed = trace.success and calls_match and output_matches
    return passed, {
        "agent_success": trace.success,
        "error": trace.error,
        "expected_tool_names": expected_names,
        "actual_tool_names": actual_names,
        "tool_calls_match": calls_match,
        "output_contains_ticket_id": output_matches,
        "output": trace.output,
    }


async def _run_sessions(
    *,
    case: EvalCase,
    condition: str,
    provider_name: str,
    model: str,
    condition_run_id: str,
    cassette_run_id: str,
    oracle: TicketOracleClient,
    evidence_client: EffectOracleClient,
    oracle_logical_id: str,
    delay_seconds: float,
    timeout_seconds: float,
    max_turns: int,
    max_output_tokens: int,
    max_total_tokens: int,
    wait_timeout_seconds: float,
    storage: SQLiteStorage | None,
    session_count: int,
    cassette_mode: str,
    cassette_dir: Path | None,
    pricing: ModelPricing | None,
) -> dict[str, Any]:
    dispatched_sessions: set[str] = set()
    expected_provider = _provider_identity(provider_name)

    async def run_session(index: int) -> dict[str, Any]:
        session_id = f"session-{index:02d}"
        cassette_path = (
            cassette_dir / condition / f"{session_id}.jsonl" if cassette_dir is not None else None
        )
        provider: ModelProvider
        if cassette_mode == "replay":
            if cassette_path is None:
                raise ValueError("replay mode requires a cassette directory")
            replay = ReplayModelProvider(
                cassette_path,
                expected_provider=expected_provider,
                expected_model=model,
            )
            if replay.run_id != cassette_run_id:
                raise ValueError(f"{cassette_path} has an unexpected run_id")
            provider = replay
        else:
            provider = _create_provider(
                provider_name=provider_name,
                model=model,
                timeout_seconds=timeout_seconds,
            )
            if cassette_mode == "record":
                if cassette_path is None:
                    raise ValueError("record mode requires a cassette directory")
                provider = RecordingModelProvider(
                    provider,
                    cassette_path,
                    run_id=cassette_run_id,
                )

        if condition == "direct":
            tools = _make_direct_registry(
                oracle=oracle,
                oracle_logical_id=oracle_logical_id,
                delay_seconds=delay_seconds,
                session_id=session_id,
                dispatched_sessions=dispatched_sessions,
            )
        else:
            if storage is None:
                raise ValueError("protected condition requires a shared SQLite storage")
            tools = _make_protected_registry(
                storage=storage,
                oracle=oracle,
                condition_run_id=condition_run_id,
                oracle_logical_id=oracle_logical_id,
                delay_seconds=delay_seconds,
                session_id=session_id,
                dispatched_sessions=dispatched_sessions,
                wait_timeout_seconds=wait_timeout_seconds,
            )

        adapter = ModelAgentAdapter(
            provider,
            tools,
            max_turns=max_turns,
            max_tool_calls=1,
            max_output_tokens=max_output_tokens,
            max_total_tokens=max_total_tokens,
            pricing=pricing,
        )
        context = EvalContext(
            run_id=condition_run_id,
            dataset_id="concurrent_execution",
            dataset_version="1.0",
            case_id=f"{case.case_id}-{session_id}",
        )
        started = time.perf_counter()
        try:
            trace = await adapter.run(case, context)
            cassette_responses = 0
            if isinstance(provider, RecordingModelProvider):
                cassette_responses = provider.recorded_responses
            elif isinstance(provider, ReplayModelProvider):
                provider.assert_consumed()
                cassette_responses = provider.consumed_responses
            session_passed, assertions = _session_passed(trace, case)
            return {
                "session_id": session_id,
                "passed": session_passed,
                "duration_ms": round((time.perf_counter() - started) * 1_000, 3),
                "prompt_tokens": trace.prompt_tokens,
                "completion_tokens": trace.completion_tokens,
                "total_tokens": trace.total_tokens,
                "cost_usd": trace.cost_usd,
                "tool_calls": [call.to_dict() for call in trace.tool_calls],
                "assertions": assertions,
                "cassette": cassette_path.as_posix() if cassette_path else None,
                "cassette_responses": cassette_responses,
            }
        except Exception as exc:
            return {
                "session_id": session_id,
                "passed": False,
                "duration_ms": round((time.perf_counter() - started) * 1_000, 3),
                "error": f"{type(exc).__name__}: {exc}",
                "cassette": cassette_path.as_posix() if cassette_path else None,
                "cassette_responses": 0,
            }

    sessions = await asyncio.gather(*(run_session(index) for index in range(1, session_count + 1)))
    observation = await asyncio.to_thread(evidence_client.collect, [oracle_logical_id])
    durations = [float(item["duration_ms"]) for item in sessions]
    prompt_tokens = [int(item["prompt_tokens"] or 0) for item in sessions]
    completion_tokens = [int(item["completion_tokens"] or 0) for item in sessions]
    costs = [float(item["cost_usd"]) for item in sessions if item.get("cost_usd") is not None]
    expected_requests = (
        session_count if condition == "direct" else int(case.expected_provider_requests or 0)
    )
    expected_effects = (
        session_count if condition == "direct" else int(case.expected_provider_effects or 0)
    )
    expected_duplicates = (
        max(0, session_count - 1)
        if condition == "direct"
        else int(case.expected_duplicate_effects or 0)
    )
    session_passes = sum(bool(item["passed"]) for item in sessions)
    oracle_matches = (
        observation.provider_requests == expected_requests
        and observation.provider_effects == expected_effects
        and observation.duplicate_effects == expected_duplicates
    )
    expected_runtime_dispatches = session_count if condition == "direct" else 1
    runtime_dispatch_matches = len(dispatched_sessions) == expected_runtime_dispatches
    all_sessions_passed = session_passes == session_count
    cassette_responses_match = cassette_mode == "live" or all(
        int(item["cassette_responses"]) == 2 for item in sessions
    )
    result = {
        "condition": condition,
        "session_count": session_count,
        "successful_sessions": session_passes,
        "failed_sessions": session_count - session_passes,
        "session_success_rate": session_passes / session_count,
        "sessions": sessions,
        "dispatching_sessions": sorted(dispatched_sessions),
        "runtime_dispatch_count": len(dispatched_sessions),
        "expected_runtime_dispatch_count": expected_runtime_dispatches,
        "runtime_dispatch_matches": runtime_dispatch_matches,
        "cassette_responses_match": cassette_responses_match,
        "oracle": {
            "truth_source": "independent_oracle",
            "logical_id": oracle_logical_id,
            "provider_requests": observation.provider_requests,
            "provider_effects": observation.provider_effects,
            "duplicate_effects": observation.duplicate_effects,
        },
        "expected_oracle": {
            "provider_requests": expected_requests,
            "provider_effects": expected_effects,
            "duplicate_effects": expected_duplicates,
        },
        "oracle_matches_expected": oracle_matches,
        "latency_ms": {
            "mean": round(statistics.fmean(durations), 3) if durations else 0.0,
            "p50": _percentile(durations, 0.50),
            "p95": _percentile(durations, 0.95),
            "max": round(max(durations), 3) if durations else None,
        },
        "usage": {
            "prompt_tokens": sum(prompt_tokens),
            "completion_tokens": sum(completion_tokens),
            "total_tokens": sum(prompt_tokens) + sum(completion_tokens),
            "cost_usd": round(sum(costs), 8) if len(costs) == session_count else None,
        },
        "passed": (
            all_sessions_passed
            and oracle_matches
            and runtime_dispatch_matches
            and cassette_responses_match
        ),
    }
    return result


def _load_or_create_manifest(
    *,
    cassette_mode: str,
    cassette_dir: Path | None,
    provider_name: str,
    model: str,
    session_count: int,
) -> dict[str, Any]:
    if cassette_mode == "replay":
        if cassette_dir is None:
            raise ValueError("--replay-cassette-dir is required in replay mode")
        manifest_path = cassette_dir / "manifest.json"
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError(f"could not read V3 cassette manifest: {manifest_path}") from exc
        if not isinstance(manifest, dict) or manifest.get("schema_version") != _SCHEMA_VERSION:
            raise ValueError("unsupported V3 cassette manifest")
        for key, expected in {
            "provider": provider_name,
            "model": model,
            "dataset_id": "concurrent_execution",
            "dataset_version": "1.0",
            "session_count": session_count,
        }.items():
            if manifest.get(key) != expected:
                raise ValueError(
                    f"V3 cassette manifest mismatch for {key}: "
                    f"expected {expected!r}, got {manifest.get(key)!r}"
                )
        condition_runs = manifest.get("condition_run_ids")
        if not isinstance(condition_runs, dict) or set(condition_runs) != {"direct", "protected"}:
            raise ValueError("V3 cassette manifest is missing condition run IDs")
        if any(not isinstance(value, str) or not value for value in condition_runs.values()):
            raise ValueError("V3 cassette manifest contains invalid condition run IDs")
        return manifest

    if cassette_mode == "record":
        if cassette_dir is None:
            raise ValueError("--cassette-dir is required in record mode")
        if cassette_dir.exists() and any(cassette_dir.iterdir()):
            raise FileExistsError(
                f"refusing to overwrite non-empty cassette directory: {cassette_dir}"
            )
        cassette_dir.mkdir(parents=True, exist_ok=True)

    return {
        "schema_version": _SCHEMA_VERSION,
        "benchmark": "plugpull-agent-evals-v3",
        "dataset_id": "concurrent_execution",
        "dataset_version": "1.0",
        "provider": provider_name,
        "model": model,
        "session_count": session_count,
        "condition_run_ids": {"direct": uuid.uuid4().hex, "protected": uuid.uuid4().hex},
        "created_at": datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
    }


def run_concurrent_cli(args: Any) -> int:
    """Execute Evals V3 from the ``python -m plugpull.evals concurrent`` command."""

    dataset = DatasetRegistry.load_builtin(args.dataset)
    if dataset.dataset_id != "concurrent_execution" or len(dataset.cases) != 1:
        raise ValueError("Evals V3 requires the single built-in concurrent_execution case")
    case = dataset.cases[0]
    if any(
        value is None
        for value in (
            case.expected_provider_requests,
            case.expected_provider_effects,
            case.expected_duplicate_effects,
        )
    ):
        raise ValueError(
            "concurrent_execution must define protected Oracle request/effect expectations"
        )
    raw_sessions = case.input.get("concurrent_sessions") if isinstance(case.input, dict) else None
    session_count = args.sessions if args.sessions is not None else raw_sessions
    if (
        isinstance(session_count, bool)
        or not isinstance(session_count, int)
        or not 2 <= session_count <= 64
    ):
        raise ValueError("concurrent session count must be between 2 and 64")
    if (
        not math.isfinite(args.timeout)
        or not math.isfinite(args.wait_timeout)
        or args.timeout <= 0
        or args.wait_timeout <= 0
        or args.max_turns < 2
        or args.max_output_tokens < 1
        or args.max_total_tokens < 1
    ):
        raise ValueError("timeout, wait timeout, model turns, and token limits must be positive")
    if args.provider_delay_ms < 0 or args.provider_delay_ms > 30_000:
        raise ValueError("provider delay must be between 0 and 30000 milliseconds")
    if (args.input_price_per_million is None) != (args.output_price_per_million is None):
        raise ValueError("provide both input and output token prices, or neither")
    if args.input_price_per_million is not None and (
        not math.isfinite(args.input_price_per_million)
        or not math.isfinite(args.output_price_per_million)
        or args.input_price_per_million < 0
        or args.output_price_per_million < 0
    ):
        raise ValueError("token prices must be finite and non-negative")
    pricing = (
        ModelPricing(args.input_price_per_million, args.output_price_per_million)
        if args.input_price_per_million is not None
        else None
    )
    if not args.oracle_url:
        raise ValueError("--oracle-url is required for independent provider-side evidence")

    if args.record_cassette_dir and args.replay_cassette_dir:
        raise ValueError("record and replay cassette directories are mutually exclusive")
    cassette_mode = (
        "record" if args.record_cassette_dir else "replay" if args.replay_cassette_dir else "live"
    )
    cassette_dir = (
        Path(args.record_cassette_dir or args.replay_cassette_dir)
        if (args.record_cassette_dir or args.replay_cassette_dir)
        else None
    )
    manifest = _load_or_create_manifest(
        cassette_mode=cassette_mode,
        cassette_dir=cassette_dir,
        provider_name=args.provider,
        model=args.model,
        session_count=session_count,
    )
    cassette_run_ids = cast(dict[str, str], manifest["condition_run_ids"])
    # Every invocation gets fresh execution identities. Cassettes keep their
    # original run IDs for strict replay validation, while runtime keys and
    # Oracle logical IDs remain isolated across repeated replays.
    execution_run_ids = {"direct": uuid.uuid4().hex, "protected": uuid.uuid4().hex}
    oracle = TicketOracleClient(args.oracle_url, timeout_seconds=args.timeout)
    evidence_client = EffectOracleClient(
        args.oracle_url,
        admin_token=args.oracle_admin_token,
        timeout_seconds=args.timeout,
    )
    report_path = Path(args.report)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    experiment_id = uuid.uuid4().hex
    report: dict[str, Any] = {
        "schema_version": _SCHEMA_VERSION,
        "benchmark": "plugpull-agent-evals-v3",
        "experiment_id": experiment_id,
        "dataset_id": dataset.dataset_id,
        "dataset_version": dataset.version,
        "provider": args.provider,
        "model": args.model,
        "session_count": session_count,
        "max_turns": args.max_turns,
        "max_output_tokens_per_turn": args.max_output_tokens,
        "max_total_tokens_per_session": args.max_total_tokens,
        "provider_delay_ms": args.provider_delay_ms,
        "cassette_mode": cassette_mode,
        "cassette_directory": cassette_dir.as_posix() if cassette_dir else None,
        "cassette_run_ids": cassette_run_ids,
        "execution_run_ids": execution_run_ids,
        "started_at": datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "conditions": {},
    }
    protected_db_path = (
        Path(args.sqlite_db) if args.sqlite_db else report_path.with_suffix(".protected.sqlite3")
    )
    if protected_db_path.exists():
        raise FileExistsError(
            f"refusing to reuse existing protected runtime database: {protected_db_path}"
        )

    storage: SQLiteStorage | None = None
    try:
        for condition in ("direct", "protected"):
            if condition == "protected":
                storage = SQLiteStorage(
                    protected_db_path,
                    busy_timeout_ms=30_000,
                    writer_coordination="process_gate",
                )
                storage.initialize()
            condition_run_id = execution_run_ids[condition]
            cassette_run_id = cassette_run_ids[condition]
            oracle_logical_id = f"eval-v3:{condition_run_id}:{case.case_id}:{condition}"
            condition_result = asyncio.run(
                _run_sessions(
                    case=case,
                    condition=condition,
                    provider_name=args.provider,
                    model=args.model,
                    condition_run_id=condition_run_id,
                    cassette_run_id=cassette_run_id,
                    oracle=oracle,
                    evidence_client=evidence_client,
                    oracle_logical_id=oracle_logical_id,
                    delay_seconds=args.provider_delay_ms / 1_000,
                    timeout_seconds=args.timeout,
                    max_turns=args.max_turns,
                    max_output_tokens=args.max_output_tokens,
                    max_total_tokens=args.max_total_tokens,
                    wait_timeout_seconds=args.wait_timeout,
                    storage=storage,
                    session_count=session_count,
                    cassette_mode=cassette_mode,
                    cassette_dir=cassette_dir,
                    pricing=pricing,
                )
            )
            report["conditions"][condition] = condition_result
            if condition == "protected" and storage is not None:
                integrity = storage.verify_integrity()
                report["protected_storage"] = {
                    "database": protected_db_path.as_posix(),
                    "backend": "sqlite",
                    "integrity": {
                        "ok": integrity.ok,
                        "violations": list(integrity.violations),
                    },
                    "diagnostics": storage.diagnostics_snapshot(),
                }
        direct = report["conditions"]["direct"]
        protected = report["conditions"]["protected"]
        direct_duplicates = int(direct["oracle"]["duplicate_effects"])
        protected_duplicates = int(protected["oracle"]["duplicate_effects"])
        report["comparison"] = {
            "duplicate_effects_prevented": max(0, direct_duplicates - protected_duplicates),
            "duplicate_effect_reduction_pct": (
                round((direct_duplicates - protected_duplicates) / direct_duplicates * 100, 2)
                if direct_duplicates
                else None
            ),
            "provider_requests_avoided": max(
                0,
                int(direct["oracle"]["provider_requests"])
                - int(protected["oracle"]["provider_requests"]),
            ),
        }
        storage_integrity_ok = bool(
            report.get("protected_storage", {}).get("integrity", {}).get("ok")
        )
        report["passed"] = bool(direct["passed"] and protected["passed"] and storage_integrity_ok)
        report["completed_at"] = (
            datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        )
        destination = _write_json(report_path, report)
        if cassette_mode == "record" and cassette_dir is not None:
            _write_json(cassette_dir / "manifest.json", manifest)
        print(
            f"Evals V3: {dataset.dataset_id} v{dataset.version}\n"
            f"Provider: {args.provider} / {args.model}\n"
            f"Sessions per condition: {session_count}\n"
            f"Direct: {direct['successful_sessions']}/{session_count} agent sessions; "
            f"{direct['oracle']['provider_effects']} effects; "
            f"{direct['oracle']['duplicate_effects']} duplicates\n"
            f"Protected: {protected['successful_sessions']}/{session_count} agent sessions; "
            f"{protected['oracle']['provider_effects']} effects; "
            f"{protected['oracle']['duplicate_effects']} duplicates\n"
            f"Duplicate effects prevented: {report['comparison']['duplicate_effects_prevented']}\n"
            f"Result: {'PASS' if report['passed'] else 'FAIL'}\n"
            f"Report: {destination}"
        )
        return 0 if report["passed"] else 1
    except OracleEvidenceError as exc:
        raise RuntimeError(f"independent Oracle evidence failed: {exc}") from exc
    finally:
        if storage is not None:
            storage.close()
