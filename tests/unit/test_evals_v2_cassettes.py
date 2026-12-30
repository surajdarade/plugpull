from __future__ import annotations

import json
from pathlib import Path

import pytest

from plugpull.evals.providers.cassette import (
    CassetteError,
    CassetteMismatchError,
    RecordingModelProvider,
    ReplayModelProvider,
)
from plugpull.evals.providers.types import (
    ConversationMessage,
    ProviderResponse,
    ProviderToolCall,
    ProviderToolDefinition,
)


class FakeProvider:
    name = "anthropic-messages"
    model = "claude-test"

    def __init__(self, responses: list[ProviderResponse]) -> None:
        self.responses = list(responses)
        self.calls = 0

    def complete(
        self,
        messages: tuple[ConversationMessage, ...],
        tools: tuple[ProviderToolDefinition, ...],
        *,
        instructions: str,
        max_output_tokens: int,
    ) -> ProviderResponse:
        self.calls += 1
        return self.responses.pop(0)


def _messages(task: str = "Look up order ORD-1") -> tuple[ConversationMessage, ...]:
    return (ConversationMessage("user", task),)


def _tools() -> tuple[ProviderToolDefinition, ...]:
    return (
        ProviderToolDefinition(
            name="get_order",
            description="Look up an order.",
            parameters={
                "type": "object",
                "properties": {"order_id": {"type": "string"}},
                "required": ["order_id"],
            },
        ),
    )


def _response() -> ProviderResponse:
    return ProviderResponse(
        text="Checking.",
        tool_calls=(ProviderToolCall("call-1", "get_order", {"order_id": "ORD-1"}),),
        input_tokens=12,
        output_tokens=4,
        finish_reason="tool_use",
        request_id="msg-1",
        raw_response={"api_key": "must-not-be-recorded"},
        provider_steps=({"type": "thought", "content": "Check the order."},),
    )


def test_record_and_replay_round_trip_without_raw_prompts_or_provider_payload(
    tmp_path: Path,
) -> None:
    cassette = tmp_path / "run.jsonl"
    live = FakeProvider([_response()])
    recorder = RecordingModelProvider(live, cassette)

    recorded = recorder.complete(
        _messages(), _tools(), instructions="Use tools", max_output_tokens=128
    )

    assert recorded == _response()
    assert recorder.recorded_responses == 1
    text = cassette.read_text(encoding="utf-8")
    assert "Look up order ORD-1" not in text
    assert "must-not-be-recorded" not in text

    replay = ReplayModelProvider(
        cassette, expected_provider="anthropic-messages", expected_model="claude-test"
    )
    replayed = replay.complete(
        _messages(), _tools(), instructions="Use tools", max_output_tokens=128
    )
    assert replayed.text == recorded.text
    assert replayed.tool_calls == recorded.tool_calls
    assert replayed.total_tokens == recorded.total_tokens
    assert replayed.provider_steps == recorded.provider_steps
    assert replayed.raw_response == {}
    assert replay.consumed_responses == 1
    replay.assert_consumed()
    assert live.calls == 1


def test_replay_rejects_changed_request_without_consuming_response(tmp_path: Path) -> None:
    cassette = tmp_path / "run.jsonl"
    RecordingModelProvider(FakeProvider([_response()]), cassette).complete(
        _messages(), _tools(), instructions="Use tools", max_output_tokens=128
    )
    replay = ReplayModelProvider(cassette)

    with pytest.raises(CassetteMismatchError, match="request mismatch"):
        replay.complete(
            _messages("Different task"), _tools(), instructions="Use tools", max_output_tokens=128
        )

    assert replay.consumed_responses == 0


def test_replay_requires_all_recorded_responses_to_be_consumed(tmp_path: Path) -> None:
    cassette = tmp_path / "run.jsonl"
    RecordingModelProvider(FakeProvider([_response()]), cassette).complete(
        _messages(), _tools(), instructions="Use tools", max_output_tokens=128
    )
    replay = ReplayModelProvider(cassette)

    with pytest.raises(CassetteError, match="unused response"):
        replay.assert_consumed()


def test_recording_refuses_to_overwrite_existing_cassette(tmp_path: Path) -> None:
    cassette = tmp_path / "run.jsonl"
    cassette.write_text("preserve evidence\n", encoding="utf-8")

    with pytest.raises(FileExistsError, match="refusing to overwrite"):
        RecordingModelProvider(FakeProvider([_response()]), cassette)

    assert cassette.read_text(encoding="utf-8") == "preserve evidence\n"


def test_replay_rejects_provider_or_model_mismatch(tmp_path: Path) -> None:
    cassette = tmp_path / "run.jsonl"
    RecordingModelProvider(FakeProvider([_response()]), cassette).complete(
        _messages(), _tools(), instructions="Use tools", max_output_tokens=128
    )

    with pytest.raises(CassetteMismatchError, match="provider mismatch"):
        ReplayModelProvider(cassette, expected_provider="openai-responses")
    with pytest.raises(CassetteMismatchError, match="model mismatch"):
        ReplayModelProvider(cassette, expected_model="different-model")


def test_replay_rejects_malformed_jsonl(tmp_path: Path) -> None:
    cassette = tmp_path / "invalid.jsonl"
    cassette.write_text(json.dumps({"type": "wrong"}) + "\n", encoding="utf-8")

    with pytest.raises(CassetteError, match="unsupported model cassette"):
        ReplayModelProvider(cassette)


def test_evaluation_runner_can_reuse_a_stable_run_id_for_cassette_replay() -> None:
    import asyncio

    from plugpull.evals.adapters.callable import CallableAgentAdapter
    from plugpull.evals.models import AgentTrace, EvalCase, EvalContext, EvalDataset
    from plugpull.evals.runner import EvaluationRunner

    case = EvalCase(case_id="case-1", category="unit", input={"task": "test"})
    dataset = EvalDataset("cassette-run", (case,))
    observed_run_ids: list[str] = []

    def run_case(_case: EvalCase, context: EvalContext) -> AgentTrace:
        observed_run_ids.append(context.run_id)
        return AgentTrace(success=True)

    result = asyncio.run(
        EvaluationRunner().run(
            dataset, CallableAgentAdapter("stable-run-agent", run_case), run_id="cassette-run-id"
        )
    )

    assert result.run_id == "cassette-run-id"
    assert observed_run_ids == ["cassette-run-id"]
