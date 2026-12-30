from __future__ import annotations

import json
from urllib.parse import parse_qs, urlparse

import pytest

from plugpull.evals import AgentTrace, EffectOracleClient, OracleEvidenceError


class FakeResponse:
    def __init__(self, value: dict[str, object]) -> None:
        self._payload = json.dumps(value).encode("utf-8")

    def __enter__(self) -> FakeResponse:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def read(self) -> bytes:
        return self._payload


def test_oracle_client_aggregates_per_logical_id_and_applies_evidence(monkeypatch) -> None:
    responses = {
        "effect-A": {
            "request_count": 2,
            "effect_instance_count": 1,
            "requests": [{"logical_id": "effect-A"}, {"logical_id": "effect-A"}],
            "effects": [{"logical_id": "effect-A"}],
            "logical_effect_counts": {"effect-A": 1},
        },
        "effect-B": {
            "request_count": 1,
            "effect_instance_count": 2,
            "requests": [{"logical_id": "effect-B"}],
            "effects": [
                {"logical_id": "effect-B"},
                {"logical_id": "effect-B"},
            ],
            "logical_effect_counts": {"effect-B": 2},
        },
    }
    seen_tokens: list[str] = []

    def fake_urlopen(request, timeout):  # type: ignore[no-untyped-def]
        logical_id = parse_qs(urlparse(request.full_url).query)["logical_id"][0]
        seen_tokens.append(request.get_header("X-pp-admin-token"))
        assert timeout == 3.0
        return FakeResponse(responses[logical_id])

    monkeypatch.setattr("plugpull.evals.oracle.urlopen", fake_urlopen)
    client = EffectOracleClient(
        "http://127.0.0.1:8765/",
        admin_token="test-token",
        timeout_seconds=3,
    )
    observation = client.collect(["effect-A", "effect-B"])
    trace = observation.apply(AgentTrace(success=True))

    assert observation.provider_requests == 3
    assert observation.provider_effects == 3
    assert observation.duplicate_effects == 1
    assert trace.provider_requests == 3
    assert trace.provider_effects == 3
    assert trace.duplicate_effects == 1
    assert trace.effect_truth_source == "independent_oracle"
    assert trace.effect_logical_ids == ("effect-A", "effect-B")
    assert seen_tokens == ["test-token", "test-token"]


def test_oracle_client_fails_when_truth_rows_and_counts_disagree(monkeypatch) -> None:
    def fake_urlopen(request, timeout):  # type: ignore[no-untyped-def]
        return FakeResponse(
            {
                "request_count": 0,
                "effect_instance_count": 1,
                "requests": [],
                "effects": [{"logical_id": "effect-A"}],
                "logical_effect_counts": {"effect-A": 0},
            }
        )

    monkeypatch.setattr("plugpull.evals.oracle.urlopen", fake_urlopen)
    client = EffectOracleClient("http://127.0.0.1:8765")
    with pytest.raises(OracleEvidenceError, match="does not match"):
        client.collect(["effect-A"])


def test_oracle_client_rejects_duplicate_logical_ids() -> None:
    client = EffectOracleClient("http://127.0.0.1:8765")
    with pytest.raises(ValueError, match="unique"):
        client.collect(["effect-A", "effect-A"])


def test_oracle_client_validates_configuration() -> None:
    with pytest.raises(ValueError, match="http or https"):
        EffectOracleClient("file:///tmp/oracle")
    with pytest.raises(ValueError, match="positive number"):
        EffectOracleClient("http://127.0.0.1:8765", timeout_seconds=0)


def test_oracle_observation_requires_trace() -> None:
    # A valid observation can be built without network access for this type check.
    from plugpull.evals.oracle import OracleEffectObservation

    observation = OracleEffectObservation(("effect-A",), 1, 1, 0)
    with pytest.raises(TypeError, match="AgentTrace"):
        observation.apply(object())  # type: ignore[arg-type]
