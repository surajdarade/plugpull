from __future__ import annotations

import json
from io import BytesIO
from urllib.error import HTTPError

import pytest

from plugpull.evals.oracle import EffectOracleClient, OracleEvidenceError


class FakeResponse:
    def __init__(self, payload: dict) -> None:
        self.payload = payload

    def __enter__(self) -> FakeResponse:
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def read(self) -> bytes:
        return json.dumps(self.payload).encode("utf-8")


def test_reset_sends_authenticated_request_and_preserves_config(monkeypatch) -> None:
    requests = []

    def fake_urlopen(request, timeout):
        requests.append(request)
        assert timeout == 5.0
        return FakeResponse({"status": "reset", "preserved_config": True})

    monkeypatch.setattr("plugpull.evals.oracle.urlopen", fake_urlopen)

    client = EffectOracleClient(
        "http://127.0.0.1:8765",
        admin_token="test-admin-token",
    )
    client.reset()

    assert len(requests) == 1
    request = requests[0]
    assert request.method == "POST"
    assert request.full_url == "http://127.0.0.1:8765/admin/reset"
    assert request.get_header("X-pp-admin-token") == "test-admin-token"
    assert json.loads(request.data) == {"preserve_config": True}


def test_reset_works_without_token_when_oracle_does_not_require_one(monkeypatch) -> None:
    def fake_urlopen(request, timeout):
        assert request.get_header("X-pp-admin-token") is None
        return FakeResponse({"status": "reset", "preserved_config": True})

    monkeypatch.setattr("plugpull.evals.oracle.urlopen", fake_urlopen)

    EffectOracleClient("http://127.0.0.1:8765").reset()


def test_reset_rejects_invalid_response(monkeypatch) -> None:
    monkeypatch.setattr(
        "plugpull.evals.oracle.urlopen",
        lambda request, timeout: FakeResponse({"status": "reset", "preserved_config": False}),
    )

    client = EffectOracleClient("http://127.0.0.1:8765")

    with pytest.raises(OracleEvidenceError, match="configuration preservation"):
        client.reset()


def test_reset_surfaces_authentication_failure(monkeypatch) -> None:
    def fake_urlopen(request, timeout):
        raise HTTPError(
            request.full_url,
            403,
            "Forbidden",
            {},
            BytesIO(b"invalid token"),
        )

    monkeypatch.setattr("plugpull.evals.oracle.urlopen", fake_urlopen)

    client = EffectOracleClient(
        "http://127.0.0.1:8765",
        admin_token="invalid-token",
    )

    with pytest.raises(OracleEvidenceError, match="HTTPError"):
        client.reset()
