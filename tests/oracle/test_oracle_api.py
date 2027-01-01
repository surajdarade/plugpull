from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from plugpull.sim.oracle.app import app as lazy_app
from plugpull.sim.oracle.app import create_app
from plugpull.sim.oracle.models import FaultMode, IdempotencyMode, LookupMode
from plugpull.sim.oracle.store import OracleStore


def refund_payload(*, logical_id: str = "order-123:refund", amount: float = 50.0) -> dict[str, Any]:
    return {
        "logical_id": logical_id,
        "order_id": "123",
        "amount": amount,
        "currency": "USD",
        "customer_id": "customer-42",
    }


def test_health_and_refund_happy_path(client: TestClient) -> None:
    assert client.get("/health").json()["status"] == "ok"
    response = client.post(
        "/refunds",
        json=refund_payload(),
        headers={"Idempotency-Key": "refund-123"},
    )
    assert response.status_code == 200
    assert response.json()["status"] == "committed"
    assert response.json()["result"]["amount"] == 50.0


def test_all_effect_endpoints_are_supported(client: TestClient) -> None:
    for endpoint in ("refunds", "charges", "emails", "tickets"):
        response = client.post(
            f"/{endpoint}",
            json={"logical_id": f"ticket-1:{endpoint}", "payload": "example"},
        )
        assert response.status_code == 200


def test_missing_logical_id_is_rejected_without_effect(client: TestClient) -> None:
    response = client.post("/refunds", json={"amount": 50})
    assert response.status_code == 422
    truth = client.get("/admin/truth").json()
    assert truth["effect_instance_count"] == 0
    assert truth["request_count"] == 0


def test_every_received_request_is_recorded(client: TestClient) -> None:
    client.post("/refunds", json=refund_payload(), headers={"Idempotency-Key": "k1"})
    client.post("/refunds", json=refund_payload(), headers={"Idempotency-Key": "k1"})
    truth = client.get("/admin/truth").json()
    assert truth["request_count"] == 2
    assert truth["effect_instance_count"] == 1
    assert truth["requests"][1]["outcome"] == "DEDUPLICATED"


def test_honor_mode_deduplicates_same_key(client: TestClient) -> None:
    headers = {"Idempotency-Key": "refund-key-1"}
    first = client.post("/refunds", json=refund_payload(), headers=headers).json()
    second = client.post("/refunds", json=refund_payload(), headers=headers).json()
    assert first["effect_id"] == second["effect_id"]
    assert second["replayed"] is True
    assert client.get("/admin/truth").json()["effect_instance_count"] == 1


def test_ignore_mode_commits_duplicate_effects(client: TestClient) -> None:
    configured = client.post("/admin/config", json={"idempotency_mode": "ignore"})
    assert configured.status_code == 200
    headers = {"Idempotency-Key": "same-key"}
    client.post("/refunds", json=refund_payload(), headers=headers)
    client.post("/refunds", json=refund_payload(), headers=headers)
    truth = client.get("/admin/truth").json()
    assert truth["request_count"] == 2
    assert truth["effect_instance_count"] == 2


def test_honor_but_hash_conflict_returns_409(client: TestClient) -> None:
    client.post(
        "/admin/config",
        json={"idempotency_mode": IdempotencyMode.HONOR_BUT_HASH_CONFLICT.value},
    )
    headers = {"Idempotency-Key": "refund-key"}
    first = client.post("/refunds", json=refund_payload(amount=50), headers=headers)
    second = client.post("/refunds", json=refund_payload(amount=75), headers=headers)
    assert first.status_code == 200
    assert second.status_code == 409
    assert client.get("/admin/truth").json()["effect_instance_count"] == 1


def test_honor_with_ttl_allows_a_new_commit_after_expiry(tmp_path: Path) -> None:
    now = [1_000.0]
    store = OracleStore(tmp_path / "ttl.sqlite3", clock=lambda: now[0])
    store.configure({"idempotency_mode": "honor_with_ttl", "idempotency_ttl_seconds": 10})
    headers = {"idempotency-key": "ttl-key"}
    first = store.process_effect("refunds", refund_payload(), headers=headers)
    now[0] += 11
    second = store.process_effect("refunds", refund_payload(), headers=headers)
    assert first.body["effect_id"] != second.body["effect_id"]
    assert store.truth()["effect_instance_count"] == 2


def test_lookup_by_logical_id_returns_ground_truth(client: TestClient) -> None:
    client.post("/refunds", json=refund_payload())
    response = client.get("/lookup", params={"logical_id": "order-123:refund"})
    assert response.status_code == 200
    assert response.json()["status"] == "FOUND"
    assert len(response.json()["effects"]) == 1


def test_lookup_by_idempotency_key(client: TestClient) -> None:
    client.post("/refunds", json=refund_payload(), headers={"Idempotency-Key": "lookup-key"})
    response = client.get("/lookup", params={"idempotency_key": "lookup-key"})
    assert response.json()["status"] == "FOUND"


def test_lookup_requires_exactly_one_identifier(client: TestClient) -> None:
    assert client.get("/lookup").status_code == 422
    assert (
        client.get("/lookup", params={"logical_id": "one", "idempotency_key": "two"}).status_code
        == 422
    )


def test_eventual_lookup_hides_effect_until_lag_expires(tmp_path: Path) -> None:
    now = [2_000.0]
    store = OracleStore(tmp_path / "eventual.sqlite3", clock=lambda: now[0])
    store.configure({"lookup_mode": "eventual", "lookup_lag_seconds": 5})
    store.process_effect("refunds", refund_payload())
    assert store.lookup(logical_id="order-123:refund")["status"] == "NOT_FOUND"
    now[0] += 5
    assert store.lookup(logical_id="order-123:refund")["status"] == "FOUND"


def test_absent_lookup_is_reported_as_unsupported(client: TestClient) -> None:
    client.post("/admin/config", json={"lookup_mode": LookupMode.ABSENT.value})
    response = client.get("/lookup", params={"logical_id": "order-123:refund"})
    assert response.status_code == 501
    assert response.json()["detail"]["status"] == "UNSUPPORTED"


def test_drop_request_records_arrival_without_committing(client: TestClient) -> None:
    response = client.post(
        "/refunds", json=refund_payload(), headers={"X-PP-Fault": FaultMode.DROP_REQUEST.value}
    )
    assert response.status_code == 503
    assert response.json()["effect_committed"] is False
    truth = client.get("/admin/truth").json()
    assert truth["request_count"] == 1
    assert truth["effect_instance_count"] == 0
    assert truth["requests"][0]["outcome"] == "DROPPED_BEFORE_COMMIT"


def test_drop_response_after_commit_keeps_effect_in_ground_truth(client: TestClient) -> None:
    response = client.post(
        "/refunds",
        json=refund_payload(),
        headers={"X-PP-Fault": FaultMode.DROP_RESPONSE_AFTER_COMMIT.value},
    )
    assert response.status_code == 599
    assert response.headers["x-pp-simulated-transport-fault"] == "response_dropped"
    truth = client.get("/admin/truth").json()
    assert truth["effect_instance_count"] == 1
    assert truth["requests"][0]["outcome"] == "COMMITTED_RESPONSE_DROPPED_SIMULATED"


def test_five_xx_after_commit_is_ambiguous_but_committed(client: TestClient) -> None:
    response = client.post(
        "/refunds",
        json=refund_payload(),
        headers={"X-PP-Fault": FaultMode.FIVE_XX_AFTER_COMMIT.value},
    )
    assert response.status_code == 503
    assert response.json()["effect_committed"] is True
    assert client.get("/admin/truth").json()["effect_instance_count"] == 1


def test_kill_client_marker_is_exposed_after_commit(client: TestClient) -> None:
    response = client.post(
        "/refunds",
        json=refund_payload(),
        headers={"X-PP-Fault": FaultMode.KILL_CLIENT_AFTER_COMMIT.value},
    )
    assert response.status_code == 599
    assert response.headers["x-pp-kill-client"] == "true"
    assert client.get("/admin/truth").json()["effect_instance_count"] == 1


def test_duplicate_delivery_commits_two_effect_instances(client: TestClient) -> None:
    response = client.post(
        "/refunds",
        json=refund_payload(),
        headers={"X-PP-Fault": FaultMode.DUPLICATE_DELIVERY.value},
    )
    assert response.status_code == 200
    assert response.json()["delivery_count"] == 2
    truth = client.get("/admin/truth").json()
    assert truth["logical_effect_counts"]["order-123:refund"] == 2


def test_partial_fault_is_visible_in_truth(client: TestClient) -> None:
    response = client.post(
        "/charges", json=refund_payload(), headers={"X-PP-Fault": FaultMode.PARTIAL.value}
    )
    assert response.status_code == 500
    truth = client.get("/admin/truth").json()
    assert truth["effects"][0]["status"] == "PARTIAL"


def test_per_request_fault_overrides_default_configuration(client: TestClient) -> None:
    client.post("/admin/config", json={"default_fault": "drop_request"})
    response = client.post("/refunds", json=refund_payload(), headers={"X-PP-Fault": "none"})
    assert response.status_code == 200


def test_config_rejects_unknown_fields(client: TestClient) -> None:
    response = client.post("/admin/config", json={"magic_mode": True})
    assert response.status_code == 422


def test_reset_clears_truth_and_preserves_config_by_default(client: TestClient) -> None:
    client.post("/admin/config", json={"idempotency_mode": "ignore"})
    client.post("/refunds", json=refund_payload())
    response = client.post("/admin/reset", json={})
    assert response.status_code == 200
    assert client.get("/admin/truth").json()["effect_instance_count"] == 0
    assert client.get("/admin/config").json()["config"]["idempotency_mode"] == "ignore"
    # Verify the persistent store's configuration through its observable behavior.
    client.post("/refunds", json=refund_payload(), headers={"Idempotency-Key": "x"})
    client.post("/refunds", json=refund_payload(), headers={"Idempotency-Key": "x"})
    assert client.get("/admin/truth").json()["effect_instance_count"] == 2


def test_admin_routes_require_token_when_configured(
    oracle_db: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PLUGPULL_ORACLE_ADMIN_TOKEN", "test-token")
    with TestClient(create_app(oracle_db)) as token_client:
        assert token_client.get("/admin/truth").status_code == 403
        assert (
            token_client.get("/admin/truth", headers={"X-PP-Admin-Token": "test-token"}).status_code
            == 200
        )


def test_concurrent_same_key_requests_are_deduplicated(tmp_path: Path) -> None:
    store = OracleStore(tmp_path / "concurrent.sqlite3")
    headers = {"idempotency-key": "concurrent-key"}
    with ThreadPoolExecutor(max_workers=8) as pool:
        replies = list(
            pool.map(
                lambda _: store.process_effect("refunds", refund_payload(), headers=headers),
                range(16),
            )
        )
    assert all(reply.status_code == 200 for reply in replies)
    assert store.truth()["request_count"] == 16
    assert store.truth()["effect_instance_count"] == 1


def test_seed_and_relevant_headers_are_recorded(client: TestClient) -> None:
    client.post(
        "/emails",
        json={"logical_id": "ticket-1:email", "to": "customer@example.test"},
        headers={"X-PP-Seed": "42", "X-PP-Worker-Id": "worker-1"},
    )
    request = client.get("/admin/truth").json()["requests"][0]
    assert request["seed"] == "42"
    assert request["headers"]["x-pp-worker-id"] == "worker-1"


def test_partial_effect_replay_does_not_claim_success(client: TestClient) -> None:
    headers = {"Idempotency-Key": "partial-key"}
    first = client.post(
        "/refunds",
        json=refund_payload(),
        headers={**headers, "X-PP-Fault": FaultMode.PARTIAL.value},
    )
    second = client.post("/refunds", json=refund_payload(), headers=headers)
    assert first.status_code == 500
    assert second.status_code == 500
    assert second.json()["status"] == "partial"
    assert second.json()["replayed"] is True
    assert client.get("/admin/truth").json()["effect_instance_count"] == 1


def test_truth_records_general_headers_and_redacts_credentials(client: TestClient) -> None:
    client.post(
        "/emails",
        json={"logical_id": "ticket-2:email", "to": "customer@example.test"},
        headers={
            "X-Correlation-Id": "corr-9",
            "Authorization": "Bearer do-not-store",
            "Idempotency-Key": "mail-key",
        },
    )
    headers = client.get("/admin/truth").json()["requests"][0]["headers"]
    assert headers["x-correlation-id"] == "corr-9"
    assert headers["idempotency-key"] == "mail-key"
    assert headers["authorization"] == "<redacted>"


def test_delay_commit_fault_delays_before_persisting_effect(client: TestClient) -> None:
    response = client.post(
        "/refunds",
        json=refund_payload(),
        headers={"X-PP-Fault": "delay_commit", "X-PP-Delay-Seconds": "0.01"},
    )
    assert response.status_code == 200
    assert client.get("/admin/truth").json()["effect_instance_count"] == 1


def test_unknown_fault_and_invalid_delay_are_rejected(client: TestClient) -> None:
    unknown = client.post("/refunds", json=refund_payload(), headers={"X-PP-Fault": "not-a-fault"})
    invalid_delay = client.post(
        "/refunds",
        json=refund_payload(),
        headers={"X-PP-Fault": "slow", "X-PP-Delay-Seconds": "-1"},
    )
    assert unknown.status_code == 400
    assert invalid_delay.status_code == 400


def test_reset_can_restore_default_configuration(client: TestClient) -> None:
    client.post("/admin/config", json={"idempotency_mode": "ignore"})
    response = client.post("/admin/reset", json={"preserve_config": False})
    assert response.status_code == 200
    config = client.get("/admin/config").json()["config"]
    assert config["idempotency_mode"] == "honor"


def test_non_finite_delay_is_rejected(client: TestClient) -> None:
    response = client.post(
        "/refunds",
        json=refund_payload(),
        headers={"X-PP-Fault": "slow", "X-PP-Delay-Seconds": "nan"},
    )
    assert response.status_code == 400


def test_module_level_asgi_target_is_lazy_and_serves_requests(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PLUGPULL_ORACLE_DB", str(tmp_path / "lazy-oracle.sqlite3"))
    with TestClient(lazy_app) as lazy_client:
        assert lazy_client.get("/health").json()["status"] == "ok"


def test_default_delay_config_has_a_hard_upper_bound(client: TestClient) -> None:
    response = client.post("/admin/config", json={"default_delay_seconds": 301})
    assert response.status_code == 422


def test_duplicate_delivery_bypasses_even_hash_conflict_mode(client: TestClient) -> None:
    client.post("/admin/config", json={"idempotency_mode": "honor_but_hash_conflict"})
    headers = {
        "Idempotency-Key": "same-provider-key",
        "X-PP-Fault": "duplicate_delivery",
    }
    client.post("/refunds", json=refund_payload(amount=10), headers=headers)
    second = client.post("/refunds", json=refund_payload(amount=20), headers=headers)
    assert second.status_code == 200
    assert second.json()["delivery_count"] == 2
    assert client.get("/admin/truth").json()["effect_instance_count"] == 4


def test_partial_replay_request_audit_status_matches_http_status(client: TestClient) -> None:
    headers = {"Idempotency-Key": "partial-audit"}
    client.post(
        "/refunds",
        json=refund_payload(),
        headers={**headers, "X-PP-Fault": "partial"},
    )
    client.post("/refunds", json=refund_payload(), headers=headers)
    truth = client.get("/admin/truth").json()
    assert truth["requests"][1]["outcome"] == "PARTIAL_REPLAYED"
    assert truth["requests"][1]["response_status"] == 500


def test_blank_admin_token_configuration_fails_closed(
    oracle_db: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PLUGPULL_ORACLE_ADMIN_TOKEN", "   ")
    with TestClient(create_app(oracle_db)) as token_client:
        assert token_client.get("/admin/truth").status_code == 403
        assert (
            token_client.get(
                "/admin/truth",
                headers={"X-PP-Admin-Token": ""},
            ).status_code
            == 403
        )


def test_truth_redacts_token_and_secret_headers(client: TestClient) -> None:
    client.post(
        "/emails",
        json={"logical_id": "ticket-secret:email", "to": "customer@example.test"},
        headers={
            "X-PP-Admin-Token": "admin-secret",
            "X-Api-Key": "api-secret",
            "X-Auth-Token": "auth-secret",
            "X-Provider-Api-Key": "nested-api-key-secret",
            "X-Session-Token": "session-token-secret",
            "X-Correlation-Id": "safe-correlation-id",
        },
    )

    headers = client.get("/admin/truth").json()["requests"][0]["headers"]
    assert headers["x-pp-admin-token"] == "<redacted>"
    assert headers["x-api-key"] == "<redacted>"
    assert headers["x-auth-token"] == "<redacted>"
    assert headers["x-provider-api-key"] == "<redacted>"
    assert headers["x-session-token"] == "<redacted>"
    assert headers["x-correlation-id"] == "safe-correlation-id"
