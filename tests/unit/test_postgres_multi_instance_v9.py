from __future__ import annotations

import pytest

from plugpull.harness.postgres_multi_instance_v9 import (
    PostgresMultiInstanceV9Config,
    _evaluate_claim_race,
    _evaluate_recovery,
    _case_identity,
    _new_schema,
    parse_instances,
)


def _snapshot(
    *,
    state: str = "COMMITTED",
    attempt_count: int = 1,
    fence: int = 1,
    events: list[str] | None = None,
) -> dict[str, object]:
    return {
        "state": state,
        "attempt_count": attempt_count,
        "fence": fence,
        "events": [
            {"type": item}
            for item in (events or ["EXECUTION_CLAIMED", "EXECUTION_COMMITTED"])
        ],
        "budget": {"held": 0.0, "consumed": 42.0},
        "integrity": {"ok": True, "violations": []},
    }


def test_parse_instances_accepts_distinct_supported_counts() -> None:
    assert parse_instances("2,4,8") == (2, 4, 8)


@pytest.mark.parametrize("value", ["", "1", "2,2", "0,4", "2,33", "x,4", "2,,4", "2,4,"])
def test_parse_instances_rejects_invalid_counts(value: str) -> None:
    with pytest.raises(ValueError):
        parse_instances(value)


def test_config_rejects_reconcile_ttl_not_larger_than_execution_ttl() -> None:
    with pytest.raises(ValueError, match="reconcile_ttl_seconds"):
        PostgresMultiInstanceV9Config(
            postgres_dsn="postgresql://unused",
            instances=(2,),
            lease_ttl_seconds=5.0,
            reconcile_ttl_seconds=5.0,
        )


def test_schema_names_are_safe_postgres_identifiers() -> None:
    schema = _new_schema("0123456789abcdef", 2, "crash_recovery", 32)
    assert schema.startswith("ppv9_")
    assert len(schema) <= 63
    assert schema.replace("_", "").isalnum()



def test_case_identity_is_unique_per_repetition_instance_count_and_scenario() -> None:
    identities = [
        _case_identity(
            "execution-fixed",
            20261230 + repetition - 1,
            repetition,
            instance_count,
            label,
        )
        for repetition in (1, 2)
        for instance_count in (2, 4, 8)
        for label in ("claim_race", "crash_recovery")
    ]

    assert len(identities) == 12
    for field_index in range(5):
        assert len({identity[field_index] for identity in identities}) == 12


def test_case_identity_is_deterministic_within_one_report_case() -> None:
    first = _case_identity("execution-fixed", 20261230, 1, 4, "claim_race")
    second = _case_identity("execution-fixed", 20261230, 1, 4, "claim_race")
    assert first == second


def test_claim_race_requires_one_winner_and_exactly_one_provider_effect() -> None:
    workers = [
        {"status": "committed", "exit_ok": True, "pid": 101},
        {"status": "denied", "exit_ok": True, "pid": 102},
        {"status": "denied", "exit_ok": True, "pid": 103},
    ]
    passed, errors = _evaluate_claim_race(
        workers,
        _snapshot(),
        {"provider_requests": 1, "provider_effects": 1},
        amount=42.0,
    )
    assert passed
    assert errors == []


def test_claim_race_rejects_multiple_winners_or_duplicate_provider_effects() -> None:
    workers = [
        {"status": "committed", "exit_ok": True},
        {"status": "committed", "exit_ok": True},
    ]
    passed, errors = _evaluate_claim_race(
        workers,
        _snapshot(),
        {"provider_requests": 2, "provider_effects": 2},
        amount=42.0,
    )
    assert not passed
    assert "expected_one_claim_winner:2" in errors
    assert "oracle_provider_count_mismatch" in errors


def test_recovery_requires_one_reconcile_winner_and_stale_fence_rejection() -> None:
    crash = {"exit_code": 86, "stderr": "provider committed; terminating worker", "pid": 200}
    recovery_workers = [
        {"status": "reconciled", "exit_ok": True, "pid": 201},
        {"status": "denied", "exit_ok": True, "pid": 202},
        {"status": "denied", "exit_ok": True, "pid": 203},
    ]
    stale = {"status": "rejected", "reason": "stale_fence_or_state", "pid": 204}
    snapshot = _snapshot(
        fence=3,
        events=[
            "INTENT_RECORDED",
            "EXECUTION_CLAIMED",
            "LEASE_EXPIRED",
            "RECONCILE_CLAIMED",
            "RECONCILE_COMMITTED",
            "STALE_COMPLETION_REJECTED",
        ],
    )
    passed, errors = _evaluate_recovery(
        crash,
        _snapshot(state="EXECUTING", fence=1, events=["INTENT_RECORDED", "EXECUTION_CLAIMED"]),
        recovery_workers,
        stale,
        snapshot,
        {"provider_requests": 1, "provider_effects": 1},
        {"provider_requests": 1, "provider_effects": 1},
        amount=42.0,
    )
    assert passed
    assert errors == []


def test_recovery_rejects_missing_reconcile_event_and_stale_completion_acceptance() -> None:
    crash = {"exit_code": 86, "stderr": "provider committed"}
    workers = [{"status": "reconciled", "exit_ok": True}]
    stale = {"status": "unexpectedly_completed", "reason": None, "pid": 204}
    snapshot = _snapshot(fence=3, events=["EXECUTION_CLAIMED", "EXECUTION_COMMITTED"])
    passed, errors = _evaluate_recovery(
        crash,
        _snapshot(state="EXECUTING", fence=1, events=["INTENT_RECORDED", "EXECUTION_CLAIMED"]),
        workers,
        stale,
        snapshot,
        {"provider_requests": 1, "provider_effects": 1},
        {"provider_requests": 1, "provider_effects": 1},
        amount=42.0,
    )
    assert not passed
    assert "stale_fence_was_not_rejected" in errors
    assert "reconcile_terminal_event_missing_or_duplicated" in errors
    assert "stale_completion_rejection_missing_or_duplicated" in errors
