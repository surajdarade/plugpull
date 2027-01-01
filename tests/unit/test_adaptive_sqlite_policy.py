from __future__ import annotations

import pytest

from plugpull.storage.adaptive import AdaptiveSQLitePolicy


def test_policy_selects_native_below_threshold_and_queue_at_threshold() -> None:
    policy = AdaptiveSQLitePolicy(dedicated_queue_min_concurrency=10)

    low = policy.select(9)
    high = policy.select(10)

    assert low.connection_mode == "thread_local"
    assert low.writer_coordination == "sqlite_native"
    assert low.strategy == "thread_local+sqlite_native"
    assert high.connection_mode == "thread_local"
    assert high.writer_coordination == "dedicated_queue"
    assert high.strategy == "thread_local+dedicated_queue"
    assert low.reason
    assert high.reason


def test_policy_scales_queue_capacity_and_clamps_bounds() -> None:
    policy = AdaptiveSQLitePolicy(
        dedicated_queue_min_concurrency=2,
        queue_capacity_per_worker=4,
        minimum_queue_capacity=16,
        maximum_queue_capacity=64,
    )

    assert policy.select(2).writer_queue_capacity == 16
    assert policy.select(10).writer_queue_capacity == 40
    assert policy.select(100).writer_queue_capacity == 64


def test_policy_decision_is_serializable_and_auditable() -> None:
    decision = AdaptiveSQLitePolicy().select(32)
    payload = decision.to_dict()

    assert payload["policy_version"] == "adaptive-sqlite-v1"
    assert payload["expected_concurrency"] == 32
    assert payload["strategy"] == "thread_local+dedicated_queue"
    assert payload["writer_queue_capacity"] == 64
    assert "reason" in payload


@pytest.mark.parametrize(
    "value",
    [0, -1, 1001, True, 1.5, "10", None],
)
def test_policy_rejects_invalid_concurrency_hint(value: object) -> None:
    with pytest.raises(ValueError, match="expected_concurrency"):
        AdaptiveSQLitePolicy().select(value)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"dedicated_queue_min_concurrency": 1},
        {"queue_capacity_per_worker": 0},
        {"minimum_queue_capacity": 0},
        {"maximum_queue_capacity": 0},
        {"minimum_queue_capacity": 32, "maximum_queue_capacity": 16},
        {"queue_admission_timeout_seconds": 0},
        {"queue_admission_timeout_seconds": float("inf")},
        {"policy_version": "  "},
        {"queue_admission_timeout_seconds": True},
        {"queue_admission_timeout_seconds": False},
    ],
)
def test_policy_rejects_invalid_configuration(kwargs: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        AdaptiveSQLitePolicy(**kwargs)  # type: ignore[arg-type]
