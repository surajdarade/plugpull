from __future__ import annotations

import pytest

from plugpull.harness.scorer import score_oracle_truth


def test_scorer_uses_oracle_effect_counts_not_worker_claims() -> None:
    truth = {
        "logical_effect_counts": {"refund-1": 1},
        "requests": [{"logical_id": "refund-1"}],
        "effects": [{"logical_id": "refund-1"}],
        "worker_claimed_success": False,
    }
    score = score_oracle_truth("protected", "refund-1", truth)
    assert score.passed is True
    assert score.effect_count == 1
    assert score.request_count == 1


def test_scorer_fails_for_duplicate_protected_effects() -> None:
    truth = {
        "logical_effect_counts": {"refund-1": 2},
        "requests": [{"logical_id": "refund-1"}, {"logical_id": "refund-1"}],
        "effects": [{"logical_id": "refund-1"}, {"logical_id": "refund-1"}],
    }
    score = score_oracle_truth("protected", "refund-1", truth)
    assert score.passed is False
    assert score.effect_count == 2


def test_scorer_rejects_unknown_scenario_and_malformed_truth() -> None:
    with pytest.raises(ValueError, match="Unsupported"):
        score_oracle_truth("optimistic", "refund-1", {})
    with pytest.raises(ValueError, match="missing required"):
        score_oracle_truth("naive", "refund-1", {})
