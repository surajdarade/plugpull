from __future__ import annotations

import pytest

from plugpull.core.state_machine import (
    TRANSITIONS,
    EffectState,
    InvalidTransition,
    assert_transition_allowed,
    is_transition_allowed,
    legal_targets,
    transition,
)


def test_every_blueprint_transition_is_represented_and_allowed() -> None:
    expected_ids = {
        "T1",
        "T2",
        "T3",
        "T4",
        "T5",
        "T6",
        "T7",
        "T8",
        "T9",
        "T10a",
        "T10b",
        "T11",
        "T12",
        "T13",
        "T14",
        "T15",
        "T16",
        "T17",
        "T18",
    }
    assert {rule.transition_id for rule in TRANSITIONS} == expected_ids
    for rule in TRANSITIONS:
        assert is_transition_allowed(rule.source, rule.target)
        assert_transition_allowed(rule.source, rule.target, transition_id=rule.transition_id)


def test_initial_state_can_only_become_intended() -> None:
    assert legal_targets(None) == frozenset({EffectState.INTENDED})
    assert transition(None, EffectState.INTENDED) is EffectState.INTENDED
    with pytest.raises(InvalidTransition):
        transition(None, EffectState.EXECUTING)


def test_executing_cannot_be_abandoned() -> None:
    assert EffectState.ABANDONED not in legal_targets(EffectState.EXECUTING)
    with pytest.raises(InvalidTransition):
        transition(EffectState.EXECUTING, EffectState.ABANDONED)


def test_unknown_is_never_assumed_success_or_failure_without_resolution() -> None:
    assert legal_targets(EffectState.UNKNOWN) == frozenset(
        {EffectState.COMMITTED, EffectState.INTENDED, EffectState.NEEDS_HUMAN}
    )
    assert not is_transition_allowed(EffectState.UNKNOWN, EffectState.FAILED)
    assert not is_transition_allowed(EffectState.UNKNOWN, EffectState.DENIED)


def test_ambiguous_execution_to_unknown_has_distinct_transition_rules() -> None:
    assert_transition_allowed(EffectState.EXECUTING, EffectState.UNKNOWN, transition_id="T10a")
    assert_transition_allowed(EffectState.EXECUTING, EffectState.UNKNOWN, transition_id="T10b")
    with pytest.raises(InvalidTransition):
        assert_transition_allowed(EffectState.EXECUTING, EffectState.UNKNOWN, transition_id="T99")
