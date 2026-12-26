from __future__ import annotations

from hypothesis import given, settings
from hypothesis import strategies as st

from plugpull.core.state_machine import (
    EffectState,
    InvalidTransition,
    legal_targets,
    transition,
)

ALL_STATES = tuple(EffectState)

# Independent test oracle transcribed from the blueprint's transition table.
# Keep this separate from TRANSITIONS so a defect in the implementation table
# cannot automatically make the property test agree with the same defect.
EXPECTED_LEGAL_TARGETS: dict[EffectState | None, frozenset[EffectState]] = {
    None: frozenset({EffectState.INTENDED}),
    EffectState.INTENDED: frozenset(
        {
            EffectState.DENIED,
            EffectState.AWAITING_APPROVAL,
            EffectState.EXECUTING,
            EffectState.ABANDONED,
        }
    ),
    EffectState.AWAITING_APPROVAL: frozenset(
        {EffectState.INTENDED, EffectState.DENIED, EffectState.ABANDONED}
    ),
    EffectState.EXECUTING: frozenset(
        {
            EffectState.COMMITTED,
            EffectState.INTENDED,
            EffectState.FAILED,
            EffectState.UNKNOWN,
        }
    ),
    EffectState.UNKNOWN: frozenset(
        {EffectState.COMMITTED, EffectState.INTENDED, EffectState.NEEDS_HUMAN}
    ),
    EffectState.NEEDS_HUMAN: frozenset(
        {EffectState.COMMITTED, EffectState.INTENDED, EffectState.FAILED}
    ),
    EffectState.COMMITTED: frozenset({EffectState.COMPENSATING}),
    EffectState.COMPENSATING: frozenset({EffectState.COMPENSATED, EffectState.NEEDS_HUMAN}),
}


@given(st.lists(st.sampled_from(ALL_STATES), min_size=0, max_size=150))
@settings(max_examples=300)
def test_arbitrary_replay_sequences_follow_the_independent_transition_oracle(
    requested_states: list[EffectState],
) -> None:
    current: EffectState | None = None

    for requested in requested_states:
        expected_targets = EXPECTED_LEGAL_TARGETS.get(current, frozenset())
        if requested in expected_targets:
            current = transition(current, requested)
            assert current is requested
        else:
            try:
                transition(current, requested)
            except InvalidTransition:
                pass
            else:  # pragma: no cover - protects the property assertion itself
                raise AssertionError(
                    f"implementation accepted illegal transition {current!r} -> {requested!r}"
                )

        assert current is None or isinstance(current, EffectState)


def test_implementation_legal_targets_match_the_independent_oracle() -> None:
    for source, expected_targets in EXPECTED_LEGAL_TARGETS.items():
        assert legal_targets(source) == expected_targets

    for state in ALL_STATES:
        assert legal_targets(state) == EXPECTED_LEGAL_TARGETS.get(state, frozenset())
