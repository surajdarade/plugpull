"""Pure effect-state transition model.

This module deliberately has no storage, clock, or framework dependencies. Guards
that depend on durable data (for example, a matching fence) belong in the storage
operation that performs the compare-and-set, not in this transition catalogue.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class EffectState(StrEnum):
    """Durable lifecycle states for one logical side effect."""

    INTENDED = "INTENDED"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    EXECUTING = "EXECUTING"
    UNKNOWN = "UNKNOWN"
    COMMITTED = "COMMITTED"
    FAILED = "FAILED"
    DENIED = "DENIED"
    NEEDS_HUMAN = "NEEDS_HUMAN"
    COMPENSATING = "COMPENSATING"
    COMPENSATED = "COMPENSATED"
    ABANDONED = "ABANDONED"


@dataclass(frozen=True, slots=True)
class TransitionRule:
    """One row from the normative transition table in the implementation blueprint."""

    transition_id: str
    source: EffectState | None
    target: EffectState
    trigger: str
    actor: str
    guard: str


class InvalidTransition(ValueError):
    """Raised when a requested state change is absent from the transition table."""


TRANSITIONS: tuple[TransitionRule, ...] = (
    TransitionRule(
        "T1", None, EffectState.INTENDED, "record_intent", "caller", "effect_key unique"
    ),
    TransitionRule(
        "T2",
        EffectState.INTENDED,
        EffectState.DENIED,
        "policy deny",
        "executor",
        "first decision wins",
    ),
    TransitionRule(
        "T3",
        EffectState.INTENDED,
        EffectState.AWAITING_APPROVAL,
        "policy requires approval",
        "executor",
        "first decision wins",
    ),
    TransitionRule(
        "T4",
        EffectState.AWAITING_APPROVAL,
        EffectState.INTENDED,
        "approval granted",
        "operator or API",
        "args fingerprint and policy version match; not expired",
    ),
    TransitionRule(
        "T5",
        EffectState.AWAITING_APPROVAL,
        EffectState.DENIED,
        "approval denied or expired",
        "operator or sweeper",
        "approval is not grantable",
    ),
    TransitionRule(
        "T6",
        EffectState.INTENDED,
        EffectState.EXECUTING,
        "claim_execution",
        "worker",
        "ALLOW; due; fence increments",
    ),
    TransitionRule(
        "T7",
        EffectState.EXECUTING,
        EffectState.COMMITTED,
        "provider success",
        "worker",
        "fence matches",
    ),
    TransitionRule(
        "T8",
        EffectState.EXECUTING,
        EffectState.INTENDED,
        "definite retryable no-effect",
        "worker",
        "fence matches; attempts remain",
    ),
    TransitionRule(
        "T9",
        EffectState.EXECUTING,
        EffectState.FAILED,
        "definite permanent no-effect",
        "worker",
        "fence matches",
    ),
    TransitionRule(
        "T10a",
        EffectState.EXECUTING,
        EffectState.UNKNOWN,
        "ambiguous provider result",
        "worker",
        "fence matches",
    ),
    TransitionRule(
        "T10b",
        EffectState.EXECUTING,
        EffectState.UNKNOWN,
        "lease expired",
        "sweeper",
        "lease expired; fence increments",
    ),
    TransitionRule(
        "T11",
        EffectState.UNKNOWN,
        EffectState.COMMITTED,
        "lookup FOUND",
        "reconciler",
        "reconcile lease held",
    ),
    TransitionRule(
        "T12",
        EffectState.UNKNOWN,
        EffectState.INTENDED,
        "safe retry or settled NOT_FOUND",
        "reconciler",
        "contract-class recovery rules pass",
    ),
    TransitionRule(
        "T13",
        EffectState.UNKNOWN,
        EffectState.NEEDS_HUMAN,
        "blind or exhausted or indeterminate",
        "reconciler",
        "automatic resolution unsafe",
    ),
    TransitionRule(
        "T14",
        EffectState.NEEDS_HUMAN,
        EffectState.COMMITTED,
        "operator resolution",
        "human",
        "resolution recorded",
    ),
    TransitionRule(
        "T14",
        EffectState.NEEDS_HUMAN,
        EffectState.INTENDED,
        "operator resolution",
        "human",
        "resolution recorded",
    ),
    TransitionRule(
        "T14",
        EffectState.NEEDS_HUMAN,
        EffectState.FAILED,
        "operator resolution",
        "human",
        "resolution recorded",
    ),
    TransitionRule(
        "T15",
        EffectState.COMMITTED,
        EffectState.COMPENSATING,
        "compensation requested",
        "compensator",
        "compensator is defined",
    ),
    TransitionRule(
        "T16",
        EffectState.COMPENSATING,
        EffectState.COMPENSATED,
        "compensation committed",
        "compensator",
        "compensation effect committed",
    ),
    TransitionRule(
        "T17",
        EffectState.COMPENSATING,
        EffectState.NEEDS_HUMAN,
        "compensation failed",
        "compensator",
        "compensation cannot be completed safely",
    ),
    TransitionRule(
        "T18",
        EffectState.INTENDED,
        EffectState.ABANDONED,
        "run cancelled",
        "caller",
        "execution has not started",
    ),
    TransitionRule(
        "T18",
        EffectState.AWAITING_APPROVAL,
        EffectState.ABANDONED,
        "run cancelled",
        "caller",
        "execution has not started",
    ),
)


def rules_for(
    source: EffectState | None,
    target: EffectState,
) -> tuple[TransitionRule, ...]:
    """Return all rules matching a state pair (some pairs have multiple triggers)."""

    return tuple(rule for rule in TRANSITIONS if rule.source is source and rule.target is target)


def is_transition_allowed(source: EffectState | None, target: EffectState) -> bool:
    """Return whether the state pair appears in the normative transition table."""

    return bool(rules_for(source, target))


def assert_transition_allowed(
    source: EffectState | None,
    target: EffectState,
    *,
    transition_id: str | None = None,
) -> TransitionRule:
    """Validate a transition and return its rule; perform no I/O or state mutation."""

    candidates = rules_for(source, target)
    if transition_id is not None:
        candidates = tuple(rule for rule in candidates if rule.transition_id == transition_id)
    if not candidates:
        source_name = "∅" if source is None else source.value
        raise InvalidTransition(f"Illegal effect transition: {source_name} -> {target.value}")
    return candidates[0]


def legal_targets(source: EffectState | None) -> frozenset[EffectState]:
    """Return the set of legal next states from ``source``."""

    return frozenset(rule.target for rule in TRANSITIONS if rule.source is source)


def transition(
    source: EffectState | None,
    target: EffectState,
    *,
    transition_id: str | None = None,
) -> EffectState:
    """Validate and return the target state without mutating external state."""

    assert_transition_allowed(source, target, transition_id=transition_id)
    return target
