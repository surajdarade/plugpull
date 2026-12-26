"""Backend-neutral domain types shared by the runtime and storage protocol."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import TypeAlias

from plugpull.core.state_machine import EffectState

JSONScalar: TypeAlias = str | int | float | bool | None
JSONValue: TypeAlias = JSONScalar | list["JSONValue"] | dict[str, "JSONValue"]


class RunStatus(StrEnum):
    ACTIVE = "ACTIVE"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    COMPENSATING = "COMPENSATING"
    CANCELLED = "CANCELLED"


class ContractClass(StrEnum):
    READ_ONLY = "READ_ONLY"
    IDEMPOTENT_KEYED = "IDEMPOTENT_KEYED"
    LOOKUP_RECONCILABLE = "LOOKUP_RECONCILABLE"
    BLIND = "BLIND"


class PolicyDecisionKind(StrEnum):
    ALLOW = "ALLOW"
    DENY = "DENY"
    REQUIRE_APPROVAL = "REQUIRE_APPROVAL"


class ApprovalStatus(StrEnum):
    PENDING = "PENDING"
    GRANTED = "GRANTED"
    DENIED = "DENIED"
    EXPIRED = "EXPIRED"


class OutcomeKind(StrEnum):
    COMMITTED = "COMMITTED"
    FAILED = "FAILED"
    RETRY = "RETRY"
    AMBIGUOUS = "AMBIGUOUS"


class ReconcileKind(StrEnum):
    COMMITTED = "COMMITTED"
    NOT_EXECUTED = "NOT_EXECUTED"
    FAILED = "FAILED"  # Explicit operator-only resolution; never automatic.
    STILL_UNKNOWN = "STILL_UNKNOWN"
    NEEDS_HUMAN = "NEEDS_HUMAN"


@dataclass(frozen=True, slots=True)
class RunRecord:
    run_id: str
    status: RunStatus
    input_fingerprint: str | None


@dataclass(frozen=True, slots=True)
class EffectSpec:
    effect_key: str
    run_id: str
    scope_path: str
    tool: str
    tool_version: str
    contract_class: ContractClass
    key_material_hash: str
    args_fingerprint: str
    args_redacted: JSONValue | None = None
    parent_effect_id: str | None = None


@dataclass(frozen=True, slots=True)
class EffectRecord:
    effect_id: str
    effect_key: str
    run_id: str
    state: EffectState
    version: int
    fence: int
    attempt_count: int


@dataclass(frozen=True, slots=True)
class BudgetRequest:
    budget_key: str
    amount: float
    window_start: float
    limit_amount: float


@dataclass(frozen=True, slots=True)
class RecordIntentResult:
    effect: EffectRecord
    created: bool


@dataclass(frozen=True, slots=True)
class PolicyDecision:
    decision: PolicyDecisionKind
    version: str
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class ApprovalRecord:
    approval_id: str
    effect_id: str
    args_fingerprint: str
    policy_version: str
    status: ApprovalStatus
    expires_at: float | None


@dataclass(frozen=True, slots=True)
class Claim:
    fence: int
    attempt_no: int


@dataclass(frozen=True, slots=True)
class ClaimDenial:
    reason: str


@dataclass(frozen=True, slots=True)
class ExecutionOutcome:
    kind: OutcomeKind
    result: JSONValue | None = None
    provider_ref: str | None = None
    not_before: float | None = None
    error_class: str | None = None
    error_detail: str | None = None


@dataclass(frozen=True, slots=True)
class ReconcileResolution:
    kind: ReconcileKind
    result: JSONValue | None = None
    provider_ref: str | None = None
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class IntegrityReport:
    ok: bool
    violations: tuple[str, ...]
