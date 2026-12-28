"""Framework-neutral wrapper for durable side-effecting agent tools.

Framework adapters should translate their tool-call payload into ``ManagedTool.execute``
without moving persistence, fencing, or reconciliation logic into the framework layer.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, cast

from plugpull.core.state_machine import EffectState
from plugpull.core.types import (
    Claim,
    ClaimDenial,
    ContractClass,
    EffectRecord,
    EffectSpec,
    ExecutionOutcome,
    JSONValue,
    OutcomeKind,
    PolicyDecision,
)
from plugpull.runtime import EffectRuntime

ProviderCall = Callable[[Mapping[str, JSONValue], "ToolExecutionContext"], JSONValue]
ProviderLookup = Callable[["ToolExecutionContext"], Mapping[str, JSONValue]]
FailureClassifier = Callable[[Exception], OutcomeKind]
ArgumentsRedactor = Callable[[Mapping[str, JSONValue]], JSONValue | None]
ProviderReference = Callable[[JSONValue], str | None]
ResultRedactor = Callable[[JSONValue], JSONValue]


@dataclass(frozen=True, slots=True)
class ToolExecutionContext:
    """Stable identity and fenced-attempt metadata passed to a provider callable."""

    run_id: str
    logical_id: str
    effect_id: str
    effect_key: str
    idempotency_key: str
    tool_name: str
    contract_class: ContractClass
    fence: int
    attempt_no: int


@dataclass(frozen=True, slots=True)
class ToolExecutionResult:
    """Result of an attempted managed-tool invocation.

    ``executed`` is false when PlugPull refused to dispatch because the durable
    effect was no longer INTENDED or could not be claimed. The caller must not
    turn that result into a fresh provider call with a new effect key.
    """

    effect: EffectRecord
    executed: bool
    value: JSONValue | None = None
    context: ToolExecutionContext | None = None
    reason: str | None = None


class ToolInvocationError(RuntimeError):
    """Provider invocation failed; inspect ``effect`` before deciding what follows."""

    def __init__(
        self,
        message: str,
        *,
        effect: EffectRecord,
        cause: Exception,
    ) -> None:
        self.effect = effect
        self.cause = cause
        super().__init__(message)


class ManagedTool:
    """Execute one callable through PlugPull's durable effect lifecycle.

    This is a synchronous, framework-neutral integration primitive. A framework
    adapter owns argument conversion and result formatting; this class owns
    stable effect identity, intent persistence, execution claims, completion,
    and conservative handling of ambiguous provider outcomes.
    """

    def __init__(
        self,
        runtime: EffectRuntime,
        *,
        name: str,
        version: str,
        scope_path: str,
        contract_class: ContractClass,
        provider_call: ProviderCall,
        provider_lookup: ProviderLookup | None = None,
        failure_classifier: FailureClassifier | None = None,
        arguments_redactor: ArgumentsRedactor | None = None,
        result_redactor: ResultRedactor | None = None,
        provider_reference: ProviderReference | None = None,
    ) -> None:
        self._require_text(name, "name")
        self._require_text(version, "version")
        self._require_text(scope_path, "scope_path")
        if contract_class is ContractClass.READ_ONLY:
            raise ValueError("ManagedTool is for side-effecting tools, not READ_ONLY tools")
        if contract_class is ContractClass.LOOKUP_RECONCILABLE and provider_lookup is None:
            raise ValueError("LOOKUP_RECONCILABLE tools require provider_lookup")
        self.runtime = runtime
        self.name = name
        self.version = version
        self.scope_path = scope_path
        self.contract_class = contract_class
        self.provider_call = provider_call
        self.provider_lookup = provider_lookup
        self.failure_classifier = failure_classifier or self._ambiguous_by_default
        self.arguments_redactor = arguments_redactor
        self.result_redactor = result_redactor
        self.provider_reference = provider_reference

    def execute(
        self,
        *,
        run_id: str,
        effect_key: str,
        arguments: Mapping[str, JSONValue],
        policy: PolicyDecision,
        input_fingerprint: str | None = None,
    ) -> ToolExecutionResult:
        """Persist intent, claim it, invoke the provider once, and persist its outcome.

        The caller must supply a stable ``effect_key`` for the same logical action
        across agent retries/resumes. Ambiguous exceptions are never retried here.
        """

        self._require_text(run_id, "run_id")
        self._require_text(effect_key, "effect_key")
        canonical_arguments = self._canonical_json(dict(arguments))
        normalized_arguments = cast(dict[str, JSONValue], json.loads(canonical_arguments))
        args_fingerprint = hashlib.sha256(canonical_arguments.encode("utf-8")).hexdigest()
        durable_effect_key = self._durable_effect_key(run_id, effect_key)
        idempotency_key = "pp_" + hashlib.sha256(durable_effect_key.encode("utf-8")).hexdigest()
        key_material_hash = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
        redactor_arguments = cast(dict[str, JSONValue], json.loads(canonical_arguments))
        redacted_arguments = (
            self.arguments_redactor(redactor_arguments)
            if self.arguments_redactor is not None
            else None
        )
        if redacted_arguments is not None:
            self._canonical_json(redacted_arguments)

        spec = EffectSpec(
            effect_key=durable_effect_key,
            run_id=run_id,
            scope_path=self.scope_path,
            tool=self.name,
            tool_version=self.version,
            contract_class=self.contract_class,
            key_material_hash=key_material_hash,
            args_fingerprint=args_fingerprint,
            args_redacted=redacted_arguments,
        )
        prepared = self.runtime.prepare(spec, policy, input_fingerprint=input_fingerprint)
        if prepared.state is not EffectState.INTENDED:
            return ToolExecutionResult(
                effect=prepared,
                executed=False,
                reason=f"effect_not_intended:{prepared.state.value}",
            )

        claim = self.runtime.claim(prepared.effect_id)
        if isinstance(claim, ClaimDenial):
            return ToolExecutionResult(
                effect=prepared,
                executed=False,
                reason=claim.reason,
            )
        if not isinstance(claim, Claim):
            raise TypeError("Runtime returned an unsupported execution claim")

        context = ToolExecutionContext(
            run_id=run_id,
            logical_id=durable_effect_key,
            effect_id=prepared.effect_id,
            effect_key=durable_effect_key,
            idempotency_key=idempotency_key,
            tool_name=self.name,
            contract_class=self.contract_class,
            fence=claim.fence,
            attempt_no=claim.attempt_no,
        )

        try:
            value = self.provider_call(normalized_arguments, context)
            # Validate before marking the durable effect COMMITTED. If a provider
            # has committed but returned a non-JSON value, classify it as ambiguous.
            self._canonical_json(value)
            stored_value = self.result_redactor(value) if self.result_redactor else value
            self._canonical_json(stored_value)
            provider_ref = self.provider_reference(value) if self.provider_reference else None
            if provider_ref is not None:
                self._require_text(provider_ref, "provider_reference")
        except Exception as exc:
            raise self._record_provider_failure(prepared, context, exc) from exc

        completed = self.runtime.complete(
            prepared.effect_id,
            claim.fence,
            ExecutionOutcome(
                OutcomeKind.COMMITTED,
                result=stored_value,
                provider_ref=provider_ref,
            ),
        )
        if isinstance(completed, ClaimDenial):
            error = RuntimeError(
                f"Provider succeeded but durable completion was rejected: {completed.reason}"
            )
            raise ToolInvocationError(
                str(error),
                effect=prepared,
                cause=error,
            ) from error
        return ToolExecutionResult(
            effect=completed,
            executed=True,
            value=value,
            context=context,
        )

    def _record_provider_failure(
        self,
        prepared: EffectRecord,
        context: ToolExecutionContext,
        error: Exception,
    ) -> ToolInvocationError:
        try:
            failure_kind = self.failure_classifier(error)
        except Exception:
            # A broken classifier must never convert an ambiguous provider call
            # into a definite no-effect outcome.
            failure_kind = OutcomeKind.AMBIGUOUS
        if failure_kind not in {OutcomeKind.AMBIGUOUS, OutcomeKind.FAILED, OutcomeKind.RETRY}:
            failure_kind = OutcomeKind.AMBIGUOUS

        completed = self.runtime.complete(
            prepared.effect_id,
            context.fence,
            ExecutionOutcome(
                failure_kind,
                error_class=type(error).__name__,
                error_detail=f"Provider callable raised {type(error).__name__}",
            ),
        )
        if isinstance(completed, ClaimDenial):
            durable_effect = prepared
            reconciliation_note = f"; completion rejected: {completed.reason}"
        else:
            durable_effect = completed
            reconciliation_note = ""

        lookup_note = ""
        if failure_kind is OutcomeKind.AMBIGUOUS and self.provider_lookup is not None:
            try:
                observation = dict(self.provider_lookup(context))
            except Exception as lookup_error:
                observation = {"status": "LOOKUP_ERROR", "effects": []}
                lookup_note = f"; provider lookup raised {type(lookup_error).__name__}"
            try:
                reconciled = self.runtime.reconcile_lookup(
                    prepared.effect_id,
                    observation,
                    expected_logical_id=context.logical_id,
                )
            except Exception as reconcile_error:
                lookup_note += f"; reconciliation raised {type(reconcile_error).__name__}"
            else:
                if isinstance(reconciled, EffectRecord):
                    durable_effect = reconciled
                else:
                    lookup_note += f"; reconciliation rejected: {reconciled.reason}"

        message = (
            f"Managed tool {self.name!r} raised {type(error).__name__}; "
            f"durable effect state is {durable_effect.state.value}"
            f"{reconciliation_note}{lookup_note}. Do not blindly resubmit this effect."
        )
        return ToolInvocationError(message, effect=durable_effect, cause=error)

    def _durable_effect_key(self, run_id: str, effect_key: str) -> str:
        # JSON tuple encoding avoids delimiter ambiguity while preserving a useful
        # human-readable logical identity in the ledger.
        identity = self._canonical_json([run_id, self.scope_path, self.name, effect_key])
        return f"plugpull-tool-v1:{identity}"

    @staticmethod
    def _canonical_json(value: Any) -> str:
        try:
            return json.dumps(
                value,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            )
        except (TypeError, ValueError) as exc:
            raise ValueError("Managed tool arguments and results must be JSON-compatible") from exc

    @staticmethod
    def _require_text(value: str, field_name: str) -> None:
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{field_name} must be a non-empty string")

    @staticmethod
    def _ambiguous_by_default(_: Exception) -> OutcomeKind:
        return OutcomeKind.AMBIGUOUS
