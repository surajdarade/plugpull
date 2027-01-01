"""Subprocess worker used by the crash harness.

The worker deliberately emits a crash-point event after the Oracle has committed
but returned its simulated lost-response marker. The parent controller then
terminates this process externally, so the runtime cannot run cleanup code.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from plugpull.core.state_machine import EffectState
from plugpull.core.types import (
    Claim,
    ClaimDenial,
    ContractClass,
    EffectSpec,
    ExecutionOutcome,
    OutcomeKind,
    PolicyDecision,
    PolicyDecisionKind,
)
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage


def _emit(event: str, **details: Any) -> None:
    print(json.dumps({"event": event, **details}, sort_keys=True), flush=True)


def _request_json(
    method: str,
    url: str,
    *,
    payload: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 10.0,
) -> tuple[int, dict[str, Any], dict[str, str]]:
    body = None if payload is None else json.dumps(payload, sort_keys=True).encode("utf-8")
    request_headers = dict(headers or {})
    if body is not None:
        request_headers["Content-Type"] = "application/json"
    request = Request(url, data=body, headers=request_headers, method=method)
    try:
        response = urlopen(request, timeout=timeout)
    except HTTPError as exc:
        response = exc
    with response:
        raw_body = response.read()
        decoded = json.loads(raw_body) if raw_body else {}
        if not isinstance(decoded, dict):
            raise RuntimeError("Oracle returned a non-object JSON response")
        return int(response.status), decoded, dict(response.headers.items())


def _payload(logical_id: str) -> dict[str, Any]:
    return {
        "logical_id": logical_id,
        "amount": 125.0,
        "currency": "USD",
        "reason": "PlugPull crash-recovery experiment",
    }


def _stable_keys(logical_id: str) -> tuple[str, str, str]:
    payload = _payload(logical_id)
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    key = f"plugpull:{logical_id}:refund:v1"
    fingerprint = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    key_hash = hashlib.sha256(key.encode("utf-8")).hexdigest()
    return key, fingerprint, key_hash


def _effect_spec(logical_id: str) -> EffectSpec:
    key, fingerprint, key_hash = _stable_keys(logical_id)
    return EffectSpec(
        effect_key=f"{logical_id}/refund",
        run_id=f"plugpull-run:{logical_id}",
        scope_path="root/refunds",
        tool="oracle.refunds.create",
        tool_version="1",
        contract_class=ContractClass.IDEMPOTENT_KEYED,
        key_material_hash=key_hash,
        args_fingerprint=fingerprint,
        args_redacted={"logical_id": logical_id, "amount": 125.0, "currency": "USD"},
    )


def _await_controller_kill() -> None:
    # The controller owns the process lifecycle and will kill this process after
    # consuming the flushed crash-point event. No graceful shutdown is intended.
    while True:
        time.sleep(1.0)


def _is_tcp_disconnect(error: BaseException) -> bool:
    current: BaseException = error
    while isinstance(current, URLError) and isinstance(current.reason, BaseException):
        current = current.reason
    if isinstance(current, (ConnectionResetError, ConnectionAbortedError, BrokenPipeError)):
        return True
    if isinstance(current, OSError):
        return current.errno in {54, 104, 10053, 10054, 10058} or getattr(
            current, "winerror", None
        ) in {10053, 10054, 10058}
    return current.__class__.__name__ == "RemoteDisconnected"


def _initial_request(
    *, mode: str, oracle_url: str, logical_id: str, database: Path, lease_ttl: float
) -> None:
    # The special header is consumed by the local TCP proxy and is never
    # forwarded to the Oracle. The worker must observe a real socket failure.
    headers = {"X-PP-Transport-Fault": "drop_response_after_commit"}
    storage: SQLiteStorage | None = None
    effect_id: str | None = None
    fence: int | None = None

    if mode == "protected":
        storage = SQLiteStorage(database, settle_window_seconds=0.25)
        storage.initialize()
        runtime = EffectRuntime(storage, worker_id="crash-harness-worker", lease_ttl=lease_ttl)
        spec = _effect_spec(logical_id)
        effect = runtime.prepare(
            spec,
            PolicyDecision(PolicyDecisionKind.ALLOW, "demo-policy-v1"),
            input_fingerprint=spec.args_fingerprint,
        )
        effect_id = effect.effect_id
        claim = runtime.claim(effect_id)
        if isinstance(claim, ClaimDenial):
            raise RuntimeError(f"Protected worker could not claim effect: {claim.reason}")
        if not isinstance(claim, Claim):
            raise AssertionError("Storage returned an unknown claim result")
        fence = claim.fence
        idempotency_key, _, _ = _stable_keys(logical_id)
        headers["Idempotency-Key"] = idempotency_key

    try:
        status, response, _ = _request_json(
            "POST",
            f"{oracle_url.rstrip('/')}/refunds",
            payload=_payload(logical_id),
            headers=headers,
        )
    except OSError as exc:
        if not _is_tcp_disconnect(exc):
            raise
        _emit(
            "crash_point",
            mode=mode,
            logical_id=logical_id,
            transport_outcome="tcp_connection_reset",
            local_effect_id=effect_id,
            local_fence=fence,
        )
        _await_controller_kill()
        return

    if storage is not None and effect_id is not None and fence is not None:
        storage.complete(
            effect_id,
            fence,
            ExecutionOutcome(
                OutcomeKind.AMBIGUOUS,
                error_class="UnexpectedProxyResponse",
                error_detail=f"Expected TCP reset; received HTTP {status}: {response}",
            ),
        )
    raise RuntimeError(
        "Expected a real TCP reset after the Oracle committed the effect; "
        f"the proxy returned HTTP {status} with body {response!r}"
    )


def _naive_retry(*, oracle_url: str, logical_id: str) -> None:
    status, response, _ = _request_json(
        "POST", f"{oracle_url.rstrip('/')}/refunds", payload=_payload(logical_id)
    )
    if not 200 <= status < 300:
        raise RuntimeError(f"Naive retry failed with HTTP {status}: {response}")
    _emit("completed", mode="naive", phase="retry", http_status=status, response=response)


def _protected_recover(
    *, oracle_url: str, logical_id: str, database: Path, lease_ttl: float
) -> None:
    storage = SQLiteStorage(database, settle_window_seconds=0.25)
    storage.initialize()
    runtime = EffectRuntime(
        storage, worker_id="crash-harness-restarted-worker", lease_ttl=lease_ttl
    )
    spec = _effect_spec(logical_id)
    current = runtime.prepare(
        spec,
        PolicyDecision(PolicyDecisionKind.ALLOW, "demo-policy-v1"),
        input_fingerprint=spec.args_fingerprint,
    )

    deadline = time.monotonic() + max(lease_ttl * 5, 1.0)
    while current.state is EffectState.EXECUTING and time.monotonic() < deadline:
        runtime.expire_stale_executions(limit=100)
        current = storage.record_intent(spec).effect
        if current.state is EffectState.EXECUTING:
            time.sleep(0.02)

    if current.state is EffectState.COMMITTED:
        _emit("completed", mode="protected", phase="recover", state=current.state.value)
        return
    if current.state is not EffectState.UNKNOWN:
        raise RuntimeError(
            f"Protected recovery expected UNKNOWN after lease expiry; got {current.state}"
        )

    query = urlencode({"logical_id": logical_id})
    status, lookup, _ = _request_json("GET", f"{oracle_url.rstrip('/')}/lookup?{query}")
    if status != 200:
        lookup = {"status": "HTTP_ERROR", "effects": [], "http_status": status}
    resolved = runtime.reconcile_lookup(
        current.effect_id,
        lookup,
        expected_logical_id=logical_id,
        reconcile_ttl=5.0,
    )
    if isinstance(resolved, ClaimDenial):
        raise RuntimeError(f"Reconciliation resolution was rejected: {resolved.reason}")
    _emit(
        "completed",
        mode="protected",
        phase="recover",
        state=resolved.state.value,
        local_effect_id=resolved.effect_id,
        resolution=("COMMITTED" if resolved.state is EffectState.COMMITTED else "NEEDS_HUMAN"),
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="PlugPull crash-harness child worker")
    parser.add_argument("--mode", choices=("naive", "protected"), required=True)
    parser.add_argument("--phase", choices=("initial", "recover"), required=True)
    parser.add_argument("--oracle-url", required=True)
    parser.add_argument("--logical-id", required=True)
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--lease-ttl", type=float, default=0.5)
    args = parser.parse_args(argv)

    if args.lease_ttl <= 0:
        parser.error("--lease-ttl must be positive")
    if args.mode == "naive" and args.phase == "initial":
        _initial_request(
            mode="naive",
            oracle_url=args.oracle_url,
            logical_id=args.logical_id,
            database=args.database,
            lease_ttl=args.lease_ttl,
        )
    elif args.mode == "naive":
        _naive_retry(oracle_url=args.oracle_url, logical_id=args.logical_id)
    elif args.phase == "initial":
        _initial_request(
            mode="protected",
            oracle_url=args.oracle_url,
            logical_id=args.logical_id,
            database=args.database,
            lease_ttl=args.lease_ttl,
        )
    else:
        _protected_recover(
            oracle_url=args.oracle_url,
            logical_id=args.logical_id,
            database=args.database,
            lease_ttl=args.lease_ttl,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
