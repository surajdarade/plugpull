"""Concurrent workflow workers for the effect-dispatch reliability benchmark."""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from plugpull.core.state_machine import EffectState
from plugpull.core.types import ContractClass, PolicyDecision, PolicyDecisionKind
from plugpull.integrations import ManagedTool
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage


def _request_json(
    method: str,
    url: str,
    *,
    payload: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: float,
) -> dict[str, Any]:
    body = None if payload is None else json.dumps(payload, sort_keys=True).encode("utf-8")
    request_headers = dict(headers or {})
    if body is not None:
        request_headers["Content-Type"] = "application/json"
    request = Request(url, data=body, headers=request_headers, method=method)
    try:
        response = urlopen(request, timeout=timeout)
    except (HTTPError, URLError, OSError) as exc:
        raise RuntimeError(f"Oracle request failed: {type(exc).__name__}") from exc
    with response:
        decoded = json.loads(response.read())
    if not isinstance(decoded, dict):
        raise RuntimeError("Oracle returned a non-object JSON response")
    return decoded


def _provider_action(
    endpoint: str,
    *,
    payload: dict[str, Any],
    idempotency_key: str,
    worker_id: str,
    seed: int,
    oracle_url: str,
    timeout: float,
) -> dict[str, Any]:
    request = Request(
        f"{oracle_url.rstrip('/')}/{endpoint}",
        data=json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Idempotency-Key": idempotency_key,
            "X-PP-Agent-Framework": "framework-neutral-concurrency-worker",
            "X-PP-Worker-ID": worker_id,
            "X-PP-Seed": str(seed),
        },
        method="POST",
    )
    try:
        response = urlopen(request, timeout=timeout)
    except (HTTPError, URLError, OSError) as exc:
        raise RuntimeError(f"Oracle provider request failed: {type(exc).__name__}") from exc
    with response:
        decoded = json.loads(response.read())
        status = int(response.status)
    if not 200 <= status < 300 or not isinstance(decoded, dict):
        raise RuntimeError(f"Oracle provider returned HTTP {status}")
    result = decoded.get("result")
    if not isinstance(result, dict):
        raise RuntimeError("Oracle provider response omitted its result object")
    return result


def _provider_reference(value: Any) -> str | None:
    """Extract a valid string provider reference from a provider response."""

    if not isinstance(value, dict):
        return None

    reference = value.get("provider_effect_id")
    return reference if isinstance(reference, str) else None


def _run_step(
    *,
    runtime: EffectRuntime,
    step_name: str,
    tool_name: str,
    scope_path: str,
    endpoint: str,
    run_id: str,
    effect_key: str,
    arguments: dict[str, Any],
    worker_id: str,
    oracle_url: str,
    seed: int,
    http_timeout: float,
    step_timeout: float,
) -> dict[str, Any]:
    def provider_call(_arguments: Any, context: Any) -> dict[str, Any]:
        payload = dict(arguments)
        payload["logical_id"] = context.logical_id
        return _provider_action(
            endpoint,
            payload=payload,
            idempotency_key=context.idempotency_key,
            worker_id=worker_id,
            seed=seed,
            oracle_url=oracle_url,
            timeout=http_timeout,
        )

    def provider_lookup(context: Any) -> dict[str, Any]:
        from urllib.parse import urlencode

        query = urlencode({"logical_id": context.logical_id})
        return _request_json(
            "GET",
            f"{oracle_url.rstrip('/')}/lookup?{query}",
            timeout=http_timeout,
        )

    managed = ManagedTool(
        runtime,
        name=tool_name,
        version="1",
        scope_path=scope_path,
        contract_class=ContractClass.LOOKUP_RECONCILABLE,
        provider_call=provider_call,
        provider_lookup=provider_lookup,
        provider_reference=_provider_reference,
    )
    policy = PolicyDecision(
        PolicyDecisionKind.ALLOW,
        "concurrent-effect-dispatch-v1",
    )
    deadline = time.monotonic() + step_timeout
    suppressed_attempts = 0
    invocation_count = 0
    while time.monotonic() < deadline:
        invocation_count += 1
        result = managed.execute(
            run_id=run_id,
            effect_key=effect_key,
            arguments=arguments,
            policy=policy,
        )
        if result.effect.state is EffectState.COMMITTED:
            return {
                "step": step_name,
                "state": result.effect.state.value,
                "executed_by_this_worker": result.executed,
                "suppressed_attempts": suppressed_attempts,
                "invocations": invocation_count,
                "reason": result.reason,
            }
        if result.effect.state not in {EffectState.INTENDED, EffectState.EXECUTING}:
            raise RuntimeError(
                f"{step_name} entered unexpected state {result.effect.state.value}: "
                f"{result.reason or 'no reason supplied'}"
            )
        suppressed_attempts += 1
        time.sleep(0.015)
    raise TimeoutError(f"Timed out waiting for concurrent {step_name} effect to commit")


def main() -> int:
    parser = argparse.ArgumentParser(description="Run one concurrent PlugPull workflow worker")
    parser.add_argument("--runtime-db-path", type=Path, required=True)
    parser.add_argument("--oracle-url", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--order-id", required=True)
    parser.add_argument("--amount", type=float, required=True)
    parser.add_argument("--worker-id", required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--ready-file", type=Path, required=True)
    parser.add_argument("--release-file", type=Path, required=True)
    parser.add_argument("--http-timeout", type=float, default=30.0)
    parser.add_argument("--step-timeout", type=float, default=30.0)
    args = parser.parse_args()

    ready_file = args.ready_file
    ready_file.parent.mkdir(parents=True, exist_ok=True)
    ready_file.write_text(str(os.getpid()), encoding="utf-8")
    release_deadline = time.monotonic() + args.step_timeout
    while not args.release_file.exists():
        if time.monotonic() >= release_deadline:
            raise TimeoutError("Timed out waiting for the benchmark release gate")
        time.sleep(0.005)

    storage = SQLiteStorage(args.runtime_db_path, settle_window_seconds=0.0)
    runtime = EffectRuntime(
        storage,
        worker_id=args.worker_id,
        lease_ttl=max(args.step_timeout, args.http_timeout + 1.0),
    )
    refund = _run_step(
        runtime=runtime,
        step_name="refund",
        tool_name="payments.refund",
        scope_path="workflow/payments",
        endpoint="refunds",
        run_id=args.run_id,
        effect_key=f"order:{args.order_id}:refund",
        arguments={"order_id": args.order_id, "amount": args.amount, "currency": "USD"},
        worker_id=args.worker_id,
        oracle_url=args.oracle_url,
        seed=args.seed,
        http_timeout=args.http_timeout,
        step_timeout=args.step_timeout,
    )
    receipt = _run_step(
        runtime=runtime,
        step_name="receipt",
        tool_name="notifications.send_receipt",
        scope_path="workflow/notifications",
        endpoint="emails",
        run_id=args.run_id,
        effect_key=f"order:{args.order_id}:receipt",
        arguments={
            "order_id": args.order_id,
            "to": "benchmark-customer@example.invalid",
            "subject": "Refund receipt",
            "body": f"Refund processed for order {args.order_id}.",
        },
        worker_id=args.worker_id,
        oracle_url=args.oracle_url,
        seed=args.seed,
        http_timeout=args.http_timeout,
        step_timeout=args.step_timeout,
    )
    print(
        json.dumps(
            {
                "status": "completed",
                "worker_id": args.worker_id,
                "run_id": args.run_id,
                "steps": [refund, receipt],
            },
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
