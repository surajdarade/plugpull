"""Cross-framework crash-boundary recovery benchmark for real agent integrations.

V7 runs the same multi-step workflow through LangGraph, OpenAI Agents SDK, and
MCP, then kills the worker at two distinct acknowledgement boundaries:
provider commit before PlugPull completion, and PlugPull completion before the
framework receives the tool result.
"""

from __future__ import annotations

import argparse
import json
import platform
import sys
import time
import uuid
from pathlib import Path
from typing import Any

from plugpull.harness.agent_reliability import parse_agent_frameworks
from plugpull.harness.agent_session_reliability import (
    AgentSessionReliabilityBenchmarkConfig,
    _as_v1_config,
    _configure_oracle,
    _restore_oracle_config,
    _run_checkpoint_session_recovery,
)

CRASH_PHASES = (
    "provider_commit_before_local_completion",
    "managed_commit_before_framework_ack",
)


def run_agent_framework_recovery_v7(
    config: AgentSessionReliabilityBenchmarkConfig,
) -> dict[str, Any]:
    """Run every framework against both provider and framework-ack crash boundaries."""

    config.work_dir.mkdir(parents=True, exist_ok=True)
    execution_id = uuid.uuid4().hex
    previous_oracle_config = _configure_oracle(_as_v1_config(config))
    started_at = time.time()
    started = time.perf_counter()
    results: list[dict[str, Any]] = []
    oracle_config_restored = False
    try:
        for framework in config.frameworks:
            for crash_phase in CRASH_PHASES:
                case_id = f"{execution_id}-{framework}-{crash_phase}"
                try:
                    scenario = _run_checkpoint_session_recovery(
                        config,
                        framework,
                        case_id,
                        crash_phase=crash_phase,
                        verify_pre_recovery_ledger=True,
                    )
                except Exception as exc:  # isolate failures so all matrix cells are reported
                    scenario = {
                        "scenario": "checkpoint-session-recovery",
                        "passed": False,
                        "crash_phase": crash_phase,
                        "failure": f"{type(exc).__name__}: {exc}",
                    }
                results.append(
                    {
                        "framework": framework,
                        "crash_phase": crash_phase,
                        "passed": scenario.get("passed") is True,
                        "scenario_result": scenario,
                    }
                )
    finally:
        _restore_oracle_config(_as_v1_config(config), previous_oracle_config)
        oracle_config_restored = True

    duration = time.perf_counter() - started
    expected_cases = len(config.frameworks) * len(CRASH_PHASES)
    passed_cases = sum(item["passed"] for item in results)
    report: dict[str, Any] = {
        "schema_version": 1,
        "report_type": "plugpull_real_agent_cross_framework_recovery_v7",
        "passed": (
            len(results) == expected_cases
            and passed_cases == expected_cases
            and oracle_config_restored
        ),
        "seed": config.seed,
        "execution_id": execution_id,
        "frameworks": list(config.frameworks),
        "crash_phases": list(CRASH_PHASES),
        "scenario_count": len(results),
        "passed_scenarios": passed_cases,
        "failed_scenarios": len(results) - passed_cases,
        "started_at_unix": started_at,
        "duration_seconds": round(duration, 3),
        "python_version": sys.version.split()[0],
        "platform": platform.platform(),
        "oracle_url": config.oracle_url,
        "oracle_config_restored": oracle_config_restored,
        "results": results,
    }
    report_path = config.work_dir / "agent-framework-recovery-v7-report.json"
    report_path.write_text(
        json.dumps(report, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    report["report_path"] = str(report_path)
    return report


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run real-agent cross-framework crash-boundary recovery V7"
    )
    parser.add_argument("--oracle-url", default="http://127.0.0.1:8765")
    parser.add_argument("--work-dir", type=Path, default=Path("plugpull-runs/agent-recovery-v7"))
    parser.add_argument("--agent-frameworks", default="langgraph,openai-agents,mcp")
    parser.add_argument("--seed", type=int, default=20261230)
    parser.add_argument("--lease-ttl", type=float, default=0.35)
    parser.add_argument("--process-timeout", type=float, default=60.0)
    parser.add_argument("--http-timeout", type=float, default=30.0)
    parser.add_argument("--amount", type=float, default=42.0)
    args = parser.parse_args()
    try:
        frameworks = parse_agent_frameworks(args.agent_frameworks)
        config = AgentSessionReliabilityBenchmarkConfig(
            oracle_url=args.oracle_url,
            work_dir=args.work_dir,
            frameworks=frameworks,
            seed=args.seed,
            lease_ttl_seconds=args.lease_ttl,
            process_timeout_seconds=args.process_timeout,
            http_timeout_seconds=args.http_timeout,
            amount=args.amount,
        )
        report = run_agent_framework_recovery_v7(config)
    except (ValueError, RuntimeError) as exc:
        parser.error(str(exc))
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
