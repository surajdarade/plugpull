"""Run PlugPull's crash comparison or crash-point reconciliation matrix."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Literal

from plugpull.harness.adaptive_architecture import (
    AdaptiveSQLiteBenchmarkConfig,
    run_adaptive_sqlite_benchmark,
)
from plugpull.harness.agent_reliability import (
    AgentReliabilityBenchmarkConfig,
    parse_agent_frameworks,
    run_agent_reliability_benchmark,
)
from plugpull.harness.agent_session_reliability import (
    AgentSessionReliabilityBenchmarkConfig,
    run_agent_session_reliability_benchmark,
)
from plugpull.harness.benchmark import (
    ReliabilityBenchmarkConfig,
    run_reliability_benchmark,
)
from plugpull.harness.concurrency_reliability import (
    ConcurrentEffectBenchmarkConfig,
    parse_worker_counts,
    run_concurrent_effect_benchmark,
)
from plugpull.harness.concurrent_crash_recovery import (
    ConcurrentCrashRecoveryBenchmarkConfig,
    run_concurrent_crash_recovery_benchmark,
)
from plugpull.harness.controller import HarnessConfig, run_crash_comparison
from plugpull.harness.matrix import FaultMatrixConfig, run_fault_matrix
from plugpull.harness.multi_crash_exploration import (
    MultiCrashExplorationConfig,
    run_multi_crash_exploration,
)
from plugpull.harness.scaling import (
    ScalabilityBenchmarkConfig,
    parse_concurrency_levels,
    run_scalability_benchmark,
)
from plugpull.harness.sqlite_architecture import (
    SQLiteArchitectureBenchmarkConfig,
    parse_strategy_values,
    run_sqlite_architecture_benchmark,
)
from plugpull.harness.unified_matrix import (
    UnifiedReliabilityMatrixConfig,
    run_unified_reliability_matrix,
)


def main() -> int:
    parser = argparse.ArgumentParser(description="Run PlugPull crash and recovery experiments")
    parser.add_argument("--oracle-url", default="http://127.0.0.1:8765")
    parser.add_argument("--work-dir", type=Path, default=Path("plugpull-runs"))
    parser.add_argument("--lease-ttl", type=float, default=0.5)
    parser.add_argument("--process-timeout", type=float, default=20.0)
    parser.add_argument("--http-timeout", type=float, default=30.0)

    modes = parser.add_mutually_exclusive_group()
    modes.add_argument(
        "--fault-matrix",
        action="store_true",
        help="run the v3 crash-point and provider-reconciliation matrix",
    )
    modes.add_argument(
        "--benchmark",
        action="store_true",
        help="repeat the v3 matrix and produce a reliability benchmark report",
    )
    modes.add_argument(
        "--scale-benchmark",
        action="store_true",
        help="measure steady-state latency, concurrency, and SQLite contention",
    )
    modes.add_argument(
        "--sqlite-architecture-benchmark",
        action="store_true",
        help="compare SQLite connection reuse and writer-coordination architectures",
    )
    modes.add_argument(
        "--adaptive-sqlite-benchmark",
        action="store_true",
        help="benchmark workload-aware SQLite architecture selection",
    )
    modes.add_argument(
        "--agent-reliability-benchmark",
        action="store_true",
        help="run real framework tool workflows with process crash and recovery",
    )
    modes.add_argument(
        "--agent-session-reliability-benchmark",
        action="store_true",
        help="crash and resume LangGraph checkpoints, OpenAI sessions, and MCP connections",
    )
    modes.add_argument(
        "--concurrent-effect-benchmark",
        action="store_true",
        help="race concurrent workers on the same multi-step business effects",
    )
    modes.add_argument(
        "--concurrent-crash-recovery-benchmark",
        action="store_true",
        help="crash the winning concurrent worker after refund commit and reconcile",
    )
    modes.add_argument(
        "--multi-step-crash-recovery-benchmark",
        action="store_true",
        help="crash after receipt commit while preserving the previously committed refund",
    )
    modes.add_argument(
        "--unified-reliability-matrix",
        action="store_true",
        help=(
            "run the crash-point, concurrent-dispatch, refund-crash, and "
            "receipt-crash suites as one aggregate reliability matrix"
        ),
    )
    modes.add_argument(
        "--multi-crash-exploration",
        action="store_true",
        help=(
            "explore seeded two-crash workflow schedules with failure shrinking "
            "and deterministic replay"
        ),
    )

    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--samples", type=int, default=20)
    parser.add_argument("--warmup-samples", type=int, default=2)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--concurrency-levels", default="1,10,50,100")
    parser.add_argument("--operations-per-worker", type=int, default=5)
    parser.add_argument("--warmup-operations-per-worker", type=int, default=1)
    parser.add_argument("--startup-samples", type=int, default=5)
    parser.add_argument("--sqlite-busy-timeout-ms", type=int, default=30000)
    parser.add_argument(
        "--sqlite-connection-modes",
        default="ephemeral,thread_local",
    )
    parser.add_argument(
        "--sqlite-writer-coordinations",
        default="sqlite_native,process_gate,dedicated_queue",
    )
    parser.add_argument("--sqlite-writer-queue-capacity", type=int, default=128)
    parser.add_argument(
        "--sqlite-writer-queue-admission-timeout",
        type=float,
        default=30.0,
    )
    parser.add_argument(
        "--agent-frameworks",
        default="langgraph,openai-agents,mcp",
        help="frameworks for agent reliability benchmarks (comma-separated)",
    )
    parser.add_argument(
        "--agent-worker-counts",
        default="2,4,8",
        help="process counts for the concurrent effect benchmark (comma-separated)",
    )
    parser.add_argument("--provider-delay-seconds", type=float, default=0.2)
    parser.add_argument("--concurrent-crash-lease-ttl", type=float, default=1.5)
    parser.add_argument("--concurrent-crash-provider-start-delay", type=float, default=0.4)
    parser.add_argument("--agent-process-timeout", type=float, default=120.0)
    parser.add_argument("--agent-http-timeout", type=float, default=30.0)
    parser.add_argument("--agent-step-timeout", type=float, default=45.0)
    parser.add_argument("--exploration-trials", type=int, default=6)
    parser.add_argument("--exploration-worker-counts", default="3,5,9")
    parser.add_argument("--replay-schedule", type=Path, default=None)
    parser.add_argument(
        "--no-shrink",
        action="store_true",
        help="do not automatically minimize a repeatedly failing exploration schedule",
    )
    parser.add_argument("--adaptive-queue-threshold", type=int, default=10)
    parser.add_argument(
        "--adaptive-queue-capacity-per-worker",
        type=int,
        default=2,
    )
    parser.add_argument("--adaptive-min-queue-capacity", type=int, default=16)
    parser.add_argument("--adaptive-max-queue-capacity", type=int, default=256)
    parser.add_argument(
        "--adaptive-queue-admission-timeout",
        type=float,
        default=30.0,
    )
    parser.add_argument(
        "--sqlite-writer-coordination",
        choices=("sqlite_native", "dedicated_queue"),
        default="sqlite_native",
        help="writer strategy for the fault matrix worker processes",
    )

    args = parser.parse_args()

    if args.multi_crash_exploration:
        try:
            worker_counts = parse_worker_counts(args.exploration_worker_counts)
        except ValueError as exc:
            parser.error(str(exc))
        if any(worker_count < 3 for worker_count in worker_counts):
            parser.error("multi-crash exploration requires at least 3 workers per schedule")
        trials = 1 if args.replay_schedule is not None else args.exploration_trials
        report = run_multi_crash_exploration(
            MultiCrashExplorationConfig(
                oracle_url=args.oracle_url,
                work_dir=args.work_dir,
                seed=20261240 if args.seed is None else args.seed,
                trials=trials,
                concurrency_levels=worker_counts,
                process_timeout_seconds=args.agent_process_timeout,
                http_timeout_seconds=args.agent_http_timeout,
                step_timeout_seconds=args.agent_step_timeout,
                shrink_failures=not args.no_shrink,
                replay_schedule_path=args.replay_schedule,
            )
        )
        print(json.dumps(report, indent=2, sort_keys=True))
        return 0 if report["passed"] else 1

    if args.unified_reliability_matrix:
        try:
            worker_counts = parse_worker_counts(args.agent_worker_counts)
        except ValueError as exc:
            parser.error(str(exc))

        unified_report = run_unified_reliability_matrix(
            UnifiedReliabilityMatrixConfig(
                oracle_url=args.oracle_url,
                work_dir=args.work_dir,
                concurrency_levels=worker_counts,
                seed=20261233 if args.seed is None else args.seed,
                lease_ttl_seconds=args.lease_ttl,
                process_timeout_seconds=args.process_timeout,
                http_timeout_seconds=args.http_timeout,
                provider_delay_seconds=args.provider_delay_seconds,
                crash_lease_ttl_seconds=args.concurrent_crash_lease_ttl,
                crash_provider_start_delay_seconds=(args.concurrent_crash_provider_start_delay),
                agent_process_timeout_seconds=args.agent_process_timeout,
                agent_http_timeout_seconds=args.agent_http_timeout,
                agent_step_timeout_seconds=args.agent_step_timeout,
                storage_writer_coordination=args.sqlite_writer_coordination,
            )
        )
        print(json.dumps(unified_report, indent=2, sort_keys=True))
        return 0 if unified_report["passed"] else 1

    if args.concurrent_crash_recovery_benchmark or args.multi_step_crash_recovery_benchmark:
        try:
            worker_counts = parse_worker_counts(args.agent_worker_counts)
        except ValueError as exc:
            parser.error(str(exc))

        crash_step: Literal["refund", "receipt"] = (
            "receipt" if args.multi_step_crash_recovery_benchmark else "refund"
        )
        default_seed = 20261232 if crash_step == "receipt" else 20261231

        crash_report = run_concurrent_crash_recovery_benchmark(
            ConcurrentCrashRecoveryBenchmarkConfig(
                oracle_url=args.oracle_url,
                work_dir=args.work_dir,
                concurrency_levels=worker_counts,
                seed=default_seed if args.seed is None else args.seed,
                lease_ttl_seconds=args.concurrent_crash_lease_ttl,
                provider_start_delay_seconds=args.concurrent_crash_provider_start_delay,
                process_timeout_seconds=args.agent_process_timeout,
                http_timeout_seconds=args.agent_http_timeout,
                step_timeout_seconds=args.agent_step_timeout,
                crash_step=crash_step,
            )
        )
        print(json.dumps(crash_report, indent=2, sort_keys=True))
        return 0 if crash_report["passed"] else 1

    if args.concurrent_effect_benchmark:
        try:
            worker_counts = parse_worker_counts(args.agent_worker_counts)
        except ValueError as exc:
            parser.error(str(exc))

        concurrency_report = run_concurrent_effect_benchmark(
            ConcurrentEffectBenchmarkConfig(
                oracle_url=args.oracle_url,
                work_dir=args.work_dir,
                concurrency_levels=worker_counts,
                seed=20261230 if args.seed is None else args.seed,
                provider_delay_seconds=args.provider_delay_seconds,
                process_timeout_seconds=args.agent_process_timeout,
                http_timeout_seconds=args.agent_http_timeout,
                step_timeout_seconds=args.agent_step_timeout,
            )
        )
        print(json.dumps(concurrency_report, indent=2, sort_keys=True))
        return 0 if concurrency_report["passed"] else 1

    if args.agent_session_reliability_benchmark:
        try:
            frameworks = parse_agent_frameworks(args.agent_frameworks)
        except ValueError as exc:
            parser.error(str(exc))

        session_report = run_agent_session_reliability_benchmark(
            AgentSessionReliabilityBenchmarkConfig(
                oracle_url=args.oracle_url,
                work_dir=args.work_dir,
                frameworks=frameworks,
                seed=20261229 if args.seed is None else args.seed,
                lease_ttl_seconds=args.lease_ttl,
                process_timeout_seconds=args.process_timeout,
                http_timeout_seconds=args.http_timeout,
            )
        )
        print(json.dumps(session_report, indent=2, sort_keys=True))
        return 0 if session_report["passed"] else 1

    if args.agent_reliability_benchmark:
        try:
            frameworks = parse_agent_frameworks(args.agent_frameworks)
        except ValueError as exc:
            parser.error(str(exc))

        agent_report = run_agent_reliability_benchmark(
            AgentReliabilityBenchmarkConfig(
                oracle_url=args.oracle_url,
                work_dir=args.work_dir,
                frameworks=frameworks,
                seed=20261228 if args.seed is None else args.seed,
                lease_ttl_seconds=args.lease_ttl,
                process_timeout_seconds=args.process_timeout,
                http_timeout_seconds=args.http_timeout,
            )
        )
        print(json.dumps(agent_report, indent=2, sort_keys=True))
        return 0 if agent_report["passed"] else 1

    if args.adaptive_sqlite_benchmark:
        try:
            concurrency_levels = parse_concurrency_levels(args.concurrency_levels)
        except ValueError as exc:
            parser.error(str(exc))

        adaptive_report = run_adaptive_sqlite_benchmark(
            AdaptiveSQLiteBenchmarkConfig(
                oracle_url=args.oracle_url,
                work_dir=args.work_dir,
                concurrency_levels=concurrency_levels,
                operations_per_worker=args.operations_per_worker,
                warmup_operations_per_worker=args.warmup_operations_per_worker,
                startup_samples=args.startup_samples,
                sqlite_busy_timeout_ms=args.sqlite_busy_timeout_ms,
                seed=20261228 if args.seed is None else args.seed,
                lease_ttl_seconds=args.lease_ttl,
                http_timeout_seconds=args.http_timeout,
                dedicated_queue_min_concurrency=args.adaptive_queue_threshold,
                queue_capacity_per_worker=args.adaptive_queue_capacity_per_worker,
                minimum_queue_capacity=args.adaptive_min_queue_capacity,
                maximum_queue_capacity=args.adaptive_max_queue_capacity,
                queue_admission_timeout_seconds=(args.adaptive_queue_admission_timeout),
            )
        )
        print(json.dumps(adaptive_report, indent=2, sort_keys=True))
        return 0 if adaptive_report["passed"] else 1

    if args.sqlite_architecture_benchmark:
        try:
            concurrency_levels = parse_concurrency_levels(args.concurrency_levels)
            connection_modes = parse_strategy_values(
                args.sqlite_connection_modes,
                allowed={"ephemeral", "thread_local"},
                name="sqlite connection modes",
            )
            writer_coordination_modes = parse_strategy_values(
                args.sqlite_writer_coordinations,
                allowed={
                    "sqlite_native",
                    "process_gate",
                    "dedicated_queue",
                },
                name="sqlite writer coordinations",
            )
        except ValueError as exc:
            parser.error(str(exc))

        architecture_report = run_sqlite_architecture_benchmark(
            SQLiteArchitectureBenchmarkConfig(
                oracle_url=args.oracle_url,
                work_dir=args.work_dir,
                concurrency_levels=concurrency_levels,
                operations_per_worker=args.operations_per_worker,
                warmup_operations_per_worker=args.warmup_operations_per_worker,
                startup_samples=args.startup_samples,
                connection_modes=connection_modes,  # type: ignore[arg-type]
                writer_coordination_modes=writer_coordination_modes,  # type: ignore[arg-type]
                writer_queue_capacity=args.sqlite_writer_queue_capacity,
                writer_queue_admission_timeout_seconds=(args.sqlite_writer_queue_admission_timeout),
                sqlite_busy_timeout_ms=args.sqlite_busy_timeout_ms,
                seed=20261228 if args.seed is None else args.seed,
                lease_ttl_seconds=args.lease_ttl,
                http_timeout_seconds=args.http_timeout,
            )
        )
        print(json.dumps(architecture_report, indent=2, sort_keys=True))
        return 0 if architecture_report["passed"] else 1

    if args.scale_benchmark:
        try:
            concurrency_levels = parse_concurrency_levels(args.concurrency_levels)
        except ValueError as exc:
            parser.error(str(exc))

        scale_report = run_scalability_benchmark(
            ScalabilityBenchmarkConfig(
                oracle_url=args.oracle_url,
                work_dir=args.work_dir,
                concurrency_levels=concurrency_levels,
                operations_per_worker=args.operations_per_worker,
                warmup_operations_per_worker=args.warmup_operations_per_worker,
                startup_samples=args.startup_samples,
                seed=args.seed,
                sqlite_busy_timeout_ms=args.sqlite_busy_timeout_ms,
                lease_ttl_seconds=args.lease_ttl,
                http_timeout_seconds=args.http_timeout,
            )
        )
        print(json.dumps(scale_report, indent=2, sort_keys=True))
        return 0 if scale_report["passed"] else 1

    if args.benchmark:
        benchmark_report = run_reliability_benchmark(
            ReliabilityBenchmarkConfig(
                oracle_url=args.oracle_url,
                work_dir=args.work_dir,
                repetitions=args.repetitions,
                normal_path_samples=args.samples,
                warmup_samples=args.warmup_samples,
                seed=20261226 if args.seed is None else args.seed,
                lease_ttl_seconds=args.lease_ttl,
                process_timeout_seconds=args.process_timeout,
            )
        )
        print(json.dumps(benchmark_report, indent=2, sort_keys=True))
        return 0 if benchmark_report["passed"] else 1

    if args.fault_matrix:
        matrix_report = run_fault_matrix(
            FaultMatrixConfig(
                oracle_url=args.oracle_url,
                work_dir=args.work_dir,
                lease_ttl_seconds=args.lease_ttl,
                process_timeout_seconds=args.process_timeout,
                http_timeout_seconds=args.http_timeout,
                seed=args.seed,
                storage_writer_coordination=args.sqlite_writer_coordination,
            )
        )
        print(
            json.dumps(
                matrix_report.to_dict(),
                indent=2,
                sort_keys=True,
            )
        )
        return 0 if matrix_report.passed else 1

    comparison_report = run_crash_comparison(
        HarnessConfig(
            oracle_url=args.oracle_url,
            work_dir=args.work_dir,
            lease_ttl_seconds=args.lease_ttl,
            process_timeout_seconds=args.process_timeout,
        )
    )
    print(
        json.dumps(
            comparison_report.to_dict(),
            indent=2,
            sort_keys=True,
        )
    )
    return 0 if comparison_report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
