"""Run PlugPull's crash comparison or crash-point reconciliation matrix."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from plugpull.harness.benchmark import (
    ReliabilityBenchmarkConfig,
    run_reliability_benchmark,
)
from plugpull.harness.controller import HarnessConfig, run_crash_comparison
from plugpull.harness.matrix import FaultMatrixConfig, run_fault_matrix


def main() -> int:
    parser = argparse.ArgumentParser(description="Run PlugPull crash and recovery experiments")
    parser.add_argument("--oracle-url", default="http://127.0.0.1:8765")
    parser.add_argument("--work-dir", type=Path, default=Path("plugpull-runs"))
    parser.add_argument("--lease-ttl", type=float, default=0.5)
    parser.add_argument("--process-timeout", type=float, default=20.0)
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
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--samples", type=int, default=20)
    parser.add_argument("--warmup-samples", type=int, default=2)
    parser.add_argument("--seed", type=int, default=20261226)
    args = parser.parse_args()

    if args.benchmark:
        report = run_reliability_benchmark(
            ReliabilityBenchmarkConfig(
                oracle_url=args.oracle_url,
                work_dir=args.work_dir,
                repetitions=args.repetitions,
                normal_path_samples=args.samples,
                warmup_samples=args.warmup_samples,
                seed=args.seed,
                lease_ttl_seconds=args.lease_ttl,
                process_timeout_seconds=args.process_timeout,
            )
        )
        print(json.dumps(report, indent=2, sort_keys=True))
        return 0 if report["passed"] else 1

    if args.fault_matrix:
        matrix_report = run_fault_matrix(
            FaultMatrixConfig(
                oracle_url=args.oracle_url,
                work_dir=args.work_dir,
                lease_ttl_seconds=args.lease_ttl,
                process_timeout_seconds=args.process_timeout,
            )
        )
        report_dict = matrix_report.to_dict()
        passed = matrix_report.passed
    else:
        comparison_report = run_crash_comparison(
            HarnessConfig(
                oracle_url=args.oracle_url,
                work_dir=args.work_dir,
                lease_ttl_seconds=args.lease_ttl,
                process_timeout_seconds=args.process_timeout,
            )
        )
        report_dict = comparison_report.to_dict()
        passed = comparison_report.passed

    print(json.dumps(report_dict, indent=2, sort_keys=True))
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
