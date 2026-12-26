"""Run PlugPull's crash comparison or crash-point reconciliation matrix."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from plugpull.harness.controller import HarnessConfig, run_crash_comparison
from plugpull.harness.matrix import FaultMatrixConfig, run_fault_matrix


def main() -> int:
    parser = argparse.ArgumentParser(description="Run PlugPull crash and recovery experiments")
    parser.add_argument("--oracle-url", default="http://127.0.0.1:8765")
    parser.add_argument("--work-dir", type=Path, default=Path("plugpull-runs"))
    parser.add_argument("--lease-ttl", type=float, default=0.5)
    parser.add_argument("--process-timeout", type=float, default=20.0)
    parser.add_argument(
        "--fault-matrix",
        action="store_true",
        help="run the v3 crash-point and provider-reconciliation matrix",
    )
    args = parser.parse_args()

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
