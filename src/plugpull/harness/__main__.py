"""Run the two-case PlugPull crash comparison against a local Effect Oracle."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from plugpull.harness.controller import HarnessConfig, run_crash_comparison


def main() -> int:
    parser = argparse.ArgumentParser(description="Run PlugPull's process-crash comparison")
    parser.add_argument("--oracle-url", default="http://127.0.0.1:8765")
    parser.add_argument("--work-dir", type=Path, default=Path("plugpull-runs"))
    parser.add_argument("--lease-ttl", type=float, default=0.5)
    parser.add_argument("--process-timeout", type=float, default=20.0)
    args = parser.parse_args()

    config = HarnessConfig(
        oracle_url=args.oracle_url,
        work_dir=args.work_dir,
        lease_ttl_seconds=args.lease_ttl,
        process_timeout_seconds=args.process_timeout,
    )
    report = run_crash_comparison(config)
    print(json.dumps(report.to_dict(), indent=2, sort_keys=True))
    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
