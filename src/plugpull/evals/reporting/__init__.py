"""Evaluation report persistence and comparison."""

from plugpull.evals.reporting.comparison import RunComparison, compare_runs
from plugpull.evals.reporting.json import read_json_report, write_json_report

__all__ = ["RunComparison", "compare_runs", "read_json_report", "write_json_report"]
