from __future__ import annotations

import os
from pathlib import Path

import pytest

from plugpull.harness.postgres_multi_instance_v9 import (
    PostgresMultiInstanceV9Config,
    run_benchmark,
)


@pytest.mark.integration
def test_independent_runtime_instances_coordinate_through_shared_postgres_schema(
    tmp_path: Path,
) -> None:
    dsn = os.environ.get("PLUGPULL_TEST_POSTGRES_DSN", "").strip()
    oracle_url = os.environ.get("PLUGPULL_ORACLE_URL", "").strip()
    if not dsn or not oracle_url:
        pytest.skip(
            "set PLUGPULL_TEST_POSTGRES_DSN and PLUGPULL_ORACLE_URL "
            "to run PostgreSQL multi-instance V9 integration"
        )
    config = PostgresMultiInstanceV9Config(
        postgres_dsn=dsn,
        oracle_url=oracle_url,
        work_dir=tmp_path,
        instances=(2,),
        repetitions=1,
        seed=20261230,
        lease_ttl_seconds=1.0,
        reconcile_ttl_seconds=3.0,
        process_timeout_seconds=30.0,
    )
    report = run_benchmark(config)
    assert report["passed"] is True
    assert report["scenario_count"] == 2
    assert report["failed_scenarios"] == 0
