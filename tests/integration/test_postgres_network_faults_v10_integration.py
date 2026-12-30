from __future__ import annotations

import os
from pathlib import Path

import pytest

from plugpull.harness.postgres_network_faults_v10 import (
    PostgresNetworkFaultsV10Config,
    run_benchmark,
)


@pytest.mark.integration
def test_postgres_network_faults_reconnect_and_reconcile_after_outage(tmp_path: Path) -> None:
    dsn = os.environ.get("PLUGPULL_TEST_POSTGRES_DSN", "").strip()
    oracle_url = os.environ.get("PLUGPULL_ORACLE_URL", "").strip()
    if not dsn or not oracle_url:
        pytest.skip(
            "set PLUGPULL_TEST_POSTGRES_DSN and PLUGPULL_ORACLE_URL "
            "to run PostgreSQL network-fault V10 integration"
        )
    config = PostgresNetworkFaultsV10Config(
        postgres_dsn=dsn,
        oracle_url=oracle_url,
        work_dir=tmp_path,
        instances=(2,),
        repetitions=1,
        seed=20261230,
        lease_ttl_seconds=1.0,
        reconcile_ttl_seconds=3.0,
        process_timeout_seconds=35.0,
        probe_query_seconds=12.0,
    )
    report = run_benchmark(config)
    import json

    assert report["passed"] is True, json.dumps(
        report,
        indent=2,
        default=str,
    )
    assert report["scenario_count"] == 4
    assert report["failed_scenarios"] == 0
    assert report["oracle_config_restored"] is True
