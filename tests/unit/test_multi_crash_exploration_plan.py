from __future__ import annotations

import importlib
import json
import sys
from pathlib import Path
from typing import Any

import pytest

from plugpull.harness.multi_crash_exploration import (
    MultiCrashExplorationConfig,
    MultiCrashSchedule,
    generate_schedules,
    shrink_candidates,
)


def test_schedule_generation_is_seed_deterministic_and_covers_worker_levels() -> None:
    first = generate_schedules(seed=20261240, trials=6, concurrency_levels=(3, 5, 9))
    second = generate_schedules(seed=20261240, trials=6, concurrency_levels=(3, 5, 9))

    assert first == second
    assert {schedule.worker_count for schedule in first} == {3, 5, 9}
    assert all(
        schedule.lease_ttl_seconds
        > max(
            schedule.refund_provider_delay_seconds,
            schedule.receipt_provider_delay_seconds,
        )
        + 0.2
        for schedule in first
    )
    assert all(schedule.schedule_id.startswith("seed-20261240-trial-") for schedule in first)


def test_schedule_serialization_round_trips_exactly(tmp_path: Path) -> None:
    schedule = generate_schedules(seed=7, trials=1, concurrency_levels=(3,))[0]
    path = schedule.write(tmp_path / "schedule.json")

    assert MultiCrashSchedule.from_file(path) == schedule
    raw = json.loads(path.read_text(encoding="utf-8"))
    assert raw["schema_version"] == 1


def test_schedule_rejects_two_worker_case_and_unsafe_lease_window() -> None:
    with pytest.raises(ValueError, match="between 3 and 64"):
        MultiCrashSchedule(
            schedule_id="bad",
            seed=1,
            trial_index=0,
            worker_count=2,
            lease_ttl_seconds=1.0,
            refund_provider_delay_seconds=0.2,
            receipt_provider_delay_seconds=0.2,
            competitor_release_mode="burst",
            competitor_release_interval_ms=0,
        )

    with pytest.raises(ValueError, match="exceed both provider delays"):
        MultiCrashSchedule(
            schedule_id="bad-window",
            seed=1,
            trial_index=0,
            worker_count=3,
            lease_ttl_seconds=0.4,
            refund_provider_delay_seconds=0.2,
            receipt_provider_delay_seconds=0.2,
            competitor_release_mode="burst",
            competitor_release_interval_ms=0,
        )


def test_shrink_candidates_reduce_schedule_complexity_without_removing_crashes() -> None:
    schedule = MultiCrashSchedule(
        schedule_id="seed-1-trial-000",
        seed=1,
        trial_index=0,
        worker_count=9,
        lease_ttl_seconds=1.4,
        refund_provider_delay_seconds=0.36,
        receipt_provider_delay_seconds=0.30,
        competitor_release_mode="staggered",
        competitor_release_interval_ms=15,
    )

    candidates = shrink_candidates(schedule)

    assert candidates
    assert candidates[0].worker_count == 3
    assert any(item.competitor_release_mode == "burst" for item in candidates)
    assert any(item.refund_provider_delay_seconds == 0.20 for item in candidates)
    assert all(item.worker_count >= 3 for item in candidates)


def test_exploration_config_requires_at_least_three_workers_and_enough_timeout() -> None:
    with pytest.raises(ValueError, match="between 3 and 64"):
        MultiCrashExplorationConfig(concurrency_levels=(2,))

    with pytest.raises(ValueError, match="exceed twice"):
        MultiCrashExplorationConfig(
            concurrency_levels=(3,),
            process_timeout_seconds=20,
            step_timeout_seconds=11,
        )


def test_multi_crash_exploration_cli_forwards_seed_replay_and_shrinking(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: Any,
) -> None:
    cli = importlib.import_module("plugpull.harness.__main__")
    captured: dict[str, Any] = {}

    def fake_run(config: Any) -> dict[str, Any]:
        captured["config"] = config
        return {"passed": True, "schedule_count": 1, "total_crash_events": 2}

    monkeypatch.setattr(cli, "run_multi_crash_exploration", fake_run)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "plugpull.harness",
            "--multi-crash-exploration",
            "--exploration-worker-counts",
            "3,5",
            "--seed",
            "99",
            "--exploration-trials",
            "4",
            "--no-shrink",
            "--work-dir",
            str(tmp_path / "runs"),
        ],
    )

    assert cli.main() == 0
    config = captured["config"]
    assert config.seed == 99
    assert config.trials == 4
    assert config.concurrency_levels == (3, 5)
    assert config.shrink_failures is False
    assert '"total_crash_events": 2' in capsys.readouterr().out


def test_replay_cli_forces_single_schedule(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    cli = importlib.import_module("plugpull.harness.__main__")
    captured: dict[str, Any] = {}

    def fake_run(config: Any) -> dict[str, Any]:
        captured["config"] = config
        return {"passed": True}

    replay_path = tmp_path / "schedule.json"
    replay_path.write_text("{}", encoding="utf-8")
    monkeypatch.setattr(cli, "run_multi_crash_exploration", fake_run)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "plugpull.harness",
            "--multi-crash-exploration",
            "--replay-schedule",
            str(replay_path),
            "--work-dir",
            str(tmp_path / "runs"),
        ],
    )

    assert cli.main() == 0
    assert captured["config"].trials == 1
    assert captured["config"].replay_schedule_path == replay_path
