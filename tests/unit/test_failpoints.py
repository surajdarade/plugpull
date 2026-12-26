from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

import pytest

from plugpull.failpoints.runtime import (
    FailpointConfigurationError,
    FailpointController,
    FailpointTriggered,
    UnsupportedFailpointAction,
    configure_failpoints,
    fp,
)


def teardown_function() -> None:
    configure_failpoints(None)


def test_disabled_failpoint_is_a_noop() -> None:
    controller = configure_failpoints(None)

    fp("intent.after_commit")

    assert controller.enabled is False
    assert controller.hit_counts() == {}


def test_raise_action_fires_on_configured_hit_only() -> None:
    controller = configure_failpoints(
        {
            "failpoints": [
                {"point": "intent.after_commit", "hit": 2, "action": "RAISE", "arg": "boom"}
            ]
        }
    )

    fp("intent.after_commit")
    assert controller.hit_counts() == {"intent.after_commit": 1}
    with pytest.raises(FailpointTriggered, match="boom"):
        fp("intent.after_commit")


def test_hit_counters_are_per_point() -> None:
    controller = configure_failpoints(
        {
            "failpoints": [
                {"point": "intent.after_commit", "hit": 2, "action": "RAISE"},
                {"point": "claim.after_commit", "hit": 1, "action": "RAISE"},
            ]
        }
    )

    fp("intent.after_commit")
    with pytest.raises(FailpointTriggered):
        fp("claim.after_commit")
    assert controller.hit_counts() == {
        "intent.after_commit": 1,
        "claim.after_commit": 1,
    }


def test_concurrent_hits_have_unique_per_point_sequence_numbers() -> None:
    controller = FailpointController.from_mapping(
        {"failpoints": [{"point": "concurrent.point", "hit": 50, "action": "RAISE"}]}
    )

    def hit_once() -> bool:
        try:
            controller.hit("concurrent.point")
        except FailpointTriggered:
            return True
        return False

    with ThreadPoolExecutor(max_workers=12) as executor:
        triggered = list(executor.map(lambda _: hit_once(), range(100)))

    assert sum(triggered) == 1
    assert controller.hit_counts() == {"concurrent.point": 100}


def test_hit_counters_reset_when_process_id_changes(monkeypatch: pytest.MonkeyPatch) -> None:
    controller = FailpointController.from_mapping(
        {"failpoints": [{"point": "process.point", "hit": 4, "action": "RAISE"}]}
    )
    process_id = os.getpid()
    controller.hit("process.point")
    assert controller.hit_counts() == {"process.point": 1}

    monkeypatch.setattr("plugpull.failpoints.runtime.os.getpid", lambda: process_id + 1)
    controller.hit("process.point")

    assert controller.hit_counts() == {"process.point": 1}


def test_wildcard_point_matches_concrete_names() -> None:
    configure_failpoints(
        {"failpoints": [{"point": "compensate.*", "hit": 1, "action": "RAISE", "arg": "wildcard"}]}
    )

    with pytest.raises(FailpointTriggered, match="wildcard"):
        fp("compensate.after_commit")


def test_delay_action_waits_for_requested_duration() -> None:
    controller = FailpointController.from_mapping(
        {"failpoints": [{"point": "test.delay", "hit": 1, "action": "DELAY", "arg": 0.01}]}
    )
    started = time.monotonic()
    controller.hit("test.delay")
    assert time.monotonic() - started >= 0.009


def test_kill_action_terminates_a_subprocess_with_code_137() -> None:
    source_root = Path(__file__).resolve().parents[2] / "src"
    environment = os.environ.copy()
    existing_pythonpath = environment.get("PYTHONPATH")
    environment["PYTHONPATH"] = (
        str(source_root)
        if not existing_pythonpath
        else os.pathsep.join((str(source_root), existing_pythonpath))
    )
    code = (
        "from plugpull.failpoints.runtime import configure_failpoints, fp; "
        "configure_failpoints({'failpoints': "
        "[{'point': 'test.kill', 'hit': 1, 'action': 'KILL'}]}); "
        "fp('test.kill')"
    )
    completed = subprocess.run(
        [sys.executable, "-c", code],
        check=False,
        env=environment,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 137


def test_freeze_is_explicitly_unsupported_on_windows() -> None:
    controller = FailpointController.from_mapping(
        {"failpoints": [{"point": "test.freeze", "hit": 1, "action": "FREEZE"}]}
    )
    with (
        patch("plugpull.failpoints.runtime.os.name", "nt"),
        pytest.raises(UnsupportedFailpointAction, match="SIGSTOP"),
    ):
        controller.hit("test.freeze")


@pytest.mark.parametrize(
    "entry",
    [
        {"point": "", "hit": 1, "action": "RAISE"},
        {"point": "bad point", "hit": 1, "action": "RAISE"},
        {"point": "bad*wildcard", "hit": 1, "action": "RAISE"},
        {"point": "p", "hit": 0, "action": "RAISE"},
        {"point": "p", "hit": True, "action": "RAISE"},
        {"point": "p", "hit": 1, "action": "UNKNOWN"},
        {"point": "p", "hit": 1, "action": "DELAY"},
        {"point": "p", "hit": 1, "action": "DELAY", "arg": -1},
        {"point": "p", "hit": 1, "action": "KILL", "arg": "ignored"},
    ],
)
def test_invalid_entries_are_rejected(entry: dict[str, object]) -> None:
    with pytest.raises(FailpointConfigurationError):
        FailpointController.from_mapping({"failpoints": [entry]})


def test_duplicate_point_and_hit_is_rejected() -> None:
    entry = {"point": "p", "hit": 1, "action": "RAISE"}
    with pytest.raises(FailpointConfigurationError, match="Duplicate"):
        FailpointController.from_mapping({"failpoints": [entry, entry]})


def test_from_file_loads_json_plan(tmp_path: Path) -> None:
    plan_path = tmp_path / "crash-plan.json"
    plan_path.write_text(
        json.dumps(
            {"failpoints": [{"point": "p", "hit": 1, "action": "RAISE", "arg": "from file"}]}
        ),
        encoding="utf-8",
    )
    controller = FailpointController.from_file(plan_path)
    with pytest.raises(FailpointTriggered, match="from file"):
        controller.hit("p")


def test_environment_plan_is_loaded_automatically_at_import(tmp_path: Path) -> None:
    source_root = Path(__file__).resolve().parents[2] / "src"
    plan_path = tmp_path / "startup-plan.json"
    plan_path.write_text(
        json.dumps(
            {
                "failpoints": [
                    {
                        "point": "startup.check",
                        "hit": 1,
                        "action": "RAISE",
                        "arg": "loaded at import",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    environment = os.environ.copy()
    environment["PLUGPULL_FAILPOINTS"] = str(plan_path)
    existing_pythonpath = environment.get("PYTHONPATH")
    environment["PYTHONPATH"] = (
        str(source_root)
        if not existing_pythonpath
        else os.pathsep.join((str(source_root), existing_pythonpath))
    )
    code = """
from plugpull.failpoints import FailpointTriggered, fp
try:
    fp("startup.check")
except FailpointTriggered:
    raise SystemExit(23)
raise SystemExit(0)
"""
    completed = subprocess.run(
        [sys.executable, "-c", code],
        check=False,
        env=environment,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 23, completed.stderr


def test_environment_is_loaded_by_explicit_loader(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plan_path = tmp_path / "env-plan.json"
    plan_path.write_text(
        json.dumps({"failpoints": [{"point": "p", "hit": 1, "action": "RAISE"}]}),
        encoding="utf-8",
    )
    monkeypatch.setenv("PLUGPULL_FAILPOINTS", str(plan_path))
    from plugpull.failpoints.runtime import load_failpoints_from_env

    loaded = load_failpoints_from_env()
    with pytest.raises(FailpointTriggered):
        loaded.hit("p")
