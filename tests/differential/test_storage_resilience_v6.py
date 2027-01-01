from __future__ import annotations

import json
from pathlib import Path

import pytest

from plugpull.harness import storage_resilience_worker_v6
from plugpull.harness.storage_process_crash_v5 import CRASH_PROBES
from plugpull.harness.storage_resilience_v6 import (
    WAVES,
    _validate_parameters,
    run_storage_resilience_v6,
)


def test_resilience_v6_fault_waves_cover_each_crash_boundary_once() -> None:
    flattened = [probe_index for wave in WAVES for probe_index in wave]

    assert len(WAVES) == 3
    assert all(len(wave) == 2 for wave in WAVES)
    assert flattened == list(range(len(CRASH_PROBES)))
    assert len(set(flattened)) == len(CRASH_PROBES)


def test_storage_resilience_v6_rejects_invalid_parameters() -> None:
    with pytest.raises(ValueError, match="survivor_workers"):
        _validate_parameters(
            seed=1,
            repetitions=1,
            survivor_workers=0,
            minimum_survivor_ops_per_phase=1,
            recovery_hold_ms=1,
        )
    with pytest.raises(ValueError, match="minimum_survivor_ops_per_phase"):
        _validate_parameters(
            seed=1,
            repetitions=1,
            survivor_workers=1,
            minimum_survivor_ops_per_phase=0,
            recovery_hold_ms=1,
        )
    with pytest.raises(ValueError, match="recovery_hold_ms"):
        _validate_parameters(
            seed=1,
            repetitions=1,
            survivor_workers=1,
            minimum_survivor_ops_per_phase=1,
            recovery_hold_ms=-1,
        )


def test_storage_resilience_v6_requires_postgres_dsn() -> None:
    with pytest.raises(ValueError, match="PostgreSQL DSN"):
        run_storage_resilience_v6(postgres_dsn=" ")


def test_worker_atomic_json_retries_transient_windows_permission_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "worker.progress.json"
    real_replace = storage_resilience_worker_v6.os.replace
    calls = 0

    def flaky_replace(source: str | Path, destination: str | Path) -> None:
        nonlocal calls
        calls += 1
        if calls <= 2:
            raise PermissionError(13, "Access is denied", str(destination))
        real_replace(source, destination)

    monkeypatch.setattr(storage_resilience_worker_v6.os, "replace", flaky_replace)
    monkeypatch.setattr(storage_resilience_worker_v6.time, "sleep", lambda _delay: None)

    storage_resilience_worker_v6._atomic_json(target, {"completed": 95})

    assert calls == 3
    assert json.loads(target.read_text(encoding="utf-8")) == {"completed": 95}
    assert not list(tmp_path.glob("*.tmp"))


def test_worker_atomic_json_raises_after_bounded_permission_retries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "worker.progress.json"
    calls = 0

    def denied_replace(_source: str | Path, destination: str | Path) -> None:
        nonlocal calls
        calls += 1
        raise PermissionError(13, "Access is denied", str(destination))

    monkeypatch.setattr(storage_resilience_worker_v6.os, "replace", denied_replace)
    monkeypatch.setattr(storage_resilience_worker_v6.time, "sleep", lambda _delay: None)

    with pytest.raises(PermissionError):
        storage_resilience_worker_v6._atomic_json(target, {"completed": 95})

    assert calls == 8
    assert not target.exists()
    assert not list(tmp_path.glob("*.tmp"))
