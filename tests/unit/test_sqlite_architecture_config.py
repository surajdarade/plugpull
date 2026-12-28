from __future__ import annotations

import pytest

from plugpull.harness.sqlite_architecture import (
    SQLiteArchitectureBenchmarkConfig,
    parse_strategy_values,
)


def test_architecture_config_defaults_to_six_combinations() -> None:
    config = SQLiteArchitectureBenchmarkConfig()
    assert config.connection_modes == ("ephemeral", "thread_local")
    assert config.writer_coordination_modes == (
        "sqlite_native",
        "process_gate",
        "dedicated_queue",
    )
    assert len(config.connection_modes) * len(config.writer_coordination_modes) == 6


@pytest.mark.parametrize(
    "kwargs",
    [
        {"connection_modes": ()},
        {"connection_modes": ("pooled",)},
        {"connection_modes": ("ephemeral", "ephemeral")},
        {"writer_coordination_modes": ()},
        {"writer_coordination_modes": ("global_queue",)},
        {"writer_coordination_modes": ("process_gate", "process_gate")},
        {"writer_coordination_modes": ("dedicated_queue",), "connection_modes": ("thread_local",)},
        {"writer_queue_capacity": 0},
        {"writer_queue_admission_timeout_seconds": 0},
        {"connection_modes": ("thread_local",)},
        {"writer_coordination_modes": ("process_gate",)},
        {"concurrency_levels": ()},
        {"operations_per_worker": 0},
        {"startup_samples": 0},
        {"sqlite_busy_timeout_ms": -1},
    ],
)
def test_architecture_config_rejects_invalid_values(kwargs) -> None:
    with pytest.raises(ValueError):
        SQLiteArchitectureBenchmarkConfig(**kwargs)


def test_parse_strategy_values_validates_names_and_duplicates() -> None:
    allowed = {"ephemeral", "thread_local"}
    assert parse_strategy_values(
        "ephemeral, thread_local", allowed=allowed, name="connection modes"
    ) == ("ephemeral", "thread_local")
    with pytest.raises(ValueError, match="duplicates"):
        parse_strategy_values("ephemeral,ephemeral", allowed=allowed, name="connection modes")
    with pytest.raises(ValueError, match="unsupported"):
        parse_strategy_values("pooled", allowed=allowed, name="connection modes")
    with pytest.raises(ValueError, match="at least one"):
        parse_strategy_values(" , ", allowed=allowed, name="connection modes")
