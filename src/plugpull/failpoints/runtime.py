"""Deterministic, opt-in failpoints for crash and fault injection.

The module-level ``fp`` function is intentionally cheap when disabled. A crash
plan is loaded once when this module is imported from ``PLUGPULL_FAILPOINTS``.
Tests and embedding applications may replace the active controller explicitly
with :func:`configure_failpoints`.
"""

from __future__ import annotations

import json
import os
import signal
import threading
import time
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any


class FailpointAction(StrEnum):
    KILL = "KILL"
    RAISE = "RAISE"
    DELAY = "DELAY"
    FREEZE = "FREEZE"


class FailpointError(RuntimeError):
    """Base class for failpoint configuration and execution errors."""


class FailpointConfigurationError(FailpointError, ValueError):
    """Raised when a crash plan is malformed or cannot be loaded."""


class FailpointTriggered(FailpointError):
    """Raised by a configured ``RAISE`` action."""


class UnsupportedFailpointAction(FailpointError):
    """Raised when an action is not supported by the current platform."""


@dataclass(frozen=True, slots=True)
class FailpointRule:
    point: str
    hit: int
    action: FailpointAction
    arg: Any = None

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> FailpointRule:
        allowed = {"point", "hit", "action", "arg"}
        unknown = set(value) - allowed
        missing = {"point", "hit", "action"} - set(value)
        if unknown:
            raise FailpointConfigurationError(
                f"Unknown crash-plan field(s): {', '.join(sorted(unknown))}"
            )
        if missing:
            raise FailpointConfigurationError(
                f"Missing crash-plan field(s): {', '.join(sorted(missing))}"
            )

        point = value["point"]
        if not isinstance(point, str) or not point.strip():
            raise FailpointConfigurationError("Failpoint 'point' must be a non-empty string")
        if any(char.isspace() for char in point):
            raise FailpointConfigurationError("Failpoint names must not contain whitespace")
        if "*" in point and (not point.endswith(".*") or point.count("*") != 1):
            raise FailpointConfigurationError("Only a single trailing '.*' wildcard is supported")

        hit = value["hit"]
        if isinstance(hit, bool) or not isinstance(hit, int) or hit < 1:
            raise FailpointConfigurationError("Failpoint 'hit' must be a positive integer")

        try:
            action = FailpointAction(value["action"])
        except (TypeError, ValueError) as exc:
            allowed_actions = ", ".join(action.value for action in FailpointAction)
            raise FailpointConfigurationError(
                f"Unsupported action {value['action']!r}; expected one of {allowed_actions}"
            ) from exc

        arg = value.get("arg")
        if action is FailpointAction.DELAY:
            if isinstance(arg, bool) or not isinstance(arg, (int, float)) or arg <= 0:
                raise FailpointConfigurationError(
                    "DELAY requires a positive numeric 'arg' in seconds"
                )
            arg = float(arg)
        elif action is FailpointAction.RAISE:
            if arg is not None and not isinstance(arg, str):
                raise FailpointConfigurationError("RAISE 'arg' must be a string when supplied")
        elif action in (FailpointAction.KILL, FailpointAction.FREEZE) and arg is not None:
            raise FailpointConfigurationError(f"{action.value} does not accept an 'arg'")

        return cls(point=point, hit=hit, action=action, arg=arg)


class FailpointController:
    """Thread-safe controller with per-process, per-point hit counters."""

    __slots__ = ("_rules", "_wildcards", "_counts", "_lock", "_enabled", "_pid")

    def __init__(self, rules: list[FailpointRule] | tuple[FailpointRule, ...] = ()) -> None:
        by_point: dict[str, dict[int, FailpointRule]] = {}
        wildcards: list[tuple[str, dict[int, FailpointRule]]] = []
        for rule in rules:
            point_rules = by_point.setdefault(rule.point, {})
            if rule.hit in point_rules:
                raise FailpointConfigurationError(
                    f"Duplicate crash-plan entry for point={rule.point!r}, hit={rule.hit}"
                )
            point_rules[rule.hit] = rule

        for point, point_rules in by_point.items():
            if point.endswith(".*"):
                wildcards.append((point, point_rules))
        self._rules = {
            point: values for point, values in by_point.items() if not point.endswith(".*")
        }
        self._wildcards = tuple(sorted(wildcards, key=lambda item: (-len(item[0]), item[0])))
        self._counts: dict[str, int] = {}
        self._lock = threading.Lock()
        self._enabled = bool(self._rules or self._wildcards)
        self._pid = os.getpid()

    @classmethod
    def from_mapping(cls, plan: Mapping[str, Any]) -> FailpointController:
        if set(plan) != {"failpoints"}:
            raise FailpointConfigurationError(
                "Crash plan must contain exactly one top-level 'failpoints' array"
            )
        entries = plan["failpoints"]
        if not isinstance(entries, list):
            raise FailpointConfigurationError("Crash-plan 'failpoints' must be an array")
        rules: list[FailpointRule] = []
        for index, entry in enumerate(entries):
            if not isinstance(entry, dict):
                raise FailpointConfigurationError(f"Crash-plan entry {index} must be an object")
            rules.append(FailpointRule.from_mapping(entry))
        return cls(rules)

    @classmethod
    def from_json(cls, content: str) -> FailpointController:
        try:
            value = json.loads(content)
        except json.JSONDecodeError as exc:
            raise FailpointConfigurationError(f"Invalid crash-plan JSON: {exc}") from exc
        if not isinstance(value, dict):
            raise FailpointConfigurationError("Crash plan must be a JSON object")
        return cls.from_mapping(value)

    @classmethod
    def from_file(cls, path: str | os.PathLike[str]) -> FailpointController:
        plan_path = Path(path)
        try:
            content = plan_path.read_text(encoding="utf-8")
        except OSError as exc:
            raise FailpointConfigurationError(
                f"Cannot read failpoint plan {str(plan_path)!r}: {exc}"
            ) from exc
        return cls.from_json(content)

    @property
    def enabled(self) -> bool:
        return self._enabled

    def hit_counts(self) -> dict[str, int]:
        """Return a stable snapshot of counters, primarily for diagnostics/tests."""
        with self._lock:
            return dict(self._counts)

    def hit(self, point: str) -> None:
        # Keep the disabled path to a single boolean branch.
        if not self._enabled:
            return

        # A forked child starts a fresh per-process hit sequence and lock.
        current_pid = os.getpid()
        if current_pid != self._pid:
            self._counts = {}
            self._lock = threading.Lock()
            self._pid = current_pid

        point_rules = self._rules.get(point)
        if point_rules is None:
            for pattern, candidate_rules in self._wildcards:
                prefix = pattern[:-1]
                if point.startswith(prefix) and len(point) > len(prefix):
                    point_rules = candidate_rules
                    break
        if point_rules is None:
            return

        with self._lock:
            count = self._counts.get(point, 0) + 1
            self._counts[point] = count
            rule = point_rules.get(count)

        if rule is not None:
            self._execute(rule)

    @staticmethod
    def _execute(rule: FailpointRule) -> None:
        if rule.action is FailpointAction.KILL:
            # Deliberately bypasses finally blocks, atexit handlers and cleanup.
            os._exit(137)
        if rule.action is FailpointAction.RAISE:
            message = (
                rule.arg
                if rule.arg is not None
                else f"Failpoint triggered: {rule.point} (hit {rule.hit})"
            )
            raise FailpointTriggered(message)
        if rule.action is FailpointAction.DELAY:
            time.sleep(float(rule.arg))
            return
        if rule.action is FailpointAction.FREEZE:
            if os.name == "nt" or not hasattr(signal, "SIGSTOP"):
                raise UnsupportedFailpointAction(
                    "FREEZE requires POSIX SIGSTOP and is supported only on Linux/macOS; "
                    "PlugPull's zombie-worker suite is configured for Linux containers"
                )
            os.kill(os.getpid(), signal.SIGSTOP)
            return
        raise AssertionError(f"Unhandled failpoint action: {rule.action}")


_active_controller = FailpointController()


def configure_failpoints(
    plan: Mapping[str, Any] | FailpointController | None = None,
) -> FailpointController:
    """Replace the active controller; passing None disables all failpoints."""
    global _active_controller
    if plan is None:
        controller = FailpointController()
    elif isinstance(plan, FailpointController):
        controller = plan
    else:
        controller = FailpointController.from_mapping(plan)
    _active_controller = controller
    return controller


def load_failpoints_from_env() -> FailpointController:
    """Load ``PLUGPULL_FAILPOINTS`` once; an unset variable disables failpoints."""
    path = os.environ.get("PLUGPULL_FAILPOINTS")
    if not path:
        return configure_failpoints(None)
    controller = FailpointController.from_file(path)
    return configure_failpoints(controller)


def fp(point: str) -> None:
    """Hit a named failpoint. This is a no-op when no plan is active."""
    _active_controller.hit(point)


# The environment is intentionally read once at module import/startup.
load_failpoints_from_env()
