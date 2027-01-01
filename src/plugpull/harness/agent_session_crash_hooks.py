"""Crash hooks for real-agent framework acknowledgement-boundary experiments.

These hooks are confined to benchmark workers. They do not modify the public
integration adapters or production execution runtime.
"""

from __future__ import annotations

import os
from collections.abc import Mapping

from plugpull.core.state_machine import EffectState
from plugpull.core.types import JSONValue, PolicyDecision
from plugpull.harness.agent_provider import CRASH_EXIT_CODE
from plugpull.integrations.tool import ManagedTool, ToolExecutionResult


class CrashAfterManagedCommitTool(ManagedTool):
    """Terminate the benchmark process after PlugPull commits, before adapter ack."""

    crash_after_managed_commit: bool = False

    def execute(
        self,
        *,
        run_id: str,
        effect_key: str,
        arguments: Mapping[str, JSONValue],
        policy: PolicyDecision,
        input_fingerprint: str | None = None,
    ) -> ToolExecutionResult:
        outcome = super().execute(
            run_id=run_id,
            effect_key=effect_key,
            arguments=arguments,
            policy=policy,
            input_fingerprint=input_fingerprint,
        )
        if (
            self.crash_after_managed_commit
            and outcome.executed
            and outcome.effect.state is EffectState.COMMITTED
        ):
            os.write(
                2,
                (
                    b"PLUGPULL_AGENT_BENCHMARK: managed effect committed; "
                    b"terminating before framework acknowledgement\n"
                ),
            )
            os._exit(CRASH_EXIT_CODE)
        return outcome


def make_benchmark_managed_tool_class(*, crash_after_managed_commit: bool) -> type[ManagedTool]:
    """Return the appropriate ManagedTool class for one benchmark worker."""

    if crash_after_managed_commit:
        return CrashAfterManagedCommitTool
    return ManagedTool
