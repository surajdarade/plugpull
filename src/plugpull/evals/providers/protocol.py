"""Provider protocol used by model-backed evaluation adapters."""

from __future__ import annotations

from typing import Protocol

from plugpull.evals.providers.types import (
    ConversationMessage,
    ProviderResponse,
    ProviderToolDefinition,
)


class ModelProvider(Protocol):
    """A synchronous single-turn API client; adapters call it off the event loop."""

    @property
    def name(self) -> str: ...

    @property
    def model(self) -> str: ...

    def complete(
        self,
        messages: tuple[ConversationMessage, ...],
        tools: tuple[ProviderToolDefinition, ...],
        *,
        instructions: str,
        max_output_tokens: int,
    ) -> ProviderResponse: ...
