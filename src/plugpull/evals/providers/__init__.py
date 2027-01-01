"""Model provider clients for real tool-calling evaluations."""

from plugpull.evals.providers.anthropic import AnthropicMessagesProvider
from plugpull.evals.providers.cassette import (
    CassetteError,
    CassetteMismatchError,
    RecordingModelProvider,
    ReplayModelProvider,
)
from plugpull.evals.providers.gemini import GeminiInteractionsProvider
from plugpull.evals.providers.http import ProviderAPIError, UrllibJsonTransport
from plugpull.evals.providers.openai import OpenAIResponsesProvider
from plugpull.evals.providers.protocol import ModelProvider
from plugpull.evals.providers.types import (
    ConversationMessage,
    ProviderResponse,
    ProviderToolCall,
    ProviderToolDefinition,
)

__all__ = [
    "AnthropicMessagesProvider",
    "CassetteError",
    "CassetteMismatchError",
    "ConversationMessage",
    "GeminiInteractionsProvider",
    "ModelProvider",
    "OpenAIResponsesProvider",
    "ProviderAPIError",
    "ProviderResponse",
    "ProviderToolCall",
    "ProviderToolDefinition",
    "RecordingModelProvider",
    "ReplayModelProvider",
    "UrllibJsonTransport",
]
