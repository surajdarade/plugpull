"""Domain errors raised by PlugPull storage operations."""

from __future__ import annotations


class StorageError(RuntimeError):
    """Base class for storage-level domain failures."""


class SchemaVersionError(StorageError):
    """Raised when the database schema version is unsupported."""


class RunNotFound(StorageError):
    """Raised when an effect references a run that has not been admitted."""


class EffectNotFound(StorageError):
    """Raised when an operation requires an effect that does not exist."""


class ApprovalNotFound(StorageError):
    """Raised when an approval identifier does not exist."""


class ArgsConflict(StorageError):
    """Raised when an effect key is reused with different canonical arguments."""

    def __init__(self, effect_key: str, existing_effect_id: str) -> None:
        self.effect_key = effect_key
        self.existing_effect_id = existing_effect_id
        super().__init__(
            f"Effect key {effect_key!r} already exists with different arguments "
            f"(effect_id={existing_effect_id})"
        )


class BudgetExceeded(StorageError):
    """Raised when an atomic budget reservation would exceed its configured limit."""


class InvalidState(StorageError):
    """Raised when an operation is incompatible with the effect's current state."""
