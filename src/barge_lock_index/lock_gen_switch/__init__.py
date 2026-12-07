"""SQLite WAL optimistic-locked generation switch, rollback, and config-hash propagation."""

from .contracts import (
    GenerationCommitRequest,
    GenerationSwitchResult,
    RollbackRequest,
    RollbackResult,
    StageEdge,
)
from .service import LockGenSwitchService

__all__ = [
    "GenerationCommitRequest",
    "GenerationSwitchResult",
    "LockGenSwitchService",
    "RollbackRequest",
    "RollbackResult",
    "StageEdge",
]
