"""Public interface for clog-abort tombstone revocation and half-open window validation."""

from .contracts import (
    ClogAbortEvent,
    HalfOpenSlot,
    RevocationDecision,
    TombstoneEntry,
    WindowConflictDetail,
)
from .service import (
    ClogAbortRevokerService,
    aggregate_non_overlapping_minutes,
    half_open_overlap,
    validate_half_open_slot,
)

__all__ = [
    "ClogAbortEvent",
    "ClogAbortRevokerService",
    "HalfOpenSlot",
    "RevocationDecision",
    "TombstoneEntry",
    "WindowConflictDetail",
    "aggregate_non_overlapping_minutes",
    "half_open_overlap",
    "validate_half_open_slot",
]
