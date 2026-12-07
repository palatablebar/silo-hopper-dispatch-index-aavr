"""Data contracts for clog/baghouse fault tombstones and half-open loading windows."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal, Mapping, Tuple

AbortReasonCode = Literal["CLOG_ARCH", "CAKING_BLOCK", "BAGHOUSE_FAULT", "SPOUT_JAM"]
AbortSeverity = Literal["MINOR", "MAJOR", "CRITICAL"]


@dataclass(frozen=True)
class HalfOpenSlot:
    """Strict half-open loading/maintenance time window [start, end) in epoch minutes."""

    start: int
    end: int
    label: str = ""

    def duration(self) -> int:
        """Return positive minute span of the half-open interval."""
        return max(0, self.end - self.start)

    def to_tuple(self) -> Tuple[int, int]:
        """Return (start, end) integer pair."""
        return (self.start, self.end)


@dataclass(frozen=True)
class ClogAbortEvent:
    """Incoming operational abort signal from silo cone or dust-collector telemetry."""

    tombstone_id: str
    hopper_id: str
    reason_code: str
    severity: str
    window_start: int
    window_end: int
    note: str = ""

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> "ClogAbortEvent":
        """Build ClogAbortEvent from a JSON dictionary."""
        return cls(
            tombstone_id=str(raw.get("tombstone_id", "")).strip().upper(),
            hopper_id=str(raw.get("hopper_id", "")).strip().upper(),
            reason_code=str(raw.get("reason_code", "CLOG_ARCH")).strip().upper(),
            severity=str(raw.get("severity", "MAJOR")).strip().upper(),
            window_start=int(raw.get("window_start", 0)),
            window_end=int(raw.get("window_end", 0)),
            note=str(raw.get("note", "")).strip(),
        )


@dataclass(frozen=True)
class TombstoneEntry:
    """Persisted tombstone blocking dispatch for a hopper within a half-open window."""

    tombstone_id: str
    hopper_id: str
    reason_code: AbortReasonCode
    severity: AbortSeverity
    revoked_epoch: int
    window: HalfOpenSlot
    note: str
    cleared: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Serialize tombstone record into a plain dictionary."""
        return {
            "tombstone_id": self.tombstone_id,
            "hopper_id": self.hopper_id,
            "reason_code": self.reason_code,
            "severity": self.severity,
            "revoked_epoch": self.revoked_epoch,
            "window_start": self.window.start,
            "window_end": self.window.end,
            "note": self.note,
            "cleared": self.cleared,
        }


@dataclass(frozen=True)
class WindowConflictDetail:
    """Diagnostic breakdown when a loading request intersects a tombstone or booked slot."""

    hopper_id: str
    conflict_kind: str
    source_id: str
    overlap_start: int
    overlap_end: int
    reason_code: str


@dataclass(frozen=True)
class RevocationDecision:
    """Batch outcome of processing clog/baghouse abort events."""

    applied_tombstones: Tuple[TombstoneEntry, ...] = field(default_factory=tuple)
    rejected_events: Tuple[Tuple[str, str], ...] = field(default_factory=tuple)
    rollback_recommended: bool = False
    rollback_reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize revocation decision summary."""
        return {
            "applied_count": len(self.applied_tombstones),
            "rejected_count": len(self.rejected_events),
            "rollback_recommended": self.rollback_recommended,
            "rollback_reason": self.rollback_reason,
            "applied_tombstones": [t.to_dict() for t in self.applied_tombstones],
            "rejected_events": [{"id": eid, "reason": msg} for eid, msg in self.rejected_events],
        }
