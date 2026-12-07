"""Clog-abort tombstone manager and strict half-open [start, end) window validator."""

from __future__ import annotations

from typing import Dict, FrozenSet, Iterable, List, Mapping, Optional, Sequence, Tuple

from .contracts import (
    AbortReasonCode,
    AbortSeverity,
    ClogAbortEvent,
    HalfOpenSlot,
    RevocationDecision,
    TombstoneEntry,
    WindowConflictDetail,
)

_VALID_REASONS: FrozenSet[str] = frozenset({"CLOG_ARCH", "CAKING_BLOCK", "BAGHOUSE_FAULT", "SPOUT_JAM"})
_VALID_SEVERITIES: FrozenSet[str] = frozenset({"MINOR", "MAJOR", "CRITICAL"})


def validate_half_open_slot(start: int, end: int, label: str = "") -> HalfOpenSlot:
    """Validate and construct a strict half-open interval [start, end)."""
    if end <= start:
        raise ValueError(f"ERR_EMPTY_OR_INVERTED_WINDOW: [{start}, {end}) requires end > start")
    return HalfOpenSlot(start=start, end=end, label=label)


def half_open_overlap(a: HalfOpenSlot, b: HalfOpenSlot) -> Optional[Tuple[int, int]]:
    """Return intersection [max_start, min_end) if two half-open slots overlap, else None."""
    ov_start = max(a.start, b.start)
    ov_end = min(a.end, b.end)
    if ov_start < ov_end:
        return (ov_start, ov_end)
    return None


def aggregate_non_overlapping_minutes(slots: Sequence[HalfOpenSlot]) -> int:
    """Merge and sum durations of half-open slots without double-counting shared boundaries."""
    if not slots:
        return 0
    ordered = sorted(slots, key=lambda s: (s.start, s.end))
    merged_start = ordered[0].start
    merged_end = ordered[0].end
    total = 0
    for slot in ordered[1:]:
        if slot.start < merged_end:
            if slot.end > merged_end:
                merged_end = slot.end
        else:
            total += merged_end - merged_start
            merged_start = slot.start
            merged_end = slot.end
    total += merged_end - merged_start
    return total


class ClogAbortRevokerService:
    """Tracks clog/baghouse tombstones and resolves half-open schedule conflicts."""

    def __init__(
        self,
        auto_rollback_critical_count: int = 1,
        auto_rollback_major_count: int = 2,
    ) -> None:
        self._critical_limit = max(1, auto_rollback_critical_count)
        self._major_limit = max(1, auto_rollback_major_count)
        self._tombstones_by_id: Dict[str, TombstoneEntry] = {}
        self._by_hopper: Dict[str, List[str]] = {}

    def active_tombstones(self, hopper_id: Optional[str] = None) -> Tuple[TombstoneEntry, ...]:
        """Return all non-cleared tombstones, optionally filtered by hopper_id."""
        if hopper_id is not None:
            ids = self._by_hopper.get(hopper_id.upper(), ())
            return tuple(
                self._tombstones_by_id[tid]
                for tid in ids
                if tid in self._tombstones_by_id and not self._tombstones_by_id[tid].cleared
            )
        return tuple(
            entry for entry in self._tombstones_by_id.values() if not entry.cleared
        )

    def clear_tombstone(self, tombstone_id: str) -> bool:
        """Mark a tombstone cleared after physical silo unclogging verification."""
        tid = tombstone_id.strip().upper()
        existing = self._tombstones_by_id.get(tid)
        if existing is None or existing.cleared:
            return False
        self._tombstones_by_id[tid] = TombstoneEntry(
            tombstone_id=existing.tombstone_id,
            hopper_id=existing.hopper_id,
            reason_code=existing.reason_code,
            severity=existing.severity,
            revoked_epoch=existing.revoked_epoch,
            window=existing.window,
            note=existing.note,
            cleared=True,
        )
        return True

    def clear_epoch_tombstones(self, epoch_id: int) -> int:
        """Clear tombstones scoped specifically to an aborted/rolled-back epoch."""
        cleared_count = 0
        for tid, entry in list(self._tombstones_by_id.items()):
            if entry.revoked_epoch == epoch_id and not entry.cleared:
                self._tombstones_by_id[tid] = TombstoneEntry(
                    tombstone_id=entry.tombstone_id,
                    hopper_id=entry.hopper_id,
                    reason_code=entry.reason_code,
                    severity=entry.severity,
                    revoked_epoch=entry.revoked_epoch,
                    window=entry.window,
                    note=entry.note,
                    cleared=True,
                )
                cleared_count += 1
        return cleared_count

    def restore_tombstone(self, entry: TombstoneEntry) -> None:
        """Restore a persisted tombstone (including its cleared flag) during recovery replay."""
        self._tombstones_by_id[entry.tombstone_id] = entry
        hopper_list = self._by_hopper.setdefault(entry.hopper_id.upper(), [])
        if entry.tombstone_id not in hopper_list:
            hopper_list.append(entry.tombstone_id)

    def restore_tombstone_journal(self, rows: Sequence[Mapping[str, object]]) -> int:
        """Replay serialized tombstone journal rows after a service outage."""
        restored = 0
        for row in rows:
            slot = validate_half_open_slot(
                int(row["window_start"]), int(row["window_end"]), label=str(row["tombstone_id"])
            )
            entry = TombstoneEntry(
                tombstone_id=str(row["tombstone_id"]).strip().upper(),
                hopper_id=str(row["hopper_id"]).strip().upper(),
                reason_code=str(row["reason_code"]),  # type: ignore[arg-type]
                severity=str(row["severity"]),  # type: ignore[arg-type]
                revoked_epoch=int(row["revoked_epoch"]),
                window=slot,
                note=str(row.get("note", "")),
                cleared=bool(row.get("cleared", False)),
            )
            self.restore_tombstone(entry)
            restored += 1
        return restored

    def register_abort_events(
        self,
        events: Iterable[Mapping[str, object] | ClogAbortEvent],
        current_epoch: int,
    ) -> RevocationDecision:
        """Register clog/caking/baghouse fault abort events and evaluate rollback threshold."""
        applied: List[TombstoneEntry] = []
        rejected: List[Tuple[str, str]] = []

        for raw in events:
            ev = raw if isinstance(raw, ClogAbortEvent) else ClogAbortEvent.from_mapping(raw)
            if not ev.tombstone_id or not ev.hopper_id:
                rejected.append((ev.tombstone_id or "<MISSING>", "ERR_MISSING_TOMBSTONE_KEY"))
                continue
            if ev.reason_code not in _VALID_REASONS:
                rejected.append((ev.tombstone_id, f"ERR_UNSUPPORTED_REASON:{ev.reason_code}"))
                continue
            if ev.severity not in _VALID_SEVERITIES:
                rejected.append((ev.tombstone_id, f"ERR_INVALID_SEVERITY:{ev.severity}"))
                continue
            try:
                slot = validate_half_open_slot(ev.window_start, ev.window_end, label=ev.tombstone_id)
            except ValueError as exc:
                rejected.append((ev.tombstone_id, str(exc)))
                continue

            reason_typed: AbortReasonCode = ev.reason_code  # type: ignore[assignment]
            sev_typed: AbortSeverity = ev.severity  # type: ignore[assignment]
            entry = TombstoneEntry(
                tombstone_id=ev.tombstone_id,
                hopper_id=ev.hopper_id,
                reason_code=reason_typed,
                severity=sev_typed,
                revoked_epoch=current_epoch,
                window=slot,
                note=ev.note,
                cleared=False,
            )
            self._tombstones_by_id[entry.tombstone_id] = entry
            hopper_list = self._by_hopper.setdefault(entry.hopper_id, [])
            if entry.tombstone_id not in hopper_list:
                hopper_list.append(entry.tombstone_id)
            applied.append(entry)

        active = self.active_tombstones()
        critical_cnt = sum(1 for t in active if t.severity == "CRITICAL")
        major_cnt = sum(1 for t in active if t.severity == "MAJOR")
        rollback_needed = critical_cnt >= self._critical_limit or major_cnt >= self._major_limit
        rollback_reason = ""
        if critical_cnt >= self._critical_limit:
            rollback_reason = f"ROLLBACK_CRITICAL_ABORT: {critical_cnt} critical clog/baghouse tombstones"
        elif major_cnt >= self._major_limit:
            rollback_reason = f"ROLLBACK_MAJOR_THRESHOLD: {major_cnt} concurrent major tombstones"

        return RevocationDecision(
            applied_tombstones=tuple(applied),
            rejected_events=tuple(rejected),
            rollback_recommended=rollback_needed,
            rollback_reason=rollback_reason,
        )

    def check_window_conflicts(
        self,
        hopper_id: str,
        requested_slot: HalfOpenSlot,
        booked_windows: Sequence[Tuple[int, int]] = (),
    ) -> Tuple[WindowConflictDetail, ...]:
        """Check strict half-open [start, end) overlaps against tombstones and booked slots."""
        conflicts: List[WindowConflictDetail] = []
        hid = hopper_id.upper()
        for tb in self.active_tombstones(hid):
            ov = half_open_overlap(requested_slot, tb.window)
            if ov is not None:
                conflicts.append(
                    WindowConflictDetail(
                        hopper_id=hid,
                        conflict_kind="TOMBSTONE",
                        source_id=tb.tombstone_id,
                        overlap_start=ov[0],
                        overlap_end=ov[1],
                        reason_code=f"EXCLUDED_{tb.reason_code}",
                    )
                )
        for idx, (b_start, b_end) in enumerate(booked_windows):
            if b_end <= b_start:
                continue
            ov = half_open_overlap(requested_slot, HalfOpenSlot(b_start, b_end))
            if ov is not None:
                conflicts.append(
                    WindowConflictDetail(
                        hopper_id=hid,
                        conflict_kind="BOOKED_SLOT",
                        source_id=f"BOOKED-{idx}",
                        overlap_start=ov[0],
                        overlap_end=ov[1],
                        reason_code="EXCLUDED_WINDOW_CONFLICT",
                    )
                )
        return tuple(conflicts)
