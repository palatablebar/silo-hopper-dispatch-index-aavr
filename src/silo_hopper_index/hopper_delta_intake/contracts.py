"""Data contracts for bulk cement hopper loading schedule delta intake."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, FrozenSet, Literal, Mapping, Optional, Tuple

DeltaOp = Literal["INSERT", "UPSERT", "REVOKE"]
MetricState = Literal["VALID", "MISSING_SENTINEL", "MALFORMED"]

DEFAULT_NULL_SENTINELS: FrozenSet[str] = frozenset(
    {
        "",
        "-",
        "--",
        "N/A",
        "NA",
        "NULL",
        "NONE",
        "NAN",
        "未知",
        "待定",
        "缺测",
        "暂无",
    }
)


@dataclass(frozen=True)
class RawDeltaPayload:
    """Unvalidated incoming hopper schedule delta payload."""

    event_id: str
    seq_no: int
    op: str
    hopper_id: str
    silo_id: str
    spout_code: str
    berth_lane: str
    cement_grade_raw: str
    moisture_pct: Any
    dew_margin_c: Any
    discharge_tph: Any
    baghouse_dp_kpa: Any
    silo_head_m: Any
    window_start: int
    window_end: int
    historical_rank: int = 5
    historical_completion: float = 0.90

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> "RawDeltaPayload":
        """Build a RawDeltaPayload from a JSON-compatible dictionary."""
        return cls(
            event_id=str(raw.get("event_id", "")).strip(),
            seq_no=int(raw.get("seq_no", 0)),
            op=str(raw.get("op", "UPSERT")).strip().upper(),
            hopper_id=str(raw.get("hopper_id", "")).strip().upper(),
            silo_id=str(raw.get("silo_id", "")).strip().upper(),
            spout_code=str(raw.get("spout_code", "")).strip().upper(),
            berth_lane=str(raw.get("berth_lane", "")).strip().upper(),
            cement_grade_raw=str(raw.get("cement_grade_raw", raw.get("cement_grade", ""))).strip(),
            moisture_pct=raw.get("moisture_pct"),
            dew_margin_c=raw.get("dew_margin_c"),
            discharge_tph=raw.get("discharge_tph"),
            baghouse_dp_kpa=raw.get("baghouse_dp_kpa", 1.3),
            silo_head_m=raw.get("silo_head_m", 15.0),
            window_start=int(raw.get("window_start", 0)),
            window_end=int(raw.get("window_end", 0)),
            historical_rank=int(raw.get("historical_rank", 5)),
            historical_completion=float(raw.get("historical_completion", 0.90)),
        )


@dataclass(frozen=True)
class HopperDeltaRecord:
    """Normalized hopper loading schedule delta record ready for indexing."""

    event_id: str
    seq_no: int
    op: DeltaOp
    hopper_id: str
    silo_id: str
    spout_code: str
    berth_lane: str
    canonical_grade: str
    raw_grade: str
    moisture_pct: Optional[float]
    dew_margin_c: Optional[float]
    discharge_tph: float
    baghouse_dp_kpa: float
    silo_head_m: float
    window_start: int
    window_end: int
    historical_rank: int
    historical_completion: float
    content_digest: str
    missing_fields: Tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Serialize normalized delta record into a plain dictionary."""
        return {
            "event_id": self.event_id,
            "seq_no": self.seq_no,
            "op": self.op,
            "hopper_id": self.hopper_id,
            "silo_id": self.silo_id,
            "spout_code": self.spout_code,
            "berth_lane": self.berth_lane,
            "canonical_grade": self.canonical_grade,
            "raw_grade": self.raw_grade,
            "moisture_pct": self.moisture_pct,
            "dew_margin_c": self.dew_margin_c,
            "discharge_tph": self.discharge_tph,
            "baghouse_dp_kpa": self.baghouse_dp_kpa,
            "silo_head_m": self.silo_head_m,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "historical_rank": self.historical_rank,
            "historical_completion": self.historical_completion,
            "content_digest": self.content_digest,
            "missing_fields": list(self.missing_fields),
        }


@dataclass(frozen=True)
class DeltaQuarantineItem:
    """Rejected or conflicting delta record with structured reason code."""

    event_id: str
    hopper_id: str
    reason_code: str
    detail: str


@dataclass(frozen=True)
class IntakeBatchSummary:
    """Outcome summary for an ingested batch of hopper schedule deltas."""

    accepted: Tuple[HopperDeltaRecord, ...] = field(default_factory=tuple)
    quarantined: Tuple[DeltaQuarantineItem, ...] = field(default_factory=tuple)
    duplicate_event_ids: Tuple[str, ...] = field(default_factory=tuple)
    sentinel_missing_count: int = 0
    alias_merges_applied: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Serialize intake summary for CLI and REST responses."""
        return {
            "accepted_count": len(self.accepted),
            "quarantined_count": len(self.quarantined),
            "duplicate_count": len(self.duplicate_event_ids),
            "sentinel_missing_count": self.sentinel_missing_count,
            "alias_merges_applied": self.alias_merges_applied,
            "accepted": [item.to_dict() for item in self.accepted],
            "quarantined": [
                {
                    "event_id": q.event_id,
                    "hopper_id": q.hopper_id,
                    "reason_code": q.reason_code,
                    "detail": q.detail,
                }
                for q in self.quarantined
            ],
            "duplicate_event_ids": list(self.duplicate_event_ids),
        }
