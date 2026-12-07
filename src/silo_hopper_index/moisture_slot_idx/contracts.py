"""Data contracts for moisture-proof cement grade and flow-rate inverted segments."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Mapping, Optional, Tuple


@dataclass(frozen=True)
class MoistureIndexPolicy:
    """Thresholds governing moisture-proof tiering and flow-rate bucketing."""

    dry_seal_max_pct: float = 0.35
    guard_a_max_pct: float = 0.65
    humid_warn_max_pct: float = 0.95
    min_dew_margin_c: float = 2.5
    high_tph_min: float = 180.0
    mid_tph_min: float = 100.0
    config_hash: str = "default-moisture-cfg"

    @classmethod
    def from_policy_dict(cls, raw: Mapping[str, Any], config_hash: str) -> "MoistureIndexPolicy":
        """Construct policy object from silo_policy.json fields."""
        m = raw.get("moisture_thresholds", {})
        f = raw.get("flow_buckets_tph", {})
        return cls(
            dry_seal_max_pct=float(m.get("dry_seal_max_pct", 0.35)),
            guard_a_max_pct=float(m.get("guard_a_max_pct", 0.65)),
            humid_warn_max_pct=float(m.get("humid_warn_max_pct", 0.95)),
            min_dew_margin_c=float(m.get("min_dew_margin_c", 2.5)),
            high_tph_min=float(f.get("high_min", 180.0)),
            mid_tph_min=float(f.get("mid_min", 100.0)),
            config_hash=config_hash,
        )


@dataclass(frozen=True)
class HopperIndexDoc:
    """Indexed representation of a bulk cement silo hopper loading profile."""

    hopper_id: str
    silo_id: str
    spout_code: str
    berth_lane: str
    canonical_grade: str
    moisture_pct: Optional[float]
    dew_margin_c: Optional[float]
    moisture_tier: str
    flow_bucket: str
    discharge_tph: float
    baghouse_dp_kpa: float
    silo_head_m: float
    booked_windows: Tuple[Tuple[int, int], ...]
    efficiency_vector: Tuple[float, float, float, float]
    historical_rank: int
    historical_completion: float
    epoch_id: int
    config_hash: str

    def terms(self) -> Tuple[str, ...]:
        """Return inverted index term keys associated with this hopper."""
        return (
            f"grade:{self.canonical_grade}",
            f"moisture:{self.moisture_tier}",
            f"flow:{self.flow_bucket}",
            f"berth:{self.berth_lane}",
            f"silo:{self.silo_id}",
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize indexed hopper document to dictionary."""
        return {
            "hopper_id": self.hopper_id,
            "silo_id": self.silo_id,
            "spout_code": self.spout_code,
            "berth_lane": self.berth_lane,
            "canonical_grade": self.canonical_grade,
            "moisture_pct": self.moisture_pct,
            "dew_margin_c": self.dew_margin_c,
            "moisture_tier": self.moisture_tier,
            "flow_bucket": self.flow_bucket,
            "discharge_tph": self.discharge_tph,
            "baghouse_dp_kpa": self.baghouse_dp_kpa,
            "silo_head_m": self.silo_head_m,
            "booked_windows": [list(w) for w in self.booked_windows],
            "efficiency_vector": list(self.efficiency_vector),
            "historical_rank": self.historical_rank,
            "historical_completion": self.historical_completion,
            "epoch_id": self.epoch_id,
            "config_hash": self.config_hash,
        }


@dataclass(frozen=True)
class PostingEntry:
    """Single posting inside an inverted segment."""

    hopper_id: str
    term_weight: float
    epoch_id: int


@dataclass
class InvertedSegment:
    """Immutable-on-seal incremental inverted segment bound to an epoch and config_hash."""

    segment_id: str
    epoch_id: int
    config_hash: str
    docs: Dict[str, HopperIndexDoc] = field(default_factory=dict)
    postings: Dict[str, Dict[str, PostingEntry]] = field(default_factory=dict)
    invalidated: bool = False
    invalidation_reason: str = ""


@dataclass(frozen=True)
class SegmentLookupResult:
    """Result returned by inverted index query across active valid segments."""

    status: str
    epoch_id: int
    config_hash: str
    docs: Dict[str, HopperIndexDoc]
    postings: Dict[str, Tuple[PostingEntry, ...]]
    stale_segments_skipped: int = 0
