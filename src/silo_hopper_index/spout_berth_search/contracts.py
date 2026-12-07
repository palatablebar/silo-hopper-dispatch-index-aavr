"""Data contracts for multi-path RRF retrieval and half-open loading slot filtering."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, Tuple


@dataclass(frozen=True)
class RRFSearchConfig:
    """Configuration for heterogeneous multi-path Reciprocal Rank Fusion and IPS debiasing."""

    rrf_k: int = 60
    lexical_weight: float = 1.0
    vector_weight: float = 1.0
    ips_weight: float = 0.85
    propensity_floor: float = 0.15
    lexical_scale_multiplier: float = 1.0
    config_hash: str = "default-search-cfg"

    @classmethod
    def from_policy_dict(cls, raw: Mapping[str, Any], config_hash: str) -> "RRFSearchConfig":
        """Build RRFSearchConfig from silo_policy.json fields."""
        rrf = raw.get("rrf", {})
        return cls(
            rrf_k=max(1, int(rrf.get("k", 60))),
            lexical_weight=float(rrf.get("lexical_weight", 1.0)),
            vector_weight=float(rrf.get("vector_weight", 1.0)),
            ips_weight=float(rrf.get("ips_weight", 0.85)),
            propensity_floor=max(0.05, float(rrf.get("propensity_floor", 0.15))),
            config_hash=config_hash,
        )


@dataclass(frozen=True)
class BerthSearchQuery:
    """Dispatcher search query for an available bulk cement loading hopper."""

    query_id: str
    canonical_grade: str
    preferred_berth: str
    min_tph: float
    max_moisture_pct: float
    window_start: int
    window_end: int
    top_k: int = 5


@dataclass(frozen=True)
class RetrievedHopperHit:
    """Single candidate hopper returned by multi-path RRF search."""

    hopper_id: str
    silo_id: str
    spout_code: str
    berth_lane: str
    canonical_grade: str
    moisture_tier: str
    discharge_tph: float
    rrf_score: float
    lexical_raw_score: float
    vector_cosine_score: float
    ips_debiased_score: float
    lexical_rank: int
    vector_rank: int
    ips_rank: int
    epoch_id: int

    def to_dict(self) -> dict[str, Any]:
        """Serialize retrieved candidate hit into JSON-friendly dictionary."""
        return {
            "hopper_id": self.hopper_id,
            "silo_id": self.silo_id,
            "spout_code": self.spout_code,
            "berth_lane": self.berth_lane,
            "canonical_grade": self.canonical_grade,
            "moisture_tier": self.moisture_tier,
            "discharge_tph": self.discharge_tph,
            "rrf_score": round(self.rrf_score, 8),
            "lexical_raw_score": round(self.lexical_raw_score, 6),
            "vector_cosine_score": round(self.vector_cosine_score, 6),
            "ips_debiased_score": round(self.ips_debiased_score, 6),
            "lexical_rank": self.lexical_rank,
            "vector_rank": self.vector_rank,
            "ips_rank": self.ips_rank,
            "epoch_id": self.epoch_id,
        }


@dataclass(frozen=True)
class ExclusionRecord:
    """Structured explanation for why a hopper was filtered out during search."""

    hopper_id: str
    reason_code: str
    detail: str


@dataclass(frozen=True)
class BerthSearchResult:
    """Complete search output including hits, exclusions, and cache status."""

    query_id: str
    status: str
    epoch_id: int
    config_hash: str
    cache_hit: bool
    hits: Tuple[RetrievedHopperHit, ...] = field(default_factory=tuple)
    excluded: Tuple[ExclusionRecord, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize search result payload."""
        return {
            "query_id": self.query_id,
            "status": self.status,
            "epoch_id": self.epoch_id,
            "config_hash": self.config_hash,
            "cache_hit": self.cache_hit,
            "hit_count": len(self.hits),
            "hits": [h.to_dict() for h in self.hits],
            "excluded": [
                {"hopper_id": e.hopper_id, "reason_code": e.reason_code, "detail": e.detail}
                for e in self.excluded
            ],
        }
