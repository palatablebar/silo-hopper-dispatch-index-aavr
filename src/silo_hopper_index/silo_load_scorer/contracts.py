"""Data contracts for Welford telemetry normalization and batch-invariant load scoring."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Tuple

DEFAULT_FEATURE_ORDER: Tuple[str, ...] = (
    "discharge_tph",
    "moisture_pct",
    "dew_margin_c",
    "baghouse_dp_kpa",
    "silo_head_m",
)


@dataclass(frozen=True)
class ScorerPolicy:
    """Parameters governing Welford standardization, logit calibration, and OOD energy gate."""

    welford_eps: float = 1e-8
    ood_energy_threshold: float = 6.2
    temperature: float = 1.15
    min_baghouse_headroom_kpa: float = 0.4
    config_hash: str = "default-scorer-cfg"

    @classmethod
    def from_policy_dict(cls, raw: Mapping[str, Any], config_hash: str) -> "ScorerPolicy":
        """Construct ScorerPolicy from silo_policy.json fields."""
        sc = raw.get("scorer", {})
        return cls(
            welford_eps=max(1e-12, float(sc.get("welford_eps", 1e-8))),
            ood_energy_threshold=float(sc.get("ood_energy_threshold", 6.2)),
            temperature=max(0.05, float(sc.get("temperature", 1.15))),
            min_baghouse_headroom_kpa=float(sc.get("min_baghouse_headroom_kpa", 0.4)),
            config_hash=config_hash,
        )


@dataclass(frozen=True)
class WelfordFeatureStats:
    """Frozen single-pass Welford summary statistics for one telemetry feature."""

    feature_name: str
    count: int
    mean: float
    m2: float
    variance: float
    std: float


@dataclass(frozen=True)
class LoadCandidateSample:
    """Single truck/hopper pairing telemetry vector for inference scoring."""

    sample_id: str
    hopper_id: str
    discharge_tph: float
    moisture_pct: float
    dew_margin_c: float
    baghouse_dp_kpa: float
    silo_head_m: float
    is_padded: bool = False

    def as_feature_dict(self) -> dict[str, float]:
        """Extract ordered telemetry features as floats."""
        return {
            "discharge_tph": float(self.discharge_tph),
            "moisture_pct": float(self.moisture_pct),
            "dew_margin_c": float(self.dew_margin_c),
            "baghouse_dp_kpa": float(self.baghouse_dp_kpa),
            "silo_head_m": float(self.silo_head_m),
        }

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any], hopper_id: str = "TRUCK-PROBE") -> "LoadCandidateSample":
        """Build LoadCandidateSample from a dictionary payload."""
        return cls(
            sample_id=str(raw.get("vehicle_id", raw.get("sample_id", hopper_id))),
            hopper_id=str(raw.get("hopper_id", hopper_id)).upper(),
            discharge_tph=float(raw.get("discharge_tph", 180.0)),
            moisture_pct=float(raw.get("moisture_pct", 0.35)),
            dew_margin_c=float(raw.get("dew_margin_c", 5.0)),
            baghouse_dp_kpa=float(raw.get("baghouse_dp_kpa", 1.3)),
            silo_head_m=float(raw.get("silo_head_m", 16.0)),
            is_padded=bool(raw.get("is_padded", False)),
        )


@dataclass(frozen=True)
class LoadScoreCard:
    """Batch-invariant scoring output including calibrated probability and OOD flag."""

    sample_id: str
    hopper_id: str
    raw_logit: float
    calibrated_prob: float
    ood_energy: float
    is_ood_rejected: bool
    rejection_reason: str
    zscores: Tuple[Tuple[str, float], ...]
    is_padded: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Serialize score card for JSON responses."""
        return {
            "sample_id": self.sample_id,
            "hopper_id": self.hopper_id,
            "raw_logit": round(self.raw_logit, 6),
            "calibrated_prob": round(self.calibrated_prob, 6),
            "ood_energy": round(self.ood_energy, 6),
            "is_ood_rejected": self.is_ood_rejected,
            "rejection_reason": self.rejection_reason,
            "zscores": {k: round(v, 6) for k, v in self.zscores},
            "is_padded": self.is_padded,
        }
