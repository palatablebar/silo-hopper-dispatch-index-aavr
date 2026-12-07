"""Welford online robust standardization, batch-invariant scoring, and OOD vehicle rejection."""

from __future__ import annotations

import math
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from .contracts import (
    DEFAULT_FEATURE_ORDER,
    LoadCandidateSample,
    LoadScoreCard,
    ScorerPolicy,
    WelfordFeatureStats,
)

# Directional suitability weights over standardized features:
# higher discharge_tph, dew_margin_c, silo_head_m are positive; higher moisture_pct, baghouse_dp_kpa are negative.
_FEATURE_WEIGHTS: Dict[str, float] = {
    "discharge_tph": 0.95,
    "moisture_pct": -1.15,
    "dew_margin_c": 0.80,
    "baghouse_dp_kpa": -0.85,
    "silo_head_m": 0.45,
}


def stable_sigmoid(logit: float) -> float:
    """Overflow-safe logistic sigmoid for arbitrarily large positive or negative logits."""
    if logit >= 0.0:
        z = math.exp(-logit)
        return 1.0 / (1.0 + z)
    z = math.exp(logit)
    return z / (1.0 + z)


class WelfordRunningStat:
    """Single-pass numerically stable online mean and variance accumulator."""

    def __init__(self, feature_name: str, eps: float = 1e-8) -> None:
        self._name = feature_name
        self._eps = max(1e-12, eps)
        self._count = 0
        self._mean = 0.0
        self._m2 = 0.0

    def update(self, value: float) -> None:
        """Incorporate one finite scalar observation via Welford recurrence."""
        if not math.isfinite(value):
            raise ValueError(f"Non-finite value for feature {self._name}: {value}")
        self._count += 1
        delta = value - self._mean
        self._mean += delta / self._count
        delta2 = value - self._mean
        self._m2 += delta * delta2

    def variance(self) -> float:
        """Return non-negative sample variance guarded against negative floating-point noise."""
        if self._count <= 1:
            return 0.0
        return max(0.0, self._m2 / (self._count - 1))

    def std(self) -> float:
        """Return sqrt(variance + eps) with eps placed strictly inside the square root."""
        return math.sqrt(self.variance() + self._eps)

    def standardize(self, value: float) -> float:
        """Compute z-score using frozen mean and eps-guarded standard deviation."""
        if self._count == 0:
            return 0.0
        return (value - self._mean) / self.std()

    def snapshot(self) -> WelfordFeatureStats:
        """Return immutable WelfordFeatureStats snapshot."""
        var = self.variance()
        return WelfordFeatureStats(
            feature_name=self._name,
            count=self._count,
            mean=self._mean,
            m2=self._m2,
            variance=var,
            std=math.sqrt(var + self._eps),
        )


class SiloLoadScorerService:
    """Batch-invariant loading suitability scorer with Welford baseline and OOD rejection."""

    def __init__(self, policy: Optional[ScorerPolicy] = None) -> None:
        self._policy = policy or ScorerPolicy()
        self._stats: Dict[str, WelfordRunningStat] = {
            name: WelfordRunningStat(name, eps=self._policy.welford_eps)
            for name in DEFAULT_FEATURE_ORDER
        }

    @property
    def policy(self) -> ScorerPolicy:
        """Return active scorer policy."""
        return self._policy

    def update_policy(self, policy: ScorerPolicy) -> None:
        """Apply updated temperature/OOD thresholds while preserving fitted baseline statistics."""
        self._policy = policy

    def fit_baseline(self, baseline_rows: Iterable[Mapping[str, object]]) -> Dict[str, WelfordFeatureStats]:
        """Fit Welford running baseline statistics from healthy historical hopper telemetry."""
        self._stats = {
            name: WelfordRunningStat(name, eps=self._policy.welford_eps)
            for name in DEFAULT_FEATURE_ORDER
        }
        for row in baseline_rows:
            for name in DEFAULT_FEATURE_ORDER:
                raw_val = row.get(name)
                if raw_val is None:
                    continue
                self._stats[name].update(float(raw_val))
        return self.stats_snapshot()

    def stats_snapshot(self) -> Dict[str, WelfordFeatureStats]:
        """Return frozen Welford statistics per feature."""
        return {name: stat.snapshot() for name, stat in self._stats.items()}

    def _compute_ood_energy(self, zscores: Sequence[Tuple[str, float]], sample: LoadCandidateSample) -> Tuple[float, str]:
        if any(not math.isfinite(val) for _, val in zscores):
            return float("inf"), "ERR_NONFINITE_TELEMETRY"
        if sample.discharge_tph < 0.0 or sample.moisture_pct < 0.0 or sample.baghouse_dp_kpa < 0.0:
            return 99.0, "ERR_OOD_NEGATIVE_PHYSICAL_SENSOR"
        if sample.dew_margin_c < 0.0:
            return 50.0 + abs(sample.dew_margin_c), "ERR_OOD_DEW_CONDENSATION_RISK"
        mean_sq_z = sum(z * z for _, z in zscores) / max(1, len(zscores))
        if mean_sq_z > self._policy.ood_energy_threshold:
            return mean_sq_z, "ERR_OOD_VEHICLE_TELEMETRY"
        return mean_sq_z, ""

    def score_single(self, sample: LoadCandidateSample) -> LoadScoreCard:
        """Score a single candidate using frozen Welford stats independent of any batch context."""
        if sample.is_padded:
            return LoadScoreCard(
                sample_id=sample.sample_id,
                hopper_id=sample.hopper_id,
                raw_logit=0.0,
                calibrated_prob=0.0,
                ood_energy=0.0,
                is_ood_rejected=False,
                rejection_reason="PADDED_SLOT_MASKED",
                zscores=tuple((name, 0.0) for name in DEFAULT_FEATURE_ORDER),
                is_padded=True,
            )

        features = sample.as_feature_dict()
        zscores: List[Tuple[str, float]] = []
        raw_logit = 0.25  # prior operational bias
        for name in DEFAULT_FEATURE_ORDER:
            z = self._stats[name].standardize(features[name])
            zscores.append((name, z))
            raw_logit += _FEATURE_WEIGHTS[name] * z

        ood_energy, ood_reason = self._compute_ood_energy(zscores, sample)
        is_ood = bool(ood_reason)
        if is_ood:
            calibrated_prob = 0.0
        else:
            calibrated_prob = stable_sigmoid(raw_logit / self._policy.temperature)

        return LoadScoreCard(
            sample_id=sample.sample_id,
            hopper_id=sample.hopper_id,
            raw_logit=raw_logit,
            calibrated_prob=calibrated_prob,
            ood_energy=ood_energy,
            is_ood_rejected=is_ood,
            rejection_reason=ood_reason,
            zscores=tuple(zscores),
            is_padded=False,
        )

    def score_batch(self, batch: Sequence[LoadCandidateSample]) -> Tuple[LoadScoreCard, ...]:
        """Score a dynamically padded batch while preserving exact per-sample single-item invariance."""
        # Strictly evaluate each unmasked item against frozen Welford stats with zero cross-sample mixing.
        return tuple(self.score_single(item) for item in batch)
