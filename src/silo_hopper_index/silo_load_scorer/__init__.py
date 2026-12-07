"""Public interface for Welford online robust standardization, batch-invariant scoring, and OOD rejection."""

from .contracts import (
    DEFAULT_FEATURE_ORDER,
    LoadCandidateSample,
    LoadScoreCard,
    ScorerPolicy,
    WelfordFeatureStats,
)
from .service import SiloLoadScorerService, WelfordRunningStat, stable_sigmoid

__all__ = [
    "DEFAULT_FEATURE_ORDER",
    "LoadCandidateSample",
    "LoadScoreCard",
    "ScorerPolicy",
    "SiloLoadScorerService",
    "WelfordFeatureStats",
    "WelfordRunningStat",
    "stable_sigmoid",
]
