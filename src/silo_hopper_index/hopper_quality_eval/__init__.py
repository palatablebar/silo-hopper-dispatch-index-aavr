"""Public interface for offline hopper search quality evaluation (Recall@K, MRR, NDCG@K)."""

from .contracts import (
    EvalWorkloadReport,
    QueryEvalOutcome,
    QueryJudgmentSpec,
)
from .service import HopperQualityEvalService, compute_ndcg_at_k, compute_recall_at_k, compute_reciprocal_rank

__all__ = [
    "EvalWorkloadReport",
    "HopperQualityEvalService",
    "QueryEvalOutcome",
    "QueryJudgmentSpec",
    "compute_ndcg_at_k",
    "compute_recall_at_k",
    "compute_reciprocal_rank",
]
