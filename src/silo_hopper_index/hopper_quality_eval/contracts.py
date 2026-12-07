"""Data contracts for offline retrieval evaluation probes with empty-pool and zero-positive guards."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, FrozenSet, Literal, Tuple

EvalQueryStatus = Literal[
    "OK",
    "EVAL_EMPTY_POOL",
    "EVAL_NO_POSITIVES",
    "EVAL_EMPTY_BOTH",
]


@dataclass(frozen=True)
class QueryJudgmentSpec:
    """Ground-truth relevance specification for a dispatcher search query."""

    query_id: str
    ranked_hopper_ids: Tuple[str, ...]
    relevant_hopper_ids: FrozenSet[str]
    k: int = 5


@dataclass(frozen=True)
class QueryEvalOutcome:
    """Single-query evaluation metrics and explicit degenerate-state status code."""

    query_id: str
    status: EvalQueryStatus
    k: int
    retrieved_count: int
    positive_count: int
    recall_at_k: float
    mrr: float
    ndcg_at_k: float
    included_in_macro_mean: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize per-query metric outcome."""
        return {
            "query_id": self.query_id,
            "status": self.status,
            "k": self.k,
            "retrieved_count": self.retrieved_count,
            "positive_count": self.positive_count,
            "recall_at_k": round(self.recall_at_k, 6),
            "mrr": round(self.mrr, 6),
            "ndcg_at_k": round(self.ndcg_at_k, 6),
            "included_in_macro_mean": self.included_in_macro_mean,
        }


@dataclass(frozen=True)
class EvalWorkloadReport:
    """Aggregated evaluation report across a workload of hopper retrieval queries."""

    status: str
    total_queries: int
    scorable_queries: int
    empty_pool_count: int
    zero_positive_count: int
    mean_recall_at_k: float
    mean_mrr: float
    mean_ndcg_at_k: float
    positive_hit_rate: float
    outcomes: Tuple[QueryEvalOutcome, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize aggregated evaluation report."""
        return {
            "status": self.status,
            "total_queries": self.total_queries,
            "scorable_queries": self.scorable_queries,
            "empty_pool_count": self.empty_pool_count,
            "zero_positive_count": self.zero_positive_count,
            "mean_recall_at_k": round(self.mean_recall_at_k, 6),
            "mean_mrr": round(self.mean_mrr, 6),
            "mean_ndcg_at_k": round(self.mean_ndcg_at_k, 6),
            "positive_hit_rate": round(self.positive_hit_rate, 6),
            "outcomes": [o.to_dict() for o in self.outcomes],
        }
