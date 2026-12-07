"""Offline quality evaluation probe computing Recall@K, MRR, and NDCG@K safely."""

from __future__ import annotations

import math
from typing import FrozenSet, Iterable, List, Sequence

from silo_hopper_index.spout_berth_search.contracts import BerthSearchResult

from .contracts import (
    EvalQueryStatus,
    EvalWorkloadReport,
    QueryEvalOutcome,
    QueryJudgmentSpec,
)


def compute_recall_at_k(
    ranked_ids: Sequence[str],
    relevant_ids: FrozenSet[str],
    k: int,
) -> float:
    """Compute Recall@K with zero-positive denominator protection."""
    if not relevant_ids or k <= 0 or not ranked_ids:
        return 0.0
    top_k = ranked_ids[:k]
    hits = sum(1 for item in top_k if item in relevant_ids)
    return hits / len(relevant_ids)


def compute_reciprocal_rank(
    ranked_ids: Sequence[str],
    relevant_ids: FrozenSet[str],
    k: int,
) -> float:
    """Compute reciprocal rank of first relevant item within top K."""
    if not relevant_ids or k <= 0 or not ranked_ids:
        return 0.0
    for idx, item in enumerate(ranked_ids[:k], start=1):
        if item in relevant_ids:
            return 1.0 / idx
    return 0.0


def compute_ndcg_at_k(
    ranked_ids: Sequence[str],
    relevant_ids: FrozenSet[str],
    k: int,
) -> float:
    """Compute binary-relevance NDCG@K with zero-IDCG division guard."""
    if not relevant_ids or k <= 0 or not ranked_ids:
        return 0.0
    top_k = ranked_ids[:k]
    dcg = 0.0
    for idx, item in enumerate(top_k, start=1):
        if item in relevant_ids:
            dcg += 1.0 / math.log2(idx + 1)
    ideal_hits = min(k, len(relevant_ids))
    if ideal_hits == 0:
        return 0.0
    idcg = sum(1.0 / math.log2(idx + 1) for idx in range(1, ideal_hits + 1))
    if idcg <= 1e-12:
        return 0.0
    return dcg / idcg


class HopperQualityEvalService:
    """Evaluates hopper retrieval workloads without 0/0 crashes or empty-bucket metric inflation."""

    def evaluate_query(self, spec: QueryJudgmentSpec) -> QueryEvalOutcome:
        """Score a single query and assign explicit status codes for empty pool or zero positives."""
        k = max(1, spec.k)
        # Deduplicate ranked IDs preserving first-seen rank order to prevent duplicate rank inflation.
        seen = set()
        dedup_ranked: List[str] = []
        for hid in spec.ranked_hopper_ids:
            if hid not in seen:
                seen.add(hid)
                dedup_ranked.append(hid)

        retrieved_count = len(dedup_ranked)
        positive_count = len(spec.relevant_hopper_ids)

        if retrieved_count == 0 and positive_count == 0:
            return QueryEvalOutcome(
                query_id=spec.query_id,
                status="EVAL_EMPTY_BOTH",
                k=k,
                retrieved_count=0,
                positive_count=0,
                recall_at_k=0.0,
                mrr=0.0,
                ndcg_at_k=0.0,
                included_in_macro_mean=False,
            )
        if positive_count == 0:
            return QueryEvalOutcome(
                query_id=spec.query_id,
                status="EVAL_NO_POSITIVES",
                k=k,
                retrieved_count=retrieved_count,
                positive_count=0,
                recall_at_k=0.0,
                mrr=0.0,
                ndcg_at_k=0.0,
                included_in_macro_mean=False,
            )
        if retrieved_count == 0:
            return QueryEvalOutcome(
                query_id=spec.query_id,
                status="EVAL_EMPTY_POOL",
                k=k,
                retrieved_count=0,
                positive_count=positive_count,
                recall_at_k=0.0,
                mrr=0.0,
                ndcg_at_k=0.0,
                included_in_macro_mean=True,
            )

        status: EvalQueryStatus = "OK"
        return QueryEvalOutcome(
            query_id=spec.query_id,
            status=status,
            k=k,
            retrieved_count=retrieved_count,
            positive_count=positive_count,
            recall_at_k=compute_recall_at_k(dedup_ranked, spec.relevant_hopper_ids, k),
            mrr=compute_reciprocal_rank(dedup_ranked, spec.relevant_hopper_ids, k),
            ndcg_at_k=compute_ndcg_at_k(dedup_ranked, spec.relevant_hopper_ids, k),
            included_in_macro_mean=True,
        )

    def evaluate_search_results(
        self,
        paired_results: Iterable[tuple[BerthSearchResult, FrozenSet[str]]],
        k: int = 5,
    ) -> EvalWorkloadReport:
        """Evaluate a sequence of (BerthSearchResult, relevant_hopper_ids) pairs."""
        specs = [
            QueryJudgmentSpec(
                query_id=res.query_id,
                ranked_hopper_ids=tuple(hit.hopper_id for hit in res.hits),
                relevant_hopper_ids=relevant,
                k=k,
            )
            for res, relevant in paired_results
        ]
        return self.evaluate_workload(specs)

    def evaluate_workload(self, specs: Sequence[QueryJudgmentSpec]) -> EvalWorkloadReport:
        """Aggregate Recall@K, MRR, and NDCG@K across a workload safely."""
        if not specs:
            return EvalWorkloadReport(
                status="EVAL_EMPTY_WORKLOAD",
                total_queries=0,
                scorable_queries=0,
                empty_pool_count=0,
                zero_positive_count=0,
                mean_recall_at_k=0.0,
                mean_mrr=0.0,
                mean_ndcg_at_k=0.0,
                positive_hit_rate=0.0,
                outcomes=(),
            )

        outcomes = tuple(self.evaluate_query(spec) for spec in specs)
        empty_pool = sum(1 for o in outcomes if o.status in {"EVAL_EMPTY_POOL", "EVAL_EMPTY_BOTH"})
        zero_pos = sum(1 for o in outcomes if o.status in {"EVAL_NO_POSITIVES", "EVAL_EMPTY_BOTH"})
        scorable = [o for o in outcomes if o.included_in_macro_mean]

        if not scorable:
            return EvalWorkloadReport(
                status="EVAL_NO_SCORABLE_QUERIES",
                total_queries=len(outcomes),
                scorable_queries=0,
                empty_pool_count=empty_pool,
                zero_positive_count=zero_pos,
                mean_recall_at_k=0.0,
                mean_mrr=0.0,
                mean_ndcg_at_k=0.0,
                positive_hit_rate=0.0,
                outcomes=outcomes,
            )

        n = len(scorable)
        mean_recall = sum(o.recall_at_k for o in scorable) / n
        mean_mrr = sum(o.mrr for o in scorable) / n
        mean_ndcg = sum(o.ndcg_at_k for o in scorable) / n
        hit_rate = sum(1 for o in scorable if o.mrr > 0.0) / n

        overall_status = "OK" if empty_pool == 0 and zero_pos == 0 else "OK_WITH_DEGENERATE_QUERIES"
        return EvalWorkloadReport(
            status=overall_status,
            total_queries=len(outcomes),
            scorable_queries=n,
            empty_pool_count=empty_pool,
            zero_positive_count=zero_pos,
            mean_recall_at_k=mean_recall,
            mean_mrr=mean_mrr,
            mean_ndcg_at_k=mean_ndcg,
            positive_hit_rate=hit_rate,
            outcomes=outcomes,
        )
