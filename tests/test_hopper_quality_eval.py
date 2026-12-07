"""Unit tests for hopper_quality_eval subpackage."""

import unittest

from silo_hopper_index.hopper_quality_eval import (
    HopperQualityEvalService,
    QueryJudgmentSpec,
    compute_ndcg_at_k,
    compute_recall_at_k,
    compute_reciprocal_rank,
)


class TestHopperQualityEval(unittest.TestCase):
    """Verify Recall@K, MRR, NDCG@K, and empty-pool / zero-positive boundary safety."""

    def test_perfect_ranking_yields_unit_metrics(self) -> None:
        ranked = ("S01-H01", "S01-H03", "S02-H01")
        rel = frozenset({"S01-H01", "S01-H03"})
        self.assertAlmostEqual(compute_recall_at_k(ranked, rel, k=3), 1.0, places=6)
        self.assertAlmostEqual(compute_reciprocal_rank(ranked, rel, k=3), 1.0, places=6)
        self.assertAlmostEqual(compute_ndcg_at_k(ranked, rel, k=3), 1.0, places=6)

    def test_empty_candidate_pool_returns_safe_status_without_div_zero(self) -> None:
        svc = HopperQualityEvalService()
        outcome = svc.evaluate_query(
            QueryJudgmentSpec(
                query_id="Q-EMPTY-POOL",
                ranked_hopper_ids=(),
                relevant_hopper_ids=frozenset({"S01-H01"}),
                k=5,
            )
        )
        self.assertEqual(outcome.status, "EVAL_EMPTY_POOL")
        self.assertEqual(outcome.recall_at_k, 0.0)
        self.assertEqual(outcome.mrr, 0.0)
        self.assertEqual(outcome.ndcg_at_k, 0.0)
        self.assertTrue(outcome.included_in_macro_mean)

    def test_zero_positive_ground_truth_excluded_from_macro_denominator(self) -> None:
        svc = HopperQualityEvalService()
        report = svc.evaluate_workload(
            [
                QueryJudgmentSpec("Q-GOOD", ("S01-H01", "S01-H02"), frozenset({"S01-H01"}), k=5),
                QueryJudgmentSpec("Q-ZERO-POS", ("S01-H01",), frozenset(), k=5),
            ]
        )
        self.assertEqual(report.status, "OK_WITH_DEGENERATE_QUERIES")
        self.assertEqual(report.zero_positive_count, 1)
        self.assertEqual(report.scorable_queries, 1)
        self.assertAlmostEqual(report.mean_recall_at_k, 1.0, places=6)
        self.assertAlmostEqual(report.mean_mrr, 1.0, places=6)

    def test_all_zero_positive_workload_returns_no_scorable_status(self) -> None:
        svc = HopperQualityEvalService()
        report = svc.evaluate_workload(
            [
                QueryJudgmentSpec("Q-Z1", (), frozenset(), k=5),
                QueryJudgmentSpec("Q-Z2", ("S01-H01",), frozenset(), k=5),
            ]
        )
        self.assertEqual(report.status, "EVAL_NO_SCORABLE_QUERIES")
        self.assertEqual(report.scorable_queries, 0)
        self.assertEqual(report.mean_ndcg_at_k, 0.0)

    def test_duplicate_ranked_ids_deduplicated_before_scoring(self) -> None:
        svc = HopperQualityEvalService()
        outcome = svc.evaluate_query(
            QueryJudgmentSpec(
                query_id="Q-DEDUP",
                ranked_hopper_ids=("S01-H01", "S01-H01", "S01-H02"),
                relevant_hopper_ids=frozenset({"S01-H01", "S01-H02"}),
                k=3,
            )
        )
        self.assertEqual(outcome.retrieved_count, 2)
        self.assertAlmostEqual(outcome.recall_at_k, 1.0, places=6)
        self.assertAlmostEqual(outcome.ndcg_at_k, 1.0, places=6)

    def test_empty_workload_returns_clean_zero_report(self) -> None:
        svc = HopperQualityEvalService()
        report = svc.evaluate_workload([])
        self.assertEqual(report.status, "EVAL_EMPTY_WORKLOAD")
        self.assertEqual(report.total_queries, 0)
        self.assertEqual(report.positive_hit_rate, 0.0)


if __name__ == "__main__":
    unittest.main()
