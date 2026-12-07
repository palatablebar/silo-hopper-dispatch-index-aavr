"""Unit tests for silo_load_scorer subpackage."""

import math
import unittest

from silo_hopper_index.silo_load_scorer import (
    LoadCandidateSample,
    ScorerPolicy,
    SiloLoadScorerService,
    WelfordRunningStat,
    stable_sigmoid,
)


class TestSiloLoadScorer(unittest.TestCase):
    """Verify Welford numerical stability, batch invariance, and OOD rejection."""

    def test_welford_large_offset_avoids_catastrophic_cancellation(self) -> None:
        stat = WelfordRunningStat("silo_weight_offset", eps=1e-8)
        offset = 1e8
        values = [offset + 1.0, offset + 2.0, offset + 3.0, offset + 4.0]
        for v in values:
            stat.update(v)
        snap = stat.snapshot()
        self.assertAlmostEqual(snap.mean, offset + 2.5, places=6)
        self.assertAlmostEqual(snap.variance, 5.0 / 3.0, places=6)
        self.assertTrue(math.isfinite(snap.std))
        self.assertGreater(snap.std, 0.0)

    def test_welford_zero_variance_constant_feature_safe(self) -> None:
        stat = WelfordRunningStat("constant_metric", eps=1e-8)
        for _ in range(10):
            stat.update(42.5)
        snap = stat.snapshot()
        self.assertEqual(snap.variance, 0.0)
        self.assertAlmostEqual(snap.std, math.sqrt(1e-8), places=12)
        z = stat.standardize(42.5)
        self.assertEqual(z, 0.0)

    def test_batch_invariance_single_vs_mixed_padded_batch(self) -> None:
        scorer = SiloLoadScorerService(ScorerPolicy(welford_eps=1e-8, ood_energy_threshold=8.0))
        scorer.fit_baseline(
            [
                {"discharge_tph": 200.0, "moisture_pct": 0.28, "dew_margin_c": 6.0, "baghouse_dp_kpa": 1.2, "silo_head_m": 18.0},
                {"discharge_tph": 220.0, "moisture_pct": 0.24, "dew_margin_c": 6.8, "baghouse_dp_kpa": 1.1, "silo_head_m": 20.0},
                {"discharge_tph": 185.0, "moisture_pct": 0.34, "dew_margin_c": 5.2, "baghouse_dp_kpa": 1.4, "silo_head_m": 16.0},
            ]
        )
        probe_a = LoadCandidateSample("TRK-1", "S01-H01", 210.0, 0.27, 6.4, 1.22, 19.0)
        probe_b = LoadCandidateSample("TRK-2", "S02-H01", 160.0, 0.45, 4.1, 1.55, 13.0)
        pad_slot = LoadCandidateSample("PAD-0", "PAD", 0.0, 0.0, 0.0, 0.0, 0.0, is_padded=True)

        single_a = scorer.score_single(probe_a)
        single_b = scorer.score_single(probe_b)
        batch_cards = scorer.score_batch([probe_a, pad_slot, probe_b, pad_slot])

        self.assertAlmostEqual(single_a.raw_logit, batch_cards[0].raw_logit, places=12)
        self.assertAlmostEqual(single_a.calibrated_prob, batch_cards[0].calibrated_prob, places=12)
        self.assertAlmostEqual(single_b.raw_logit, batch_cards[2].raw_logit, places=12)
        self.assertAlmostEqual(single_b.calibrated_prob, batch_cards[2].calibrated_prob, places=12)
        self.assertTrue(batch_cards[1].is_padded)
        self.assertEqual(batch_cards[1].rejection_reason, "PADDED_SLOT_MASKED")

    def test_ood_abnormal_vehicle_telemetry_rejected(self) -> None:
        scorer = SiloLoadScorerService(ScorerPolicy(ood_energy_threshold=5.0))
        scorer.fit_baseline(
            [
                {"discharge_tph": 205.0, "moisture_pct": 0.28, "dew_margin_c": 6.0, "baghouse_dp_kpa": 1.25, "silo_head_m": 18.0},
                {"discharge_tph": 212.0, "moisture_pct": 0.30, "dew_margin_c": 5.6, "baghouse_dp_kpa": 1.30, "silo_head_m": 19.0},
                {"discharge_tph": 198.0, "moisture_pct": 0.26, "dew_margin_c": 6.3, "baghouse_dp_kpa": 1.20, "silo_head_m": 17.5},
            ]
        )
        extreme_truck = LoadCandidateSample("TRK-OOD", "S01-H01", 490.0, 3.60, 0.5, 4.80, 2.0)
        card = scorer.score_single(extreme_truck)
        self.assertTrue(card.is_ood_rejected)
        self.assertEqual(card.calibrated_prob, 0.0)
        self.assertEqual(card.rejection_reason, "ERR_OOD_VEHICLE_TELEMETRY")

    def test_negative_dew_margin_or_physical_sensor_triggers_ood(self) -> None:
        scorer = SiloLoadScorerService()
        scorer.fit_baseline(
            [
                {"discharge_tph": 200.0, "moisture_pct": 0.30, "dew_margin_c": 6.0, "baghouse_dp_kpa": 1.3, "silo_head_m": 18.0},
                {"discharge_tph": 210.0, "moisture_pct": 0.28, "dew_margin_c": 6.4, "baghouse_dp_kpa": 1.2, "silo_head_m": 19.0},
            ]
        )
        condensing = LoadCandidateSample("TRK-DEW", "S01-H01", 205.0, 0.29, -1.5, 1.25, 18.5)
        card = scorer.score_single(condensing)
        self.assertTrue(card.is_ood_rejected)
        self.assertEqual(card.rejection_reason, "ERR_OOD_DEW_CONDENSATION_RISK")

    def test_stable_sigmoid_extreme_logits_no_overflow(self) -> None:
        self.assertEqual(stable_sigmoid(500.0), 1.0)
        p_neg = stable_sigmoid(-500.0)
        self.assertTrue(math.isfinite(p_neg))
        self.assertGreaterEqual(p_neg, 0.0)
        self.assertLess(p_neg, 1e-100)


if __name__ == "__main__":
    unittest.main()
