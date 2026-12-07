"""Unit tests for spout_berth_search subpackage."""

import unittest

from silo_hopper_index.clog_abort_revoker import ClogAbortRevokerService
from silo_hopper_index.moisture_slot_idx import MoistureIndexPolicy, MoistureSlotIndexService
from silo_hopper_index.spout_berth_search import (
    BerthSearchQuery,
    RRFSearchConfig,
    SpoutBerthSearchService,
    inverse_propensity_weight,
)


def _build_lookup(config_hash: str = "cfg-s1"):
    idx = MoistureSlotIndexService(MoistureIndexPolicy(config_hash=config_hash))
    idx.seed_hoppers(
        [
            {
                "hopper_id": "S01-H01",
                "silo_id": "SILO-01",
                "spout_code": "SP-N1",
                "berth_lane": "NORTH-1",
                "cement_grade": "PO42.5",
                "moisture_pct": 0.25,
                "dew_margin_c": 6.5,
                "discharge_tph": 215.0,
                "booked_windows": [[480, 540]],
                "historical_rank": 1,
                "historical_completion": 0.95,
            },
            {
                "hopper_id": "S01-H02",
                "silo_id": "SILO-01",
                "spout_code": "SP-N2",
                "berth_lane": "NORTH-1",
                "cement_grade": "PO42.5",
                "moisture_pct": 0.30,
                "dew_margin_c": 6.0,
                "discharge_tph": 210.0,
                "booked_windows": [[600, 660]],
                "historical_rank": 8,
                "historical_completion": 0.94,
            },
            {
                "hopper_id": "S01-H03",
                "silo_id": "SILO-01",
                "spout_code": "SP-N3",
                "berth_lane": "NORTH-2",
                "cement_grade": "PO42.5",
                "moisture_pct": 0.32,
                "dew_margin_c": 5.8,
                "discharge_tph": 195.0,
                "booked_windows": [[300, 360]],
                "historical_rank": 4,
                "historical_completion": 0.90,
            },
            {
                "hopper_id": "S05-WET",
                "silo_id": "SILO-05",
                "spout_code": "SP-E1",
                "berth_lane": "NORTH-1",
                "cement_grade": "PO42.5",
                "moisture_pct": 1.20,
                "dew_margin_c": 1.0,
                "discharge_tph": 220.0,
                "booked_windows": [],
                "historical_rank": 2,
                "historical_completion": 0.80,
            },
        ],
        epoch_id=1,
    )
    return idx.lookup_epoch(1)


class TestSpoutBerthSearch(unittest.TestCase):
    """Verify RRF scale invariance, IPS tail boost, and half-open conflict filtering."""

    def test_rrf_ranking_invariant_to_lexical_score_scaling(self) -> None:
        lookup = _build_lookup("cfg-s1")
        revoker = ClogAbortRevokerService()
        query = BerthSearchQuery(
            query_id="Q-SCALE",
            canonical_grade="PO42.5",
            preferred_berth="NORTH-1",
            min_tph=150.0,
            max_moisture_pct=0.60,
            window_start=540,
            window_end=600,
            top_k=5,
        )
        svc_1x = SpoutBerthSearchService(RRFSearchConfig(lexical_scale_multiplier=1.0, config_hash="cfg-s1"))
        svc_1000x = SpoutBerthSearchService(RRFSearchConfig(lexical_scale_multiplier=1000.0, config_hash="cfg-s1"))

        res_1x = svc_1x.search(query, lookup, revoker)
        res_1000x = svc_1000x.search(query, lookup, revoker)

        self.assertEqual([h.hopper_id for h in res_1x.hits], [h.hopper_id for h in res_1000x.hits])
        self.assertAlmostEqual(res_1x.hits[0].rrf_score, res_1000x.hits[0].rrf_score, places=9)

    def test_ips_debiasing_lifts_tail_high_completion_hopper(self) -> None:
        self.assertGreater(inverse_propensity_weight(8), inverse_propensity_weight(1))
        lookup = _build_lookup("cfg-s1")
        revoker = ClogAbortRevokerService()
        svc = SpoutBerthSearchService(RRFSearchConfig(config_hash="cfg-s1"))
        # Window [540, 600) avoids S01-H01 booked [480, 540) and S01-H02 booked [600, 660).
        query = BerthSearchQuery(
            query_id="Q-IPS",
            canonical_grade="PO42.5",
            preferred_berth="NORTH-1",
            min_tph=150.0,
            max_moisture_pct=0.60,
            window_start=540,
            window_end=600,
            top_k=5,
        )
        res = svc.search(query, lookup, revoker)
        hit_ids = [h.hopper_id for h in res.hits]
        # S01-H02 (rank 8, high completion 0.94, berth NORTH-1) beats S01-H03 (NORTH-2).
        self.assertEqual(hit_ids[0], "S01-H02")
        self.assertEqual(res.hits[0].ips_rank, 1)

    def test_booked_window_and_clog_tombstone_exclusion(self) -> None:
        lookup = _build_lookup("cfg-s1")
        revoker = ClogAbortRevokerService()
        revoker.register_abort_events(
            [
                {
                    "tombstone_id": "TB-S1",
                    "hopper_id": "S01-H03",
                    "reason_code": "CLOG_ARCH",
                    "severity": "MINOR",
                    "window_start": 480,
                    "window_end": 540,
                }
            ],
            current_epoch=1,
        )
        svc = SpoutBerthSearchService(RRFSearchConfig(config_hash="cfg-s1"))
        query = BerthSearchQuery(
            query_id="Q-EXCL",
            canonical_grade="PO42.5",
            preferred_berth="NORTH-1",
            min_tph=150.0,
            max_moisture_pct=0.60,
            window_start=480,
            window_end=540,
            top_k=5,
        )
        res = svc.search(query, lookup, revoker)
        excluded_map = {e.hopper_id: e.reason_code for e in res.excluded}
        self.assertEqual(excluded_map["S01-H01"], "EXCLUDED_WINDOW_CONFLICT")
        self.assertEqual(excluded_map["S01-H03"], "EXCLUDED_CLOG_ARCH")
        self.assertEqual(excluded_map["S05-WET"], "EXCLUDED_WET_MOISTURE")
        self.assertEqual([h.hopper_id for h in res.hits], ["S01-H02"])

    def test_config_hash_change_evicts_cached_queries(self) -> None:
        lookup = _build_lookup("cfg-s1")
        revoker = ClogAbortRevokerService()
        svc = SpoutBerthSearchService(RRFSearchConfig(config_hash="cfg-s1"))
        query = BerthSearchQuery(
            query_id="Q-CACHE",
            canonical_grade="PO42.5",
            preferred_berth="NORTH-1",
            min_tph=150.0,
            max_moisture_pct=0.60,
            window_start=540,
            window_end=600,
        )
        first = svc.search(query, lookup, revoker)
        second = svc.search(query, lookup, revoker)
        self.assertFalse(first.cache_hit)
        self.assertTrue(second.cache_hit)

        evicted = svc.invalidate_on_config_change(RRFSearchConfig(config_hash="cfg-s2"))
        self.assertEqual(evicted, 1)
        self.assertEqual(svc.invalidated_count, 1)

        stale_attempt = svc.search(query, lookup, revoker)
        self.assertEqual(stale_attempt.status, "STALE_CONFIG_HASH")

    def test_empty_candidate_pool_returns_clean_status(self) -> None:
        lookup = _build_lookup("cfg-s1")
        revoker = ClogAbortRevokerService()
        svc = SpoutBerthSearchService(RRFSearchConfig(config_hash="cfg-s1"))
        query = BerthSearchQuery(
            query_id="Q-EMPTY",
            canonical_grade="PSA32.5",
            preferred_berth="WEST-1",
            min_tph=260.0,
            max_moisture_pct=0.10,
            window_start=480,
            window_end=540,
        )
        res = svc.search(query, lookup, revoker)
        self.assertEqual(res.status, "EMPTY_CANDIDATE_POOL")
        self.assertEqual(res.hits, ())

    def test_invalid_search_window_rejected(self) -> None:
        lookup = _build_lookup("cfg-s1")
        revoker = ClogAbortRevokerService()
        svc = SpoutBerthSearchService(RRFSearchConfig(config_hash="cfg-s1"))
        query = BerthSearchQuery(
            query_id="Q-BAD-WIN",
            canonical_grade="PO42.5",
            preferred_berth="NORTH-1",
            min_tph=150.0,
            max_moisture_pct=0.60,
            window_start=600,
            window_end=600,
        )
        res = svc.search(query, lookup, revoker)
        self.assertEqual(res.status, "INVALID_WINDOW")


if __name__ == "__main__":
    unittest.main()
