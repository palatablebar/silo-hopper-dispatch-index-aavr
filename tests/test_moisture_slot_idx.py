"""Unit tests for moisture_slot_idx subpackage."""

import unittest

from silo_hopper_index.hopper_delta_intake import HopperDeltaIntakeService
from silo_hopper_index.moisture_slot_idx import (
    MoistureIndexPolicy,
    MoistureSlotIndexService,
    classify_flow_bucket,
    classify_moisture_tier,
)


class TestMoistureSlotIdx(unittest.TestCase):
    """Verify inverted segment construction, moisture tiering, and config_hash invalidation."""

    def test_moisture_tier_and_flow_bucketing(self) -> None:
        policy = MoistureIndexPolicy(config_hash="cfg-v1")
        self.assertEqual(classify_moisture_tier(0.25, 6.0, policy), "DRY_SEAL")
        self.assertEqual(classify_moisture_tier(0.55, 4.0, policy), "GUARD_A")
        self.assertEqual(classify_moisture_tier(0.85, 3.0, policy), "HUMID_WARN")
        self.assertEqual(classify_moisture_tier(1.10, 4.0, policy), "REJECT_WET")
        self.assertEqual(classify_moisture_tier(0.20, 1.5, policy), "REJECT_WET")
        self.assertEqual(classify_moisture_tier(None, 5.0, policy), "SENSOR_UNKNOWN")
        self.assertEqual(classify_flow_bucket(210.0, policy), "HIGH_TPH")
        self.assertEqual(classify_flow_bucket(135.0, policy), "MID_TPH")
        self.assertEqual(classify_flow_bucket(80.0, policy), "LOW_TPH")

    def test_seed_and_incremental_delta_postings(self) -> None:
        idx = MoistureSlotIndexService(MoistureIndexPolicy(config_hash="cfg-v1"))
        idx.seed_hoppers(
            [
                {
                    "hopper_id": "S01-H01",
                    "silo_id": "SILO-01",
                    "spout_code": "SP-N1",
                    "berth_lane": "NORTH-1",
                    "cement_grade": "PO42.5",
                    "moisture_pct": 0.26,
                    "dew_margin_c": 6.4,
                    "discharge_tph": 215.0,
                    "booked_windows": [[480, 540]],
                }
            ],
            epoch_id=1,
        )
        intake = HopperDeltaIntakeService()
        summary = intake.ingest_batch(
            [
                {
                    "event_id": "EV-M2-1",
                    "seq_no": 1,
                    "op": "UPSERT",
                    "hopper_id": "S02-H02",
                    "silo_id": "SILO-02",
                    "spout_code": "SP-S3",
                    "berth_lane": "SOUTH-1",
                    "cement_grade_raw": "高标号52.5",
                    "moisture_pct": 0.24,
                    "dew_margin_c": 7.0,
                    "discharge_tph": 225.0,
                    "window_start": 540,
                    "window_end": 600,
                }
            ]
        )
        idx.apply_deltas(summary.accepted, epoch_id=2)
        res = idx.lookup_epoch(2)
        self.assertEqual(res.status, "OK")
        self.assertIn("S01-H01", res.docs)
        self.assertIn("S02-H02", res.docs)
        self.assertIn("grade:PO52.5", res.postings)
        self.assertEqual(res.postings["grade:PO52.5"][0].hopper_id, "S02-H02")

    def test_revoke_delta_removes_hopper_from_segment(self) -> None:
        idx = MoistureSlotIndexService(MoistureIndexPolicy(config_hash="cfg-v1"))
        idx.seed_hoppers(
            [
                {
                    "hopper_id": "S01-H01",
                    "cement_grade": "PO42.5",
                    "moisture_pct": 0.28,
                    "dew_margin_c": 6.0,
                    "discharge_tph": 200.0,
                }
            ],
            epoch_id=1,
        )
        intake = HopperDeltaIntakeService()
        summary = intake.ingest_batch(
            [
                {
                    "event_id": "EV-REV-1",
                    "seq_no": 2,
                    "op": "REVOKE",
                    "hopper_id": "S01-H01",
                    "cement_grade_raw": "PO42.5",
                    "discharge_tph": 0.0,
                    "window_start": 480,
                    "window_end": 540,
                }
            ]
        )
        idx.apply_deltas(summary.accepted, epoch_id=2)
        res = idx.lookup_epoch(2)
        self.assertEqual(res.status, "OK")
        self.assertNotIn("S01-H01", res.docs)

    def test_config_hash_invalidation_blocks_stale_segments(self) -> None:
        idx = MoistureSlotIndexService(MoistureIndexPolicy(dry_seal_max_pct=0.35, config_hash="cfg-old"))
        idx.seed_hoppers(
            [
                {
                    "hopper_id": "S01-H01",
                    "cement_grade": "PO42.5",
                    "moisture_pct": 0.33,
                    "dew_margin_c": 6.0,
                    "discharge_tph": 200.0,
                }
            ],
            epoch_id=1,
        )
        self.assertEqual(idx.lookup_epoch(1).status, "OK")

        new_policy = MoistureIndexPolicy(dry_seal_max_pct=0.30, config_hash="cfg-new")
        invalidated = idx.invalidate_on_config_change(new_policy)
        self.assertEqual(invalidated, 1)

        stale_lookup = idx.lookup_epoch(1)
        self.assertEqual(stale_lookup.status, "STALE_CONFIG_HASH")
        self.assertEqual(stale_lookup.stale_segments_skipped, 1)

        idx.rebuild_epoch_from_current(1)
        rebuilt_lookup = idx.lookup_epoch(1)
        self.assertEqual(rebuilt_lookup.status, "OK")
        self.assertEqual(rebuilt_lookup.docs["S01-H01"].moisture_tier, "GUARD_A")

    def test_empty_epoch_lookup_returns_explicit_status(self) -> None:
        idx = MoistureSlotIndexService(MoistureIndexPolicy(config_hash="cfg-v1"))
        res = idx.lookup_epoch(99)
        self.assertEqual(res.status, "EMPTY_EPOCH")
        self.assertEqual(res.docs, {})

    def test_adjacent_booked_windows_deduped_and_sorted(self) -> None:
        idx = MoistureSlotIndexService(MoistureIndexPolicy(config_hash="cfg-v1"))
        intake = HopperDeltaIntakeService()
        summary = intake.ingest_batch(
            [
                {
                    "event_id": "EV-W2",
                    "seq_no": 1,
                    "op": "UPSERT",
                    "hopper_id": "S03-H01",
                    "cement_grade_raw": "PO42.5",
                    "moisture_pct": 0.30,
                    "dew_margin_c": 5.5,
                    "discharge_tph": 190.0,
                    "window_start": 540,
                    "window_end": 600,
                },
                {
                    "event_id": "EV-W1",
                    "seq_no": 2,
                    "op": "UPSERT",
                    "hopper_id": "S03-H01",
                    "cement_grade_raw": "PO42.5",
                    "moisture_pct": 0.30,
                    "dew_margin_c": 5.5,
                    "discharge_tph": 190.0,
                    "window_start": 480,
                    "window_end": 540,
                },
            ]
        )
        idx.apply_deltas(summary.accepted, epoch_id=1)
        res = idx.lookup_epoch(1)
        self.assertEqual(res.docs["S03-H01"].booked_windows, ((480, 540), (540, 600)))


if __name__ == "__main__":
    unittest.main()
