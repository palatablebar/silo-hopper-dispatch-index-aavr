"""Unit tests for clog_abort_revoker subpackage."""

import unittest

from silo_hopper_index.clog_abort_revoker import (
    ClogAbortRevokerService,
    HalfOpenSlot,
    aggregate_non_overlapping_minutes,
    half_open_overlap,
    validate_half_open_slot,
)


class TestClogAbortRevoker(unittest.TestCase):
    """Verify half-open loading windows [start, end) and clog tombstone revocation."""

    def test_half_open_adjacent_windows_non_overlapping(self) -> None:
        slot_a = validate_half_open_slot(480, 540, "shift-1")
        slot_b = validate_half_open_slot(540, 600, "shift-2")
        self.assertIsNone(half_open_overlap(slot_a, slot_b))
        self.assertEqual(aggregate_non_overlapping_minutes([slot_a, slot_b]), 120)

    def test_half_open_inverted_and_zero_length_rejected(self) -> None:
        with self.assertRaises(ValueError):
            validate_half_open_slot(540, 540)
        with self.assertRaises(ValueError):
            validate_half_open_slot(600, 540)

    def test_aggregate_overlapping_slots_merges_without_double_count(self) -> None:
        slots = [
            HalfOpenSlot(480, 540),
            HalfOpenSlot(510, 570),
            HalfOpenSlot(570, 600),
        ]
        self.assertEqual(aggregate_non_overlapping_minutes(slots), 120)

    def test_tombstone_blocks_only_overlapping_half_open_requests(self) -> None:
        revoker = ClogAbortRevokerService(auto_rollback_critical_count=1)
        decision = revoker.register_abort_events(
            [
                {
                    "tombstone_id": "TB-01",
                    "hopper_id": "S01-H02",
                    "reason_code": "CLOG_ARCH",
                    "severity": "CRITICAL",
                    "window_start": 480,
                    "window_end": 540,
                }
            ],
            current_epoch=2,
        )
        self.assertTrue(decision.rollback_recommended)
        self.assertEqual(len(decision.applied_tombstones), 1)

        # Adjacent slot [540, 600) must NOT conflict with [480, 540).
        adj_conflicts = revoker.check_window_conflicts("S01-H02", HalfOpenSlot(540, 600))
        self.assertEqual(adj_conflicts, ())

        # Overlapping slot [539, 600) MUST conflict at [539, 540).
        ov_conflicts = revoker.check_window_conflicts("S01-H02", HalfOpenSlot(539, 600))
        self.assertEqual(len(ov_conflicts), 1)
        self.assertEqual((ov_conflicts[0].overlap_start, ov_conflicts[0].overlap_end), (539, 540))
        self.assertEqual(ov_conflicts[0].reason_code, "EXCLUDED_CLOG_ARCH")

    def test_major_threshold_triggers_rollback_recommendation(self) -> None:
        revoker = ClogAbortRevokerService(auto_rollback_critical_count=1, auto_rollback_major_count=2)
        d1 = revoker.register_abort_events(
            [
                {
                    "tombstone_id": "TB-MAJ-1",
                    "hopper_id": "S01-H01",
                    "reason_code": "CAKING_BLOCK",
                    "severity": "MAJOR",
                    "window_start": 300,
                    "window_end": 360,
                }
            ],
            current_epoch=2,
        )
        self.assertFalse(d1.rollback_recommended)

        d2 = revoker.register_abort_events(
            [
                {
                    "tombstone_id": "TB-MAJ-2",
                    "hopper_id": "S01-H02",
                    "reason_code": "BAGHOUSE_FAULT",
                    "severity": "MAJOR",
                    "window_start": 360,
                    "window_end": 420,
                }
            ],
            current_epoch=2,
        )
        self.assertTrue(d2.rollback_recommended)
        self.assertIn("ROLLBACK_MAJOR_THRESHOLD", d2.rollback_reason)

    def test_clear_tombstone_and_clear_epoch_tombstones(self) -> None:
        revoker = ClogAbortRevokerService()
        revoker.register_abort_events(
            [
                {
                    "tombstone_id": "TB-CLR-1",
                    "hopper_id": "S02-H01",
                    "reason_code": "SPOUT_JAM",
                    "severity": "MINOR",
                    "window_start": 100,
                    "window_end": 160,
                },
                {
                    "tombstone_id": "TB-CLR-2",
                    "hopper_id": "S02-H02",
                    "reason_code": "CLOG_ARCH",
                    "severity": "MINOR",
                    "window_start": 100,
                    "window_end": 160,
                },
            ],
            current_epoch=3,
        )
        self.assertTrue(revoker.clear_tombstone("TB-CLR-1"))
        self.assertFalse(revoker.clear_tombstone("TB-CLR-1"))
        self.assertEqual(len(revoker.active_tombstones()), 1)
        self.assertEqual(revoker.clear_epoch_tombstones(3), 1)
        self.assertEqual(len(revoker.active_tombstones()), 0)


if __name__ == "__main__":
    unittest.main()
