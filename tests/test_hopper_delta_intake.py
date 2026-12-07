"""Unit tests for hopper_delta_intake subpackage."""

import random
import unittest

from silo_hopper_index.hopper_delta_intake import (
    GradeAliasDisjointSet,
    HopperDeltaIntakeService,
    parse_nullable_metric,
)


class TestHopperDeltaIntake(unittest.TestCase):
    """Verify Disjoint-Set alias normalization, sentinel handling, and deduplication."""

    def test_union_find_alias_order_invariance(self) -> None:
        edges = [
            ("普硅42.5", "P.O 42.5"),
            ("42.5普通硅酸盐", "PO 42.5R"),
            ("P·O42.5", "普硅42.5"),
            ("高标号52.5", "P.O 52.5"),
            ("P·O52.5", "PO 52.5R"),
        ]
        dsu_forward = GradeAliasDisjointSet()
        for left, right in edges:
            dsu_forward.union(left, right)

        rng = random.Random(20261206)
        shuffled = list(edges)
        rng.shuffle(shuffled)
        dsu_shuffled = GradeAliasDisjointSet()
        for left, right in shuffled:
            dsu_shuffled.union(right, left)

        probes = ["普硅42.5", "42.5普通硅酸盐", "PO 42.5R", "P·O42.5", "高标号52.5", "P.O 52.5"]
        for probe in probes:
            self.assertEqual(dsu_forward.canonical(probe), dsu_shuffled.canonical(probe))
        self.assertEqual(dsu_forward.canonical("普硅42.5"), "PO42.5")
        self.assertEqual(dsu_forward.canonical("高标号52.5"), "PO52.5")

    def test_null_sentinel_three_state_distinction(self) -> None:
        for sentinel in ("-", "N/A", "NULL", "未知", "", None):
            state, val = parse_nullable_metric(sentinel)
            self.assertEqual(state, "MISSING_SENTINEL")
            self.assertIsNone(val)

        valid_state, valid_val = parse_nullable_metric("1,234.5")
        self.assertEqual(valid_state, "VALID")
        self.assertAlmostEqual(valid_val or 0.0, 1234.5, places=6)

        bad_state, bad_val = parse_nullable_metric("not-a-number")
        self.assertEqual(bad_state, "MALFORMED")
        self.assertIsNone(bad_val)

    def test_idempotent_duplicate_and_conflict_quarantine(self) -> None:
        svc = HopperDeltaIntakeService()
        ev = {
            "event_id": "EV-100",
            "seq_no": 1,
            "op": "UPSERT",
            "hopper_id": "S01-H01",
            "silo_id": "SILO-01",
            "spout_code": "SP-1",
            "berth_lane": "NORTH-1",
            "cement_grade_raw": "普硅42.5",
            "moisture_pct": 0.29,
            "dew_margin_c": 6.1,
            "discharge_tph": 210.0,
            "window_start": 480,
            "window_end": 540,
        }
        conflicting = dict(ev, discharge_tph=150.0)
        summary = svc.ingest_batch([ev, ev, conflicting])
        self.assertEqual(len(summary.accepted), 1)
        self.assertEqual(summary.duplicate_event_ids, ("EV-100",))
        self.assertEqual(len(summary.quarantined), 1)
        self.assertEqual(summary.quarantined[0].reason_code, "ERR_CONFLICTING_DELTA")

    def test_sentinel_fields_preserved_as_none_not_zero(self) -> None:
        svc = HopperDeltaIntakeService()
        ev = {
            "event_id": "EV-101",
            "seq_no": 2,
            "op": "INSERT",
            "hopper_id": "S04-H01",
            "silo_id": "SILO-04",
            "spout_code": "SP-E1",
            "berth_lane": "EAST-1",
            "cement_grade_raw": "复合42.5",
            "moisture_pct": "N/A",
            "dew_margin_c": "未知",
            "discharge_tph": 175.0,
            "window_start": 540,
            "window_end": 600,
        }
        summary = svc.ingest_batch([ev])
        self.assertEqual(len(summary.accepted), 1)
        rec = summary.accepted[0]
        self.assertEqual(rec.canonical_grade, "PC42.5")
        self.assertIsNone(rec.moisture_pct)
        self.assertIsNone(rec.dew_margin_c)
        self.assertEqual(rec.missing_fields, ("moisture_pct", "dew_margin_c"))
        self.assertEqual(summary.sentinel_missing_count, 2)

    def test_invalid_window_and_unsupported_op_quarantined(self) -> None:
        svc = HopperDeltaIntakeService()
        events = [
            {
                "event_id": "EV-BAD-WIN",
                "seq_no": 3,
                "op": "UPSERT",
                "hopper_id": "S01-H01",
                "cement_grade_raw": "PO42.5",
                "discharge_tph": 200.0,
                "window_start": 600,
                "window_end": 600,
            },
            {
                "event_id": "EV-BAD-OP",
                "seq_no": 4,
                "op": "DROP_ALL",
                "hopper_id": "S01-H01",
                "cement_grade_raw": "PO42.5",
                "discharge_tph": 200.0,
                "window_start": 600,
                "window_end": 660,
            },
        ]
        summary = svc.ingest_batch(events)
        self.assertEqual(len(summary.accepted), 0)
        reasons = [q.reason_code for q in summary.quarantined]
        self.assertEqual(reasons, ["ERR_INVALID_WINDOW", "ERR_INVALID_OP"])

    def test_nonfinite_and_negative_discharge_rejected(self) -> None:
        svc = HopperDeltaIntakeService()
        events = [
            {
                "event_id": "EV-INF",
                "seq_no": 5,
                "op": "UPSERT",
                "hopper_id": "S01-H01",
                "cement_grade_raw": "PO42.5",
                "discharge_tph": float("inf"),
                "window_start": 100,
                "window_end": 160,
            },
            {
                "event_id": "EV-NEG",
                "seq_no": 6,
                "op": "UPSERT",
                "hopper_id": "S01-H01",
                "cement_grade_raw": "PO42.5",
                "discharge_tph": -10.0,
                "window_start": 100,
                "window_end": 160,
            },
        ]
        summary = svc.ingest_batch(events)
        self.assertEqual(len(summary.accepted), 0)
        self.assertEqual(
            [q.reason_code for q in summary.quarantined],
            ["ERR_MALFORMED_METRIC", "ERR_MISSING_DISCHARGE_TPH"],
        )


if __name__ == "__main__":
    unittest.main()
