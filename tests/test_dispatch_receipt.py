"""Tests for loading-search receipts, trial scheduling governance, moisture-rule
impact decisions, commit gating, rollback immunity, and outage recovery.

These tests encode the six operational invariants from the continuation spec:

1. Receipts distinguish 试排 (TRIAL) vs 已发布档期 (PUBLISHED) and name the generation.
2. Moisture-rule updates reach trials immediately; a checked result that is voided
   before shift handover is forced through a reschedule.
3. Before publication, the SYSTEM decides which trials need recomputation.
4. Uncommitted loading increments never enter online recall.
5. Rolled-back epochs cannot re-enter ranking after a moisture-rule update.
6. After outage recovery, published recall lists and ordering match pre-outage exactly.
"""

from __future__ import annotations

import json
import threading
import unittest
import urllib.request
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Dict

from silo_hopper_index.cli import main as cli_main
from silo_hopper_index.dispatch_receipt.contracts import (
    DECISION_BLOCKED_ROLLED_BACK,
    DECISION_NO_IMPACT,
    DECISION_RECOMPUTE_TIER_CHANGE,
    RECEIPT_VOIDED,
    STAGE_PUBLISHED,
    STAGE_TRIAL,
    TRIAL_NEEDS_RECOMPUTE,
    TRIAL_READY,
    TRIAL_REVIEWED,
    TRIAL_VOID_PENDING,
    TrialEpochRolledBackError,
)
from silo_hopper_index.pipeline import SiloDispatchPipeline
from silo_hopper_index.rest_server import build_http_server


POLICY_V1: Dict[str, Any] = {
    "policy_version": "test.moisture.v1",
    "moisture_thresholds": {
        "dry_seal_max_pct": 0.35,
        "guard_a_max_pct": 0.65,
        "humid_warn_max_pct": 0.95,
        "min_dew_margin_c": 2.5,
    },
    "flow_buckets_tph": {"high_min": 180.0, "mid_min": 100.0},
    "rrf": {"k": 60, "lexical_weight": 1.0, "vector_weight": 1.0, "ips_weight": 0.85, "propensity_floor": 0.15},
    "scorer": {
        "welford_eps": 1e-8,
        "ood_energy_threshold": 6.2,
        "temperature": 1.15,
        "min_baghouse_headroom_kpa": 0.4,
    },
    "rollback": {"auto_rollback_critical_count": 1, "auto_rollback_major_count": 2},
    "grade_alias_groups": [["PO42.5", "P.O 42.5", "普硅42.5", "42.5普通硅酸盐"]],
}

POLICY_V2: Dict[str, Any] = {
    **POLICY_V1,
    "policy_version": "test.moisture.v2",
    "moisture_thresholds": {**POLICY_V1["moisture_thresholds"], "dry_seal_max_pct": 0.30},
}

SEED: Dict[str, Any] = {
    "baseline_telemetry_samples": [
        {"discharge_tph": 200.0, "moisture_pct": 0.3, "dew_margin_c": 6.0, "baghouse_dp_kpa": 1.2, "silo_head_m": 18.0}
    ],
    "hoppers": [
        {
            "hopper_id": "T-H01",
            "silo_id": "SILO-01",
            "spout_code": "SP-1",
            "berth_lane": "NORTH-1",
            "cement_grade": "PO42.5",
            # 0.33 is DRY_SEAL under v1 (dry<=0.35, dew>=4.5) but GUARD_A under v2 (dry<=0.30).
            "moisture_pct": 0.33,
            "dew_margin_c": 5.6,
            "discharge_tph": 200.0,
            "baghouse_dp_kpa": 1.24,
            "silo_head_m": 19.4,
            "booked_windows": [[600, 660]],
            "historical_rank": 1,
            "historical_completion": 0.95,
        },
        {
            "hopper_id": "T-H02",
            "silo_id": "SILO-01",
            "spout_code": "SP-2",
            "berth_lane": "NORTH-1",
            "cement_grade": "PO42.5",
            # 0.20 stays DRY_SEAL under both rule generations.
            "moisture_pct": 0.20,
            "dew_margin_c": 7.0,
            "discharge_tph": 190.0,
            "baghouse_dp_kpa": 1.41,
            "silo_head_m": 16.2,
            "booked_windows": [[600, 660]],
            "historical_rank": 5,
            "historical_completion": 0.90,
        },
        {
            "hopper_id": "T-H03",
            "silo_id": "SILO-02",
            "spout_code": "SP-S1",
            "berth_lane": "SOUTH-1",
            "cement_grade": "PO52.5",
            "moisture_pct": 0.22,
            "dew_margin_c": 7.4,
            "discharge_tph": 228.0,
            "baghouse_dp_kpa": 1.15,
            "silo_head_m": 21.8,
            "booked_windows": [[360, 420]],
            "historical_rank": 2,
            "historical_completion": 0.97,
        },
    ],
}

QUERY_PO425: Dict[str, Any] = {
    "query_id": "Q-PO425",
    "cement_grade_raw": "P.O 42.5",
    "preferred_berth": "NORTH-1",
    "min_tph": 100.0,
    "max_moisture_pct": 0.95,
    "window_start": 480,
    "window_end": 540,
    "top_k": 5,
}

QUERY_PO525: Dict[str, Any] = {
    "query_id": "Q-PO525",
    "cement_grade_raw": "高标号52.5",
    "preferred_berth": "SOUTH-1",
    "min_tph": 100.0,
    "max_moisture_pct": 0.95,
    "window_start": 480,
    "window_end": 540,
    "top_k": 5,
}


def write_fixture(root: Path) -> tuple[Path, Path, Path]:
    policy_path = root / "policy.json"
    seed_path = root / "seed.json"
    db_path = root / "silo.sqlite3"
    policy_path.write_text(json.dumps(POLICY_V1, ensure_ascii=False), encoding="utf-8")
    seed_path.write_text(json.dumps(SEED, ensure_ascii=False), encoding="utf-8")
    return db_path, policy_path, seed_path


def make_pipeline(root: Path) -> SiloDispatchPipeline:
    db_path, policy_path, seed_path = write_fixture(root)
    return SiloDispatchPipeline(db_path=db_path, policy_path=policy_path, seed_path=seed_path)


def delta_event(hopper_id: str, *, event_id: str, window=(720, 780), moisture=0.25) -> Dict[str, Any]:
    return {
        "event_id": event_id,
        "seq_no": 1,
        "op": "UPSERT",
        "hopper_id": hopper_id,
        "silo_id": "SILO-01",
        "spout_code": f"SP-{hopper_id[-2:]}",
        "berth_lane": "NORTH-1",
        "cement_grade_raw": "普硅42.5",
        "moisture_pct": moisture,
        "dew_margin_c": 6.8,
        "discharge_tph": 230.0,
        "baghouse_dp_kpa": 1.2,
        "silo_head_m": 19.0,
        "window_start": window[0],
        "window_end": window[1],
        "historical_rank": 2,
        "historical_completion": 0.97,
    }


class TestReceiptStageAndGeneration(unittest.TestCase):
    """Requirement 1: receipts must separate trial vs published and name the generation."""

    def test_online_receipt_is_published_and_records_generation(self) -> None:
        with TemporaryDirectory() as tmp:
            p = make_pipeline(Path(tmp))
            result = p.search_and_score(QUERY_PO425)
            receipt = result["receipt"]

            self.assertEqual(receipt["stage"], STAGE_PUBLISHED)
            self.assertEqual(receipt["stage_label"], "已发布档期")
            self.assertTrue(receipt["committed"])
            self.assertEqual(receipt["epoch_id"], 1)
            self.assertEqual(receipt["generation"], "EPOCH#1")
            self.assertEqual(receipt["policy_version"], "test.moisture.v1")
            self.assertEqual(receipt["moisture_rule_generation"], "test.moisture.v1")
            self.assertEqual(receipt["config_hash"], p.config_hash)
            # Deterministic v1 ordering for the fixture: DRY_SEAL T-H01 leads.
            self.assertEqual(receipt["ranked_hopper_ids"], ["T-H01", "T-H02"])
            self.assertTrue(receipt["rank_signature"])
            # The inline search payload carries the same labeling.
            self.assertEqual(result["search"]["stage"], STAGE_PUBLISHED)
            self.assertEqual(result["search"]["stage_label"], "已发布档期")
            self.assertEqual(result["search"]["receipt_id"], receipt["receipt_id"])
            # Receipt is durable.
            stored = p.receipts.get_receipt(receipt["receipt_id"])
            self.assertEqual(stored.stage, STAGE_PUBLISHED)
            self.assertEqual(stored.ranked_hopper_ids, ("T-H01", "T-H02"))

    def test_trial_receipt_is_labeled_trial_and_carries_trial_id(self) -> None:
        with TemporaryDirectory() as tmp:
            p = make_pipeline(Path(tmp))
            created = p.create_trial_schedule(QUERY_PO425, trial_id="TRL-LABEL-1", name="早班试排")
            receipt = created["receipt"]
            self.assertEqual(receipt["stage"], STAGE_TRIAL)
            self.assertEqual(receipt["stage_label"], "试排")
            self.assertEqual(receipt["trial_id"], "TRL-LABEL-1")
            self.assertEqual(receipt["epoch_id"], 1)
            self.assertEqual(receipt["generation"], "EPOCH#1")
            self.assertEqual(created["trial"]["status"], TRIAL_READY)
            self.assertEqual(created["trial"]["stage_label"], "试排")
            self.assertEqual(created["search"]["stage"], STAGE_TRIAL)

            trials = p.list_trials()
            self.assertEqual([t["trial_id"] for t in trials], ["TRL-LABEL-1"])
            trial_receipts = p.list_receipts(stage=STAGE_TRIAL, trial_id="TRL-LABEL-1")
            self.assertEqual(len(trial_receipts), 1)
            self.assertEqual(trial_receipts[0]["receipt_id"], receipt["receipt_id"])

            # Online channel remains PUBLISHED even when run against the same epoch.
            online = p.search_and_score(QUERY_PO425)["receipt"]
            self.assertEqual(online["stage"], STAGE_PUBLISHED)
            self.assertIsNone(online["trial_id"])


class TestTrialRuleImpactAndHandoverReschedule(unittest.TestCase):
    """Requirements 2 & 3: fast rule application, system-selected recompute, void -> reschedule."""

    def test_system_selects_which_trials_recompute_and_recomputes_affected(self) -> None:
        with TemporaryDirectory() as tmp:
            p = make_pipeline(Path(tmp))
            trial_a = p.create_trial_schedule(QUERY_PO425, trial_id="TRL-A")
            trial_b = p.create_trial_schedule(QUERY_PO525, trial_id="TRL-B")
            old_a_receipt = trial_a["receipt"]["receipt_id"]
            old_b_receipt = trial_b["receipt"]["receipt_id"]
            self.assertIn("T-H01", trial_a["receipt"]["ranked_hopper_ids"])

            out = p.update_policy(POLICY_V2, recompute_trials=True)
            impact = out["trial_impact"]
            self.assertEqual(impact["trials_total"], 2)
            self.assertEqual(impact["recompute_required_count"], 1)
            self.assertEqual(impact["unaffected_count"], 1)

            decisions = {d["trial_id"]: d for d in impact["decisions"]}
            da = decisions["TRL-A"]
            self.assertTrue(da["recompute_required"])
            self.assertEqual(da["decision"], DECISION_RECOMPUTE_TIER_CHANGE)
            self.assertEqual(da["affected_hopper_ids"], ["T-H01"])
            self.assertEqual(da["tier_changes"][0]["hopper_id"], "T-H01")
            self.assertEqual(da["tier_changes"][0]["old_tier"], "DRY_SEAL")
            self.assertEqual(da["tier_changes"][0]["new_tier"], "GUARD_A")
            self.assertEqual(da["decided_by"], "system")

            db = decisions["TRL-B"]
            self.assertFalse(db["recompute_required"])
            self.assertEqual(db["decision"], DECISION_NO_IMPACT)

            # Affected trial got a fresh receipt under the new rule generation ASAP.
            trial_a_after = p.receipts.get_trial("TRL-A")
            self.assertNotEqual(trial_a_after.current_receipt_id, old_a_receipt)
            new_receipt = p.receipts.get_receipt(trial_a_after.current_receipt_id)
            self.assertEqual(new_receipt.policy_version, "test.moisture.v2")
            h01 = next(h for h in new_receipt.hits if h["hopper_id"] == "T-H01")
            self.assertEqual(h01["moisture_tier"], "GUARD_A")
            self.assertEqual(p.receipts.get_receipt(old_a_receipt).receipt_status, "SUPERSEDED")
            self.assertEqual(len(out["recomputed_receipts"]), 1)

            # Unaffected trial keeps its original receipt and stays ACTIVE.
            trial_b_after = p.receipts.get_trial("TRL-B")
            self.assertEqual(trial_b_after.current_receipt_id, old_b_receipt)
            self.assertEqual(p.receipts.get_receipt(old_b_receipt).receipt_status, "ACTIVE")

            # The new rule generation also changes the online published ordering.
            online = p.search_and_score(QUERY_PO425)["receipt"]
            self.assertEqual(online["policy_version"], "test.moisture.v2")
            self.assertEqual(online["ranked_hopper_ids"], ["T-H02", "T-H01"])

    def test_deferred_recompute_flags_trials_then_reschedule_clears_queue(self) -> None:
        with TemporaryDirectory() as tmp:
            p = make_pipeline(Path(tmp))
            created = p.create_trial_schedule(QUERY_PO425, trial_id="TRL-DEFER")
            old_id = created["receipt"]["receipt_id"]

            out = p.update_policy(POLICY_V2, recompute_trials=False)
            decision = out["trial_impact"]["decisions"][0]
            self.assertTrue(decision["recompute_required"])
            trial = p.receipts.get_trial("TRL-DEFER")
            self.assertEqual(trial.status, TRIAL_NEEDS_RECOMPUTE)
            self.assertEqual(trial.current_receipt_id, old_id)  # not recomputed yet

            result = p.reschedule_trials()
            self.assertEqual(result["rescheduled_count"], 1)
            item = result["rescheduled"][0]
            self.assertNotEqual(item["new_receipt_id"], old_id)
            trial = p.receipts.get_trial("TRL-DEFER")
            self.assertEqual(trial.status, TRIAL_READY)
            self.assertEqual(trial.reschedule_count, 1)
            new_receipt = p.receipts.get_receipt(trial.current_receipt_id)
            self.assertEqual(new_receipt.policy_version, "test.moisture.v2")

            # Nothing left due.
            self.assertEqual(p.reschedule_trials()["rescheduled_count"], 0)

    def test_voided_checked_result_forces_reschedule_and_handover_sweep(self) -> None:
        with TemporaryDirectory() as tmp:
            p = make_pipeline(Path(tmp))
            created = p.create_trial_schedule(QUERY_PO425, trial_id="TRL-VOID")
            receipt_id = created["receipt"]["receipt_id"]

            reviewed = p.review_trial_schedule("TRL-VOID", reviewer="dispatcher-lin")
            self.assertEqual(reviewed["trial"]["status"], TRIAL_REVIEWED)
            self.assertEqual(reviewed["trial"]["checked_receipt_id"], receipt_id)
            self.assertEqual(reviewed["trial"]["reviewer"], "dispatcher-lin")

            voided = p.void_trial_schedule(
                "TRL-VOID", reason="交班前复核：核过的试排结果作废，必须重排"
            )
            self.assertEqual(voided["trial"]["status"], TRIAL_VOID_PENDING)
            self.assertEqual(p.receipts.get_receipt(receipt_id).receipt_status, RECEIPT_VOIDED)

            # Explicit reschedule of the voided trial produces a fresh receipt.
            rescheduled = p.reschedule_trials("TRL-VOID")
            self.assertEqual(rescheduled["rescheduled_count"], 1)
            new_id = rescheduled["rescheduled"][0]["new_receipt_id"]
            self.assertNotEqual(new_id, receipt_id)
            trial = p.receipts.get_trial("TRL-VOID")
            self.assertEqual(trial.status, TRIAL_READY)
            self.assertEqual(trial.reschedule_count, 1)
            # The voided receipt keeps its VOIDED audit state (not overwritten).
            self.assertEqual(p.receipts.get_receipt(receipt_id).receipt_status, RECEIPT_VOIDED)
            self.assertEqual(p.receipts.get_receipt(new_id).receipt_status, "ACTIVE")

            # Handover sweep auto-reschedules every still-due checked/voided trial.
            p.create_trial_schedule(QUERY_PO425, trial_id="TRL-HO")
            p.review_trial_schedule("TRL-HO", reviewer="night-shift")
            p.void_trial_schedule("TRL-HO", reason="handover void")
            report = p.handover_shift(reviewer="shift-lead")
            self.assertIn("TRL-HO", report["due_trial_ids"])
            self.assertEqual(report["rescheduled_count"], 1)
            self.assertEqual(report["remaining_due_trial_ids"], [])
            self.assertEqual(p.receipts.get_trial("TRL-HO").status, TRIAL_READY)

            # With auto_reschedule=False the handover report only enumerates the queue.
            p.create_trial_schedule(QUERY_PO425, trial_id="TRL-HO2")
            p.review_trial_schedule("TRL-HO2")
            p.void_trial_schedule("TRL-HO2", reason="handover void 2")
            report_only = p.handover_shift(auto_reschedule=False)
            self.assertIn("TRL-HO2", report_only["due_trial_ids"])
            self.assertIn("TRL-HO2", report_only["remaining_due_trial_ids"])
            self.assertEqual(p.receipts.get_trial("TRL-HO2").status, TRIAL_VOID_PENDING)


class TestCommitGateAndRollbackImmunity(unittest.TestCase):
    """Requirements 4 & 5: uncommitted deltas gated; rolled-back epochs stay out."""

    def test_uncommitted_increments_excluded_from_online_recall_until_commit(self) -> None:
        with TemporaryDirectory() as tmp:
            p = make_pipeline(Path(tmp))
            event = delta_event("T-H99", event_id="EV-UNCOMMITTED-1")
            intake = p.ingest_and_stage([event], auto_commit=False)
            staged_id = intake["staged_epoch"]["epoch_id"]
            self.assertEqual(intake["pointer"]["active_epoch_id"], 1)
            self.assertEqual(p.vault.get_epoch(staged_id).status, "STAGED")

            # Online recall is bound to the committed pointer generation only.
            online = p.search_and_score(QUERY_PO425)["receipt"]
            self.assertEqual(online["epoch_id"], 1)
            self.assertNotIn("T-H99", online["ranked_hopper_ids"])

            # A moisture-rule update rebuilds staged epochs too but must not leak the
            # uncommitted delta into the active published epoch.
            p.update_policy(POLICY_V2)
            online_after_rule = p.search_and_score(QUERY_PO425)["receipt"]
            self.assertEqual(online_after_rule["epoch_id"], 1)
            self.assertNotIn("T-H99", online_after_rule["ranked_hopper_ids"])

            # Commit the staged generation with the optimistic-lock version we hold.
            current = p.active_pointer()
            committed_ptr, _prop = p.vault.commit_epoch(
                target_epoch_id=staged_id, expected_version=current.version_seq
            )
            self.assertEqual(committed_ptr.active_epoch_id, staged_id)
            online_committed = p.search_and_score(QUERY_PO425)["receipt"]
            self.assertEqual(online_committed["epoch_id"], staged_id)
            self.assertIn("T-H99", online_committed["ranked_hopper_ids"])

    def test_rolled_back_epoch_never_reenters_after_rule_update(self) -> None:
        with TemporaryDirectory() as tmp:
            p = make_pipeline(Path(tmp))
            event = delta_event("T-H88", event_id="EV-ROLLED-1", window=(720, 780))
            intake = p.ingest_and_stage([event], auto_commit=True)
            epoch2 = intake["pointer"]["active_epoch_id"]
            self.assertEqual(epoch2, 2)
            before_rollback = p.search_and_score(QUERY_PO425)["receipt"]
            self.assertIn("T-H88", before_rollback["ranked_hopper_ids"])

            # A trial bound to the soon-to-be-rolled-back generation exists.
            old_trial = p.create_trial_schedule(
                QUERY_PO425, trial_id="TRL-OLD-EPOCH", epoch_id=epoch2
            )
            old_trial_receipt = old_trial["receipt"]["receipt_id"]
            self.assertIn("T-H88", old_trial["receipt"]["ranked_hopper_ids"])

            ptr = p.active_pointer()
            rolled_ptr, _ = p.vault.rollback_epoch(
                expected_version=ptr.version_seq, reason="clog_abort_rollback_test"
            )
            self.assertEqual(rolled_ptr.active_epoch_id, 1)
            self.assertEqual(p.vault.get_epoch(epoch2).status, "ROLLED_BACK")

            after_rollback = p.search_and_score(QUERY_PO425)["receipt"]
            self.assertEqual(after_rollback["epoch_id"], 1)
            self.assertNotIn("T-H88", after_rollback["ranked_hopper_ids"])

            # Updating moisture rules rebuilds epochs but the rolled-back generation
            # must not be rebuilt into the active ranking or the trial recompute queue.
            impact_out = p.update_policy(POLICY_V2, recompute_trials=True)
            decisions = {d["trial_id"]: d for d in impact_out["trial_impact"]["decisions"]}
            blocked = decisions["TRL-OLD-EPOCH"]
            self.assertEqual(blocked["decision"], DECISION_BLOCKED_ROLLED_BACK)
            self.assertFalse(blocked["recompute_required"])
            self.assertEqual(
                p.receipts.get_trial("TRL-OLD-EPOCH").current_receipt_id, old_trial_receipt
            )

            after_rule = p.search_and_score(QUERY_PO425)["receipt"]
            self.assertEqual(after_rule["epoch_id"], 1)
            self.assertNotIn("T-H88", after_rule["ranked_hopper_ids"])

            # New trials cannot even be bound to a rolled-back generation.
            with self.assertRaises(TrialEpochRolledBackError):
                p.create_trial_schedule(QUERY_PO425, trial_id="TRL-BAD-BIND", epoch_id=epoch2)


class TestOutageRecoveryDeterminism(unittest.TestCase):
    """Requirement 6: recovered published recall list and order equal pre-outage."""

    def test_restart_replays_journal_and_verifies_identical_ranking(self) -> None:
        with TemporaryDirectory() as tmp_name:
            root = Path(tmp_name)
            db_path, policy_path, seed_path = write_fixture(root)
            p1 = SiloDispatchPipeline(db_path=db_path, policy_path=policy_path, seed_path=seed_path)

            # Publish a new committed generation carrying an additional hopper.
            p1.ingest_and_stage([delta_event("T-H77", event_id="EV-RECOVERY-1")], auto_commit=True)
            captured = p1.search_and_score(QUERY_PO425)["receipt"]
            self.assertIn("T-H77", captured["ranked_hopper_ids"])
            expected_rank = list(captured["ranked_hopper_ids"])
            expected_signature = captured["rank_signature"]
            self.assertEqual(captured["epoch_id"], 2)

            # Simulate service interruption: a brand-new process on the same WAL db.
            p2 = SiloDispatchPipeline(db_path=db_path, policy_path=policy_path, seed_path=seed_path)
            report = p2.recover_after_outage()
            self.assertTrue(report["consistent"], msg=json.dumps(report["checks"], ensure_ascii=False))
            self.assertEqual(report["mismatch_count"], 0)
            self.assertGreaterEqual(report["verified_count"], 1)
            self.assertEqual(report["replay_event_count"], 1)
            self.assertEqual(report["active_epoch_id"], 2)
            self.assertTrue(all(c["verification"] == "MATCH" for c in report["checks"]))

            canonical = {r["query_id"]: r for r in report["canonical_receipts"]}
            self.assertEqual(canonical["Q-PO425"]["ranked_hopper_ids"], expected_rank)
            self.assertEqual(canonical["Q-PO425"]["rank_signature"], expected_signature)

            # A live re-execution after recovery yields the exact same list and order.
            live = p2.search_and_score(QUERY_PO425, record_receipt=False)
            live_rank = [h["hopper_id"] for h in live["search"]["hits"]]
            self.assertEqual(live_rank, expected_rank)

    def test_restart_after_rule_update_restores_rule_generation_and_matches(self) -> None:
        with TemporaryDirectory() as tmp_name:
            root = Path(tmp_name)
            db_path, policy_path, seed_path = write_fixture(root)
            p1 = SiloDispatchPipeline(db_path=db_path, policy_path=policy_path, seed_path=seed_path)
            p1.ingest_and_stage([delta_event("T-H77", event_id="EV-RECOVERY-2")], auto_commit=True)
            p1.search_and_score(QUERY_PO425)  # v1 receipt for epoch 2

            p1.update_policy(POLICY_V2)  # runtime rule generation is now v2 and persisted
            v2_receipt = p1.search_and_score(QUERY_PO425)["receipt"]
            self.assertEqual(v2_receipt["policy_version"], "test.moisture.v2")
            expected_v2_rank = list(v2_receipt["ranked_hopper_ids"])

            p2 = SiloDispatchPipeline(db_path=db_path, policy_path=policy_path, seed_path=seed_path)
            self.assertEqual(p2._policy_version, "test.moisture.v2")
            report = p2.recover_after_outage()
            self.assertTrue(report["consistent"], msg=json.dumps(report["checks"], ensure_ascii=False))
            canonical = {r["query_id"]: r for r in report["canonical_receipts"]}
            self.assertEqual(canonical["Q-PO425"]["ranked_hopper_ids"], expected_v2_rank)

            live = p2.search_and_score(QUERY_PO425, record_receipt=False)
            self.assertEqual([h["hopper_id"] for h in live["search"]["hits"]], expected_v2_rank)


class TestReceiptHttpAndCliSurface(unittest.TestCase):
    """HTTP/CLI surfaces expose the new receipt and governance operations."""

    def test_http_trial_lifecycle_policy_and_recover_routes(self) -> None:
        with TemporaryDirectory() as tmp_name:
            root = Path(tmp_name)
            p = make_pipeline(root)
            server = build_http_server(p, host="127.0.0.1", port=0, export_dir=root / "exports")
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()

            def post(path: str, payload: Dict[str, Any]) -> Dict[str, Any]:
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}{path}",
                    data=json.dumps(payload).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=5) as resp:
                    return json.loads(resp.read().decode("utf-8"))

            def get(path: str) -> Dict[str, Any]:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=5) as resp:
                    return json.loads(resp.read().decode("utf-8"))

            try:
                routes = get("/routes")["routes"]
                paths = {r["path"] for r in routes}
                for required in (
                    "/api/trials",
                    "/api/receipts",
                    "/api/trials/review",
                    "/api/trials/void",
                    "/api/trials/reschedule",
                    "/api/shift/handover",
                    "/api/policy/update",
                    "/api/recover",
                ):
                    self.assertIn(required, paths)

                search = post("/api/search", {"query": QUERY_PO425})
                self.assertEqual(search["receipt"]["stage"], STAGE_PUBLISHED)
                self.assertEqual(search["receipt"]["epoch_id"], 1)

                trial = post("/api/trials", {"trial_id": "TRL-HTTP-1", "query": QUERY_PO425})
                self.assertEqual(trial["receipt"]["stage"], STAGE_TRIAL)
                tid = trial["trial"]["trial_id"]

                reviewed = post("/api/trials/review", {"trial_id": tid, "reviewer": "http-dispatcher"})
                self.assertEqual(reviewed["trial"]["status"], TRIAL_REVIEWED)

                voided = post("/api/trials/void", {"trial_id": tid, "reason": "http void"})
                self.assertEqual(voided["trial"]["status"], TRIAL_VOID_PENDING)

                rescheduled = post("/api/trials/reschedule", {"trial_id": tid})
                self.assertEqual(rescheduled["rescheduled_count"], 1)

                policy_out = post(
                    "/api/policy/update",
                    {"policy_version": "http.v2", "moisture_thresholds": {"dry_seal_max_pct": 0.30}},
                )
                self.assertIn("trial_impact", policy_out)
                self.assertEqual(policy_out["trial_impact"]["policy_version"], "http.v2")

                # A fresh online search after the rule generation change emits a new
                # PUBLISHED receipt bound to the current rules.
                search_after = post("/api/search", {"query": QUERY_PO425})
                self.assertEqual(search_after["receipt"]["policy_version"], "http.v2")

                recover = post("/api/recover", {})
                self.assertTrue(recover["consistent"], msg=json.dumps(recover["checks"], ensure_ascii=False))

                receipts = get("/api/receipts?stage=PUBLISHED")
                self.assertGreaterEqual(receipts["count"], 1)
                trials = get("/api/trials")
                self.assertGreaterEqual(trials["count"], 1)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)

    def test_cli_trial_demo_command_runs_governance_narrative(self) -> None:
        with TemporaryDirectory() as tmp_name:
            root = Path(tmp_name)
            import contextlib
            import io

            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = cli_main(
                    [
                        "--db",
                        str(root / "cli-trial.sqlite3"),
                        "trial-demo",
                        "--export-dir",
                        str(root / "trial_out"),
                    ]
                )
            self.assertEqual(rc, 0)
            payload = json.loads(buf.getvalue())
            self.assertEqual(payload["mode"], "trial_governance_demo")
            self.assertGreaterEqual(payload["policy_impact_summary"]["recompute_required_count"], 1)
            self.assertEqual(payload["handover_remaining_due"], [])
            self.assertTrue(payload["recovery_consistent"])
            self.assertTrue((root / "trial_out" / "trial_governance_receipts.json").is_file())


if __name__ == "__main__":
    unittest.main()
